use serde_json::Value;

use crate::AppState;
use crate::database::state::DbParam;
use crate::model::{Column, DbType, Index, TableSchema};
use crate::nocode::id_pattern::{IdPattern, ResolvedId};
use crate::storage::sql_store::{InsertValue, SqlStore, UniqueCheck};
// use crate::helpers::extract_expressions;
use crate::log::{log_output, log_output_lazy};
use crate::storage::ast::{Filter as F, Query as Q};
// use crate::crypt::{encrypt, is_encrypted_string};

/// Represents a pre-prepared detail batch ready for instant bulk insertion inside the transaction.
#[derive(Debug, Clone, Default)]
pub struct PreparedDetailBatch {
    pub field: String,
    pub target_table: String,
    pub foreign_key_column: String,
    pub fk_type_data: String,
    pub columns: Vec<String>,
    pub fk_index: usize,
    pub rows: Vec<Vec<InsertValue>>,
    pub response_items: Vec<serde_json::Map<String, Value>>,
}

/// Batch validate foreign keys in a single query for better performance (optimization)
/// This replaces N sequential DB queries with 1 UNION ALL query
pub async fn validate_foreign_keys_batch(
    state: &AppState,
    // Run inside the write transaction when given (SQL backends): the check and
    // the INSERT then see the same snapshot and no round-trip is spent on a
    // separate pooled connection.
    tx: Option<&mut (dyn crate::storage::traits::TxStore + '_)>,
    // (col_name, ref_table, ref_column, value, type_data) — type_data is the FK column's own
    // type so the value can be bound with the correct DbParam variant (avoids comparing an
    // int PK against a TEXT-bound value, which silently fails FK validation on some backends).
    fk_checks: &[(String, String, String, String, String)],
) -> Result<(), String> {
    if fk_checks.is_empty() {
        return Ok(());
    }

    // MongoDB Implementation
    if state.db_type == DbType::Mongodb {
        for (col, table, ref_col, val, type_data) in fk_checks {
            // For each FK, perform a query to check existence
            // This is N queries, but unavoidable without relational joins or stored procedures in Mongo

            let val_qv = match crate::nocode::pk_utils::dbparam_from_str_and_type(val, type_data) {
                DbParam::I64(n) => crate::storage::ast::Val::I64(n),
                DbParam::F64(f) => crate::storage::ast::Val::F64(f),
                DbParam::Bool(b) => crate::storage::ast::Val::Bool(b),
                DbParam::Null => crate::storage::ast::Val::Null,
                DbParam::Str(s) => crate::storage::ast::Val::Str(s),
            };

            let q = Q::from(table.clone())
                .select(vec![ref_col.clone()])
                .r#where(F::Eq(ref_col.clone(), val_qv))
                .limit(1);

            let rows = state
                .store
                .query(&q)
                .await
                .map_err(|e| format!("Error validating FK (mongo): {}", e))?;
            if rows.is_empty() {
                return Err(format!(
                    "Invalid foreign key value for column '{}' referencing table '{}'",
                    col, table
                ));
            }
        }
        return Ok(());
    }

    log_output(
        "OPTIMIZATION",
        "FK BATCH CHECK",
        "POST",
        format!("Validating {} foreign keys in batch", fk_checks.len()),
        true,
    );

    // Use SqlStore to build the query safely
    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
    let (union_sql, params) = ds
        .preview_validate_fk_batch(fk_checks)
        .map_err(|e| format!("Error building FK check query: {}", e))?;

    log_output("QUERY", "FK BATCH", "POST", union_sql.clone(), true);
    log_output_lazy("PARAMS", "FK BATCH", "POST", || format!("{:?}", params), true);

    let results = match tx {
        Some(t) => t.raw_sql(&union_sql, params).await,
        None => state.db.query_with_params(&union_sql, params).await,
    }
    .map_err(|e| format!("FK batch validation failed: {}", e))?;

    for row in results {
        let is_valid = match row.get("_valid") {
            Some(Value::Bool(b)) => *b,
            Some(Value::Number(n)) => n.as_i64() == Some(1),
            _ => false,
        };

        if !is_valid {
            let col = row
                .get("_col")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            let tbl = row
                .get("_table")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            log_output(
                "ERROR",
                "FK VALIDATION",
                "POST",
                format!(
                    "Invalid foreign key: column={}, reference_table={}",
                    col, tbl
                ),
                false,
            );
            return Err(format!(
                "Invalid foreign key value for column '{}' referencing table '{}'",
                col, tbl
            ));
        }
    }
    Ok(())
}

/// Batch unique constraint validation to avoid N+1 queries
async fn validate_unique_constraints_batch(
    state: &AppState,
    tx: Option<&mut (dyn crate::storage::traits::TxStore + '_)>,
    table: &str,
    indexes: &[Index],
    columns_meta: &[Column],
    body: &Value,
) -> Result<(), String> {
    let mut unique_checks: Vec<UniqueCheck> = Vec::new();
    let mut idx_cols_map: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();

    for ix in indexes.iter().filter(|ix| ix.unique) {
        let mut ix_params: Vec<(String, DbParam)> = Vec::with_capacity(ix.columns.len());
        let mut all_present = true;
        for col_name in &ix.columns {
            let meta = columns_meta.iter().find(|c| &c.name == col_name);
            let raw_val_opt = body.get(col_name).cloned();
            let val = match raw_val_opt {
                Some(v) => v,
                None => {
                    all_present = false;
                    Value::Null
                }
            };
            if !all_present {
                break;
            }
            let is_empty = match &val {
                Value::Null => true,
                Value::String(s) => s.trim().is_empty(),
                _ => false,
            };
            if is_empty {
                all_present = false;
                break;
            }

            let param = if let Some(m) = meta {
                let td = m.type_data.to_lowercase();
                match (&val, td.as_str()) {
                    (Value::Number(n), t)
                        if t.contains("float")
                            || t.contains("double")
                            || t.contains("decimal")
                            || t.contains("money") =>
                    {
                        DbParam::F64(n.as_f64().unwrap_or(0.0))
                    }
                    (Value::Number(n), t) if t.contains("int") => {
                        DbParam::I64(n.as_i64().unwrap_or(0))
                    }
                    (Value::String(s), t) if t.contains("int") => {
                        if let Ok(nn) = s.parse::<i64>() {
                            DbParam::I64(nn)
                        } else if let Ok(ff) = s.parse::<f64>() {
                            DbParam::F64(ff)
                        } else {
                            DbParam::Str(s.clone())
                        }
                    }
                    (Value::String(s), t)
                        if t.contains("float")
                            || t.contains("double")
                            || t.contains("decimal")
                            || t.contains("money") =>
                    {
                        if let Ok(ff) = s.parse::<f64>() {
                            DbParam::F64(ff)
                        } else if let Ok(nn) = s.parse::<i64>() {
                            DbParam::I64(nn)
                        } else {
                            DbParam::Str(s.clone())
                        }
                    }
                    (Value::Bool(b), _) => DbParam::Bool(*b),
                    (Value::Null, _) => {
                        all_present = false;
                        break;
                    }
                    (other, _) => DbParam::Str(other.to_string().trim_matches('"').to_string()),
                }
            } else {
                match val {
                    Value::Number(n) => DbParam::Str(n.to_string()),
                    Value::String(s) => DbParam::Str(s),
                    Value::Bool(b) => DbParam::Bool(b),
                    _ => DbParam::Null,
                }
            };

            if !all_present {
                break;
            } // Check again if break was triggered inside inner blocks
            ix_params.push((col_name.clone(), param));
        }

        if all_present {
            unique_checks.push(UniqueCheck {
                index_name: ix.name.clone(),
                columns: ix_params,
            });
            idx_cols_map.insert(ix.name.clone(), ix.columns.clone());
        }
    }

    if unique_checks.is_empty() {
        return Ok(());
    }

    // MongoDB Implementation
    if state.db_type == DbType::Mongodb {
        for check in unique_checks {
            let mut filters = Vec::new();
            for (col, param) in check.columns {
                let val = match param {
                    DbParam::Str(s) => crate::storage::ast::Val::Str(s),
                    DbParam::I64(i) => crate::storage::ast::Val::I64(i),
                    DbParam::F64(f) => crate::storage::ast::Val::F64(f),
                    DbParam::Bool(b) => crate::storage::ast::Val::Bool(b),
                    DbParam::Null => crate::storage::ast::Val::Null,
                    // _ => crate::storage::ast::Val::Null, // binary etc not supported in simple unique ck yet
                };
                filters.push(F::Eq(col, val));
            }
            if filters.is_empty() {
                continue;
            }

            let q = Q::from(table.to_string())
                .select(vec!["_id".to_string()])
                .r#where(F::And(filters))
                .limit(1);

            let rows = state
                .store
                .query(&q)
                .await
                .map_err(|e| format!("Error validating Unique (mongo): {}", e))?;
            if !rows.is_empty() {
                return Err(format!(
                    "Unique constraint violation on index: {}",
                    check.index_name
                ));
            }
        }
        return Ok(());
    }

    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
    let (union_sql, params) = ds
        .preview_validate_unique_batch(table, &unique_checks, None)
        .map_err(|e| format!("Error building unique check query: {}", e))?;

    log_output("QUERY", "UNIQUE BATCH", "POST", union_sql.clone(), true);
    log_output(
        "PARAMS",
        "UNIQUE BATCH",
        "POST",
        format!("{:?}", params),
        true,
    );

    let rows = match tx {
        Some(t) => t.raw_sql(&union_sql, params).await,
        None => state.db.query_with_params(&union_sql, params).await,
    }
    .map_err(|e| format!("Unique batch validation failed: {}", e))?;

    for r in rows {
        let is_dup = match r.get("_dup") {
            Some(Value::Bool(b)) => *b,
            Some(Value::Number(n)) => n.as_i64() == Some(1),
            _ => false,
        };

        if is_dup {
            let idx = r.get("_idx").and_then(|v| v.as_str()).unwrap_or("");
            let cols = idx_cols_map.get(idx).cloned().unwrap_or_default();
            return Err(format!(
                "Unique constraint violation on columns: {}",
                cols.join(", ")
            ));
        }
    }
    Ok(())
}

/// Fetch the next running-number for a custom-ID `ID` token from an external endpoint.
///
/// The endpoint URL supports `{request.field}` interpolation against the request `body`.
/// The already-built ID prefix (e.g. `SO/2026/01`) is appended as a `prefix` query param so
/// the endpoint can compute the sequence per-prefix. The response is expected to be JSON; the
/// number is read from `resp_path` (dotted path, e.g. `data`) and coerced to an integer.
///
/// There is no fallback: any failure (network, non-success status, missing/invalid field)
/// returns an `Err` so the insert is aborted.
async fn fetch_next_number_from_endpoint(
    function_endpoint: &str,
    function_endpoint_path: &str,
    id_prefix: &str,
    id_suffix: &str,
    body: &Value,
    auth_token: Option<&str>,
) -> Result<i64, String> {
    // Interpolate {request.field} placeholders in the configured URL.
    let mut url = crate::database::state::build_url_from_formula(function_endpoint, body)
        .map_err(|e| format!("ID endpoint URL build failed: {}", e))?;

    // Append the built prefix so the endpoint can scope the sequence.
    let sep = if url.contains('?') { '&' } else { '?' };
    url.push_str(&format!("{}prefix={}", sep, urlencoding::encode(id_prefix)));
    if !id_suffix.is_empty() {
        url.push_str(&format!("&suffix={}", urlencoding::encode(id_suffix)));
    }

    // url = http://localhost:8080/api/next-sequence?prefix=SO%2F2026%2F

    // prefix = SO/2026
    // data = SO/2026/0002
    // data = 0002

    log_output("DEBUG", "ID ENDPOINT", "GET", url.clone(), true);

    let client = reqwest::Client::new();
    let mut builder = client.get(&url);
    if let Some(token) = auth_token {
        builder = builder.header("Authorization", token);
    }

    let res = builder
        .send()
        .await
        .map_err(|e| format!("ID endpoint request failed: {}", e))?;

    if !res.status().is_success() {
        let status = res.status();
        let msg = res
            .text()
            .await
            .unwrap_or_else(|_| "Unknown error".to_string());
        return Err(format!("ID endpoint returned {}: {}", status, msg));
    }

    let json: Value = res
        .json()
        .await
        .map_err(|e| format!("ID endpoint response is not valid JSON: {}", e))?;

    let val = crate::database::state::get_by_path_value(&json, function_endpoint_path).ok_or_else(
        || {
            format!(
                "ID endpoint response missing field '{}'",
                function_endpoint_path
            )
        },
    )?;

    match val {
        Value::Number(n) => n.as_i64().ok_or_else(|| {
            format!(
                "ID endpoint field '{}' is not an integer: {}",
                function_endpoint_path, n
            )
        }),
        // jika type string maka replace prefix terlebih dahulu
        // 0009/CC/2026/06 prefix CC/2026/06 = 0009
        //
        Value::String(s) => s
            .trim()
            .strip_suffix(id_suffix)
            .unwrap_or(s.trim())
            .replace(id_prefix, "")
            .replace("/", "")
            .parse::<i64>()
            .map_err(|_| {
                format!(
                    "ID endpoint field '{}' is not a number: {}",
                    function_endpoint_path, s
                )
            }),
        other => Err(format!(
            "ID endpoint field '{}' has unsupported type: {}",
            function_endpoint_path, other
        )),
    }
}

/// Compute the next running-number for a custom-ID `ID` token by reading the highest existing id
/// that shares the given prefix and incrementing its numeric suffix (`MAX(id)+1`).
///
/// `len_id` is the width of the numeric suffix (e.g. `000ID` -> 3). For SQL backends the lookup
/// runs inside the open transaction (`tx`) so concurrent inserts stay consistent.
async fn query_next_number_from_max(
    state: &AppState,
    tx: Option<&mut (dyn crate::storage::traits::TxStore + '_)>,
    table: &str,
    id_prefix: &str,
    len_id: usize,
) -> Result<i64, String> {
    // Find latest id by prefix.
    let like_pat = if id_prefix.is_empty() {
        "%".to_string()
    } else {
        format!("{}%", id_prefix)
    };

    let q_max = Q::from(table.to_string())
        .select(["id"])
        .r#where(F::ILike("id".into(), like_pat))
        .order_by("id", false)
        .limit(1);

    let max_id: String = if state.db_type == DbType::Mongodb {
        match state.store.query(&q_max).await {
            Ok(rows) if !rows.is_empty() => rows[0]
                .get("id")
                .and_then(|v| v.as_str().map(|s| s.to_string()))
                .unwrap_or_else(|| "0".to_string()),
            _ => "0".to_string(),
        }
    } else {
        let tx = tx
            .ok_or_else(|| "Transaction not available for ID generation".to_string())?;
        match tx.query(&q_max).await {
            Ok(rows) if !rows.is_empty() => rows[0]
                .get("id")
                .and_then(|v| v.as_str().map(|s| s.to_string()))
                .unwrap_or_else(|| "0".to_string()),
            _ => "0".to_string(),
        }
    };

    // Extract numeric suffix (width = len_id) and increment
    let mut current_num: i64 = 0;
    if max_id.len() >= len_id {
        let suffix = &max_id[max_id.len() - len_id..];
        current_num = suffix.parse::<i64>().unwrap_or(0);
    }
    Ok(current_num + 1)
}

/// Column values, FK checks and detail batches of one record, computed in memory
/// before any transaction is touched.
#[derive(Debug, Clone, Default)]
pub struct PreparedInsert {
    pub insert_fields: Vec<(String, InsertValue)>,
    pub doc_map: serde_json::Map<String, Value>,
    pub fk_checks: Vec<(String, String, String, String, String)>,
    pub function_id_split: Vec<String>,
    pub details: Vec<PreparedDetailBatch>,
}

/// Who is creating the record and through which route.
#[derive(Clone)]
pub struct InsertRequest<'a> {
    pub route: &'a str,
    pub auth_token: Option<&'a str>,
    pub claims: Option<&'a crate::auth::Claims>,
    pub audit_ctx: crate::nocode::audit_trail::AuditContext<'a>,
    /// Nesting level of `create_via_route` (0 = the HTTP request itself).
    pub depth: usize,
}

/// Result of an insert.
#[derive(Debug, Default)]
pub struct InsertOutcome {
    /// The created record (generated id, details, trigger write-backs).
    pub data: serde_json::Map<String, Value>,
    /// Other routes written by its triggers; their caches must be invalidated after commit.
    pub touched_routes: Vec<String>,
}

fn record_id_string(doc: &serde_json::Map<String, Value>) -> String {
    match doc.get("id") {
        None => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(v) => v.to_string(),
    }
}

/// Highest running number already stored for a brace-pattern id (0 when there is none).
async fn max_existing_number(
    state: &AppState,
    tx: Option<&mut (dyn crate::storage::traits::TxStore + '_)>,
    table: &str,
    id: &ResolvedId,
) -> Result<i64, String> {
    // LIKE wildcards inside the text only widen the match; `number_of` is exact. Comparing
    // numbers rather than text keeps 10000 above 9999 when a counter outgrows its padding.
    let q = Q::from(table.to_string())
        .select(["id"])
        .r#where(F::ILike("id".into(), format!("{}%{}", id.prefix, id.suffix)));
    let rows = match tx {
        Some(tx) => tx.query(&q).await,
        None => state.store.query(&q).await,
    }
    .map_err(|e| format!("Error reading the last id: {}", e))?;
    Ok(rows
        .iter()
        .filter_map(|r| r.get("id").and_then(Value::as_str))
        .filter_map(|s| id.number_of(s))
        .max()
        .unwrap_or(0))
}

/// Next id of a brace pattern (`DRAF-{YYYY}-{0000ID}`), numbered by `function_endpoint`,
/// `flx_sequences` (SQL) or the highest existing number (MongoDB, `tx` = None).
pub async fn generate_brace_id(
    state: &AppState,
    tx: Option<&mut (dyn crate::storage::traits::TxStore + '_)>,
    table: &str,
    id_col: &Column,
    pattern: &IdPattern,
    body: &Value,
    auth_token: Option<&str>,
) -> Result<String, String> {
    let id = pattern.resolve(body, chrono::Utc::now())?;
    let number = if !id_col.function_endpoint.trim().is_empty() {
        let path = match id_col.function_endpoint_path.trim() {
            "" => "data",
            p => p,
        };
        fetch_next_number_from_endpoint(&id_col.function_endpoint, path, &id.prefix, &id.suffix, body, auth_token).await?
    } else if let Some(tx) = tx {
        let scope = crate::nocode::sequences::id_scope(table, &id.scope());
        let seq_err = |e: anyhow::Error| format!("Sequence error: {}", e);
        match crate::nocode::sequences::try_increment(&mut *tx, &scope).await.map_err(seq_err)? {
            Some(v) => v,
            None => {
                let last = max_existing_number(state, Some(&mut *tx), table, &id).await?;
                crate::nocode::sequences::seed_and_take(&mut *tx, state.db_type.as_str(), &scope, last)
                    .await
                    .map_err(seq_err)?
            }
        }
    } else {
        max_existing_number(state, None, table, &id).await? + 1
    };
    Ok(id.format(number))
}

/// Build the custom id described by the `id` column's `function` tokens, taking the running
/// number from `function_endpoint`, `flx_sequences` (SQL) or MAX(id)+1 (MongoDB, `tx` = None).
async fn generate_custom_id(
    state: &AppState,
    tx: Option<&mut (dyn crate::storage::traits::TxStore + '_)>,
    table_schema: &TableSchema,
    body: &Value,
    function_id_split: &[String],
    auth_token: Option<&str>,
) -> Result<String, String> {
    // Resolve optional sequence endpoint configured on the id column. When set, the
    // numeric `ID` token is fetched from this endpoint instead of MAX(id)+1.
    let id_col = table_schema.columns.iter().find(|c| c.name == "id");
    if let Some(col) = id_col
        && let Some(pattern) = IdPattern::parse(&col.function)?
    {
        return generate_brace_id(state, tx, &table_schema.table, col, &pattern, body, auth_token).await;
    }
    let seq_endpoint = id_col
        .map(|c| c.function_endpoint.clone())
        .filter(|s| !s.trim().is_empty());
    let function_endpoint_path = id_col
        .map(|c| c.function_endpoint_path.clone())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "data".to_string());

    // Build parts without leading slash; join with '/'
    let mut parts: Vec<String> = Vec::new();
    // Position and width of the running number, e.g. 000ID/CC/2026/06 -> 0, 3
    let mut loc_id: usize = 0;
    let mut len_id: usize = 0;

    for (i_urut, token) in function_id_split.iter().enumerate() {
        if token == "%Y" {
            parts.push(chrono::Utc::now().format("%Y").to_string());
        } else if token == "%m" {
            parts.push(chrono::Utc::now().format("%m").to_string());
        } else if token == "%d" {
            parts.push(chrono::Utc::now().format("%d").to_string());
        } else if token == "%mROMAWI" {
            let m = chrono::Utc::now().format("%m").to_string();
            let roman = match m.as_str() {
                "01" => "I",
                "02" => "II",
                "03" => "III",
                "04" => "IV",
                "05" => "V",
                "06" => "VI",
                "07" => "VII",
                "08" => "VIII",
                "09" => "IX",
                "10" => "X",
                "11" => "XI",
                "12" => "XII",
                _ => "",
            };
            parts.push(roman.to_string());
        } else if token.contains("ID") {
            loc_id = i_urut;
            // Numeric suffix with zero-padding based on token, e.g. 000ID -> width 3
            len_id = token.replace("ID", "").len();
        } else if token.starts_with('{') && token.ends_with('}') {
            // Placeholder, likely {request.field}
            let key = token.trim_start_matches('{').trim_end_matches('}');
            if let Some(stripped) = key.strip_prefix("request.") {
                let val = body
                    .get(stripped)
                    .map(|v| v.to_string().replace('"', "").replace("null", ""))
                    .unwrap_or_default();
                if !val.is_empty() {
                    parts.push(val);
                }
            }
        } else if !token.is_empty() {
            // literal segment
            parts.push(token.clone());
        }
    }

    let id_prefix = parts.join("/"); // e.g. CC/2026/06
    let table = table_schema.table.as_str();
    let next_num: i64 = if let Some(function_endpoint) = &seq_endpoint {
        // Get the running number from the configured endpoint (no fallback).
        fetch_next_number_from_endpoint(function_endpoint, &function_endpoint_path, &id_prefix, "", body, auth_token).await?
    } else if let Some(tx) = tx {
        // Atomic counter in flx_sequences (row-locked UPDATE). The first use
        // of a prefix is seeded from the legacy MAX(id) so numbering continues.
        let scope = crate::nocode::sequences::id_scope(table, &id_prefix);
        match crate::nocode::sequences::try_increment(&mut *tx, &scope)
            .await
            .map_err(|e| format!("Sequence error: {}", e))?
        {
            Some(v) => v,
            None => {
                let legacy_next = query_next_number_from_max(state, Some(&mut *tx), table, &id_prefix, len_id).await?;
                crate::nocode::sequences::seed_and_take(&mut *tx, state.db_type.as_str(), &scope, legacy_next - 1)
                    .await
                    .map_err(|e| format!("Sequence error: {}", e))?
            }
        }
    } else {
        // MongoDB: no transaction, legacy MAX+1 lookup.
        query_next_number_from_max(state, None, table, &id_prefix, len_id).await?
    };

    parts.insert(loc_id.min(parts.len()), format!("{:0width$}", next_num, width = len_id));
    Ok(parts.join("/"))
}

/// Create one record in its own transaction (`POST /<route>`).
pub async fn perform_insert(
    state: &AppState,
    table_schema: &TableSchema,
    body: &Value,
    prepared: PreparedInsert,
    req: &InsertRequest<'_>,
) -> Result<InsertOutcome, String> {
    if state.db_type == DbType::Mongodb {
        return insert_mongo(state, table_schema, body, prepared, req).await;
    }
    let mut tx = state
        .store
        .begin_tx()
        .await
        .map_err(|e| format!("Error starting transaction: {}", e))?;
    match insert_in_tx(state, &mut *tx, table_schema, body, prepared, req).await {
        Ok(outcome) => {
            tx.commit()
                .await
                .map_err(|e| format!("Error committing transaction: {}", e))?;
            Ok(outcome)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

async fn insert_mongo(
    state: &AppState,
    table_schema: &TableSchema,
    body: &Value,
    prepared: PreparedInsert,
    req: &InsertRequest<'_>,
) -> Result<InsertOutcome, String> {
    let PreparedInsert { mut doc_map, fk_checks, function_id_split, details, .. } = prepared;
    validate_foreign_keys_batch(state, None, &fk_checks).await?;
    validate_unique_constraints_batch(
        state,
        None,
        &table_schema.table,
        &table_schema.indexes,
        &table_schema.columns,
        body,
    )
    .await?;
    if !function_id_split.is_empty() {
        let id = generate_custom_id(state, None, table_schema, body, &function_id_split, req.auth_token).await?;
        doc_map.insert("id".to_string(), Value::String(id));
    }

    let returned_val = state
        .store
        .insert(&table_schema.table, Value::Object(doc_map.clone()))
        .await
        .map_err(|e| format!("Error NCO-POST (mongo): {}", e))?;
    if returned_val != Value::Null && !doc_map.contains_key("id") {
        doc_map.insert("id".to_string(), returned_val);
    }
    let header_id = doc_map.get("id").cloned().unwrap_or(Value::Null);

    for mut batch in details {
        for resp in &mut batch.response_items {
            resp.insert(batch.foreign_key_column.clone(), header_id.clone());
            state
                .store
                .insert(&batch.target_table, Value::Object(resp.clone()))
                .await
                .map_err(|e| format!("Error inserting detail (mongo): {}", e))?;
        }
        doc_map.insert(
            batch.field,
            Value::Array(batch.response_items.into_iter().map(Value::Object).collect()),
        );
    }
    Ok(InsertOutcome { data: doc_map, touched_routes: Vec::new() })
}

/// The whole SQL create pipeline of a route inside a transaction the caller owns: FK / unique
/// checks, custom id, `validate_data`, pre/post-process, `details[]`, `on_create` triggers,
/// webhooks and audit trail. Never commits or rolls back: on `Err` the caller must roll back.
pub async fn insert_in_tx(
    state: &AppState,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    table_schema: &TableSchema,
    body: &Value,
    prepared: PreparedInsert,
    req: &InsertRequest<'_>,
) -> Result<InsertOutcome, String> {
    let PreparedInsert { mut insert_fields, mut doc_map, fk_checks, function_id_split, details } = prepared;
    let InsertRequest { route, auth_token, claims, audit_ctx, depth } = req;
    let (route, auth_token, claims) = (*route, *auth_token, *claims);

    // Batch validate all foreign keys in one query (inside the transaction).
    validate_foreign_keys_batch(state, Some(&mut *tx), &fk_checks).await?;

    // Batch validate unique constraints when all indexed columns are present.
    // The database unique index remains the final guard (a concurrent insert
    // between this check and the INSERT surfaces as a 409 via error mapping).
    validate_unique_constraints_batch(
        state,
        Some(&mut *tx),
        &table_schema.table,
        &table_schema.indexes,
        &table_schema.columns,
        body,
    )
    .await?;

    if !function_id_split.is_empty() {
        let id = generate_custom_id(state, Some(&mut *tx), table_schema, body, &function_id_split, auth_token).await?;
        doc_map.insert("id".to_string(), Value::String(id.clone()));
        insert_fields.push(("id".to_string(), InsertValue::Param(DbParam::Str(id))));
    }

    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());

    // VALIDATE_DATA (API based)
    if table_schema.post.validate_data.starts_with("API:") {
        crate::nocode::validate::validate_api_formula(&table_schema.post.validate_data, body, auth_token, claims).await?;
    }

    // VALIDATE_DATA (SQL based)
    if table_schema.post.validate_data.contains("SQL:") {
        let (built_sql, params) = crate::database::state::build_sql_and_params_from_formula_with_claims(
            &table_schema.post.validate_data,
            body,
            claims,
        )
        .map_err(|e| format!("Error building validation SQL: {}", e))?;
        let rows = tx
            .raw_sql(&built_sql, params)
            .await
            .map_err(|e| format!("Error validating data: {}", e))?;
        let Some(row) = rows.first() else {
            return Err("Validation data from table is empty. Please contact your administrator".to_string());
        };
        if !crate::helpers::validation_row_is_truthy(row).unwrap_or(false) {
            return Err("Validation data from table is not valid. Please contact your administrator".to_string());
        }
    }

    // PRE-PROCESS (SQL based)
    if table_schema.post.pre_process.contains("SQL:") {
        crate::database::state::execute_sql_formula_with_txstore(
            &mut *tx,
            table_schema.post.pre_process.clone(),
            body,
            route,
            claims,
        )
        .await
        .map_err(|e| format!("Error in pre-process: {}", e))?;
    }

    // INSERT, with RETURNING id when supported
    let (sql, params) = ds
        .preview_insert_with_returning(&table_schema.table, &insert_fields, &["id"])
        .or_else(|_| ds.preview_insert_with(&table_schema.table, &insert_fields))
        .map_err(|e| format!("Error compiling AST INSERT: {}", e))?;
    if *crate::ISDEBUG {
        log_output("QUERY", "POST(AST)", route, sql.clone(), true);
        log_output_lazy("PARAMS", "POST(AST)", route, || format!("{:?}", params), true);
    }
    let rows_returned = tx
        .raw_sql(&sql, params)
        .await
        .map_err(|e| format!("Error executing insert: {}", e))?;

    let mut inserted_id = match rows_returned.first() {
        // "id" column, or the first one
        Some(row) => row.get("id").or_else(|| row.get(0)).cloned().unwrap_or(Value::Null),
        // Fallback to what we generated/passed
        None => doc_map.get("id").cloned().unwrap_or(Value::Null),
    };
    // MySQL auto_increment (no RETURNING)
    if inserted_id == Value::Null
        && state.db_type == DbType::Mysql
        && let Ok(id_rows) = tx.raw_sql("SELECT LAST_INSERT_ID() as id", vec![]).await
        && let Some(row) = id_rows.first()
    {
        inserted_id = row.get("id").cloned().unwrap_or(Value::Null);
    }
    if inserted_id != Value::Null && !doc_map.contains_key("id") {
        doc_map.insert("id".to_string(), inserted_id.clone());
    }

    // Bulk insert prepared details
    for batch in details {
        let field = batch.field.clone();
        let items = insert_detail_batch(state, tx, &ds, batch, &inserted_id, route, audit_ctx).await?;
        doc_map.insert(field, Value::Array(items));
    }

    // POST-PROCESS (SQL based): request body overlaid with the stored values
    if table_schema.post.post_process.contains("SQL:") {
        let mut merged = body.as_object().cloned().unwrap_or_default();
        merged.extend(doc_map.iter().map(|(k, v)| (k.clone(), v.clone())));
        // Map id_new to id if id_new is not explicitly provided in the request
        if !merged.contains_key("id_new")
            && let Some(id_val) = merged.get("id").cloned()
        {
            merged.insert("id_new".to_string(), id_val);
        }
        crate::database::state::execute_sql_formula_with_txstore(
            &mut *tx,
            table_schema.post.post_process.clone(),
            &Value::Object(merged),
            route,
            claims,
        )
        .await
        .map_err(|e| format!("Error in post-process: {}", e))?;
    }

    let id_str = record_id_string(&doc_map);
    let mut effects = crate::nocode::trigger_engine::TriggerEffects::default();

    // Action triggers for on_create
    if !table_schema.action_triggers.is_empty() {
        let empty_old = serde_json::Map::new();
        let env = crate::nocode::trigger_engine::RouteEnv::new(state, table_schema, auth_token, *depth);
        let trigger_ctx = crate::nocode::trigger_engine::TriggerContext {
            parent_table: &table_schema.table,
            parent_pk: &id_str,
            old_record: &empty_old,
            new_record: &doc_map,
            request_body: body,
            actor_id: claims.map(|c| c.id.as_str()).filter(|s| !s.is_empty()),
            claims,
            env: Some(&env),
        };
        let executed = crate::nocode::trigger_engine::execute_triggers_audited(
            state.db_type.clone(),
            &mut *tx,
            table_schema,
            &trigger_ctx,
            "on_create",
            &crate::nocode::trigger_engine::TriggerAudit::from_ctx(audit_ctx),
        )
        .await
        .map_err(|e| crate::nocode::trigger_engine::wrap_error("Action trigger on_create failed", &e))?;
        for trig_name in executed {
            crate::audit::write_audit(&crate::audit::AuditEntry {
                at: chrono::Local::now().to_rfc3339(),
                actor_id: "system".to_string(),
                action: "TRIGGER_CREATE",
                route: &format!("{}:{}", route, trig_name),
                id: Some(&id_str),
                ip: None,
            });
        }
        effects = env.into_effects();
    }

    // CPOB structured audit trail (POST). Trigger write-backs already have their own rows.
    if crate::nocode::audit_trail::is_enabled(table_schema) {
        crate::nocode::audit_trail::record_create_in_tx(&mut *tx, table_schema, route, &id_str, &doc_map, audit_ctx)
            .await
            .map_err(|e| format!("Error recording audit trail: {}", e))?;
    }

    doc_map.extend(effects.parent_patch);

    // Transactional outbox: webhook rows commit together with the record.
    if !table_schema.webhooks.is_empty() {
        let actor = body.get("__actor_id__").and_then(|v| v.as_str());
        crate::nocode::outbox::enqueue_in_tx(&mut *tx, table_schema, route, "on_create", &id_str, actor, &doc_map, None)
            .await
            .map_err(|e| format!("Error queueing webhook: {}", e))?;
    }

    Ok(InsertOutcome { data: doc_map, touched_routes: effects.touched_routes })
}

/// Bulk insert one `details[]` batch under `header_id`; returns the items for the response.
async fn insert_detail_batch(
    state: &AppState,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    ds: &SqlStore,
    mut batch: PreparedDetailBatch,
    header_id: &Value,
    route: &str,
    audit_ctx: &crate::nocode::audit_trail::AuditContext<'_>,
) -> Result<Vec<Value>, String> {
    if batch.rows.is_empty() {
        return Ok(batch.response_items.into_iter().map(Value::Object).collect());
    }
    let fk_param = match header_id {
        Value::String(s) if batch.fk_type_data.to_lowercase().contains("int") => {
            s.parse::<i64>().map(DbParam::I64).unwrap_or_else(|_| DbParam::Str(s.clone()))
        }
        Value::String(s) => DbParam::Str(s.clone()),
        other => other.as_i64().map(DbParam::I64).unwrap_or_else(|| DbParam::Str(other.to_string())),
    };
    for r in &mut batch.rows {
        if let Some(slot) = r.get_mut(batch.fk_index) {
            *slot = InsertValue::Param(fk_param.clone());
        }
    }
    for resp in &mut batch.response_items {
        resp.insert(batch.foreign_key_column.clone(), header_id.clone());
    }

    let (bulk_sql, bulk_params) = ds
        .preview_insert_bulk(&batch.target_table, &batch.columns, &batch.rows)
        .map_err(|e| format!("Error building bulk insert for {}: {}", batch.target_table, e))?;
    if *crate::ISDEBUG {
        log_output("QUERY", "POST DETAIL BULK", route, bulk_sql.clone(), true);
        log_output_lazy("PARAMS", "POST DETAIL BULK", route, || format!("{:?}", bulk_params), true);
    }
    let built_bulk = crate::database::state::rehydrate_placeholders(&bulk_sql, state.db_type.as_str());
    tx.raw_sql(&built_bulk, bulk_params)
        .await
        .map_err(|e| format!("Error inserting detail items into {}: {}", batch.target_table, e))?;

    // CPOB audit trail for the detail entity (all rows are new).
    if let Some(t) = crate::nocode::audit_trail::audit_target_for_table(&batch.target_table) {
        let fk_val = match header_id {
            Value::String(s) => crate::nocode::audit_trail::typed_key_value(s, &batch.fk_type_data),
            other => other.clone(),
        };
        let after = crate::nocode::audit_trail::select_rows_where_eq(&mut *tx, &t, &batch.foreign_key_column, &fk_val)
            .await
            .map_err(|e| format!("Error recording audit trail: {}", e))?;
        crate::nocode::audit_trail::record_snapshot_diff_in_tx(
            &mut *tx,
            &t,
            &[],
            &after,
            crate::nocode::audit_trail::DETAIL_ACTIONS,
            audit_ctx,
            false,
        )
        .await?;
    }
    Ok(batch.response_items.into_iter().map(Value::Object).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::state::DbParam;
    use crate::storage::sql_store::{InsertValue, SqlStore};

    #[test]
    fn test_repo_structure_compiles() {
        assert_eq!(1, 1);
    }

    #[actix_web::test]
    async fn test_prepared_detail_batch_fk_injection_and_bulk_sql() {
        // 1. Simulate pre-allocated PreparedDetailBatch before transaction
        let mut batch = PreparedDetailBatch {
            field: "items".to_string(),
            target_table: "transaction_purchase_order_item".to_string(),
            foreign_key_column: "purchase_order_id".to_string(),
            fk_type_data: "int".to_string(),
            columns: vec![
                "purchase_order_id".to_string(),
                "material_id".to_string(),
                "qty_ordered".to_string(),
                "unit_price".to_string(),
            ],
            fk_index: 0,
            rows: vec![
                vec![
                    InsertValue::Param(DbParam::Null), // placeholder for header FK
                    InsertValue::Param(DbParam::I64(10)),
                    InsertValue::Param(DbParam::F64(500.0)),
                    InsertValue::Param(DbParam::F64(15000.0)),
                ],
                vec![
                    InsertValue::Param(DbParam::Null), // placeholder for header FK
                    InsertValue::Param(DbParam::I64(20)),
                    InsertValue::Param(DbParam::F64(250.0)),
                    InsertValue::Param(DbParam::F64(8000.0)),
                ],
            ],
            response_items: vec![
                serde_json::json!({ "material_id": 10, "qty_ordered": 500.0, "unit_price": 15000.0 })
                    .as_object()
                    .unwrap()
                    .clone(),
                serde_json::json!({ "material_id": 20, "qty_ordered": 250.0, "unit_price": 8000.0 })
                    .as_object()
                    .unwrap()
                    .clone(),
            ],
        };

        // 2. Simulate Header Insert resulting in header_id = 99
        let header_id = 99i64;
        let fk_param = DbParam::I64(header_id);

        for r in &mut batch.rows {
            r[batch.fk_index] = InsertValue::Param(fk_param.clone());
        }
        for resp in &mut batch.response_items {
            resp.insert(
                batch.foreign_key_column.clone(),
                serde_json::json!(header_id),
            );
        }

        // 3. Verify that FK slot was stamped with 99
        for r in &batch.rows {
            match &r[0] {
                InsertValue::Param(DbParam::I64(n)) => assert_eq!(*n, 99),
                _ => panic!("Expected DbParam::I64(99)"),
            }
        }
        for resp in &batch.response_items {
            assert_eq!(resp.get("purchase_order_id"), Some(&serde_json::json!(99)));
        }

        // 4. Test preview_insert_bulk compilation with SQLite pool
        let pool = sqlx::SqlitePool::connect_lazy("sqlite::memory:").unwrap();
        let write_pool = sqlx::SqlitePool::connect_lazy("sqlite::memory:").unwrap();
        let db_repo = std::sync::Arc::new(crate::database::sqlite::SqliteRepo { pool, write_pool });

        let ds_pg = SqlStore::new(db_repo.clone(), "postgres".to_string());
        let (sql_pg, params_pg) = ds_pg
            .preview_insert_bulk(&batch.target_table, &batch.columns, &batch.rows)
            .expect("Failed to build Postgres bulk insert");

        assert!(sql_pg.contains("INSERT INTO transaction_purchase_order_item"));
        assert!(sql_pg.contains("purchase_order_id,material_id,qty_ordered,unit_price"));
        assert_eq!(params_pg.len(), 8); // 4 columns * 2 rows = 8 params

        let ds_mysql = SqlStore::new(db_repo, "mysql".to_string());
        let (sql_mysql, params_mysql) = ds_mysql
            .preview_insert_bulk(&batch.target_table, &batch.columns, &batch.rows)
            .expect("Failed to build MySQL bulk insert");

        assert!(sql_mysql.contains("INSERT INTO transaction_purchase_order_item"));
        assert_eq!(params_mysql.len(), 8);
    }

    #[test]
    fn test_master_detail_entity_schema_file() {
        let schema_json = r#"{
            "table": "transaction_purchase_order",
            "columns": [],
            "details": [
                {
                    "field": "items",
                    "target_table": "transaction_purchase_order_item",
                    "foreign_key_column": "purchase_order_id",
                    "parent_key_column": "id",
                    "columns": ["material_id", "qty_ordered", "unit_price", "notes"],
                    "update_strategy": "replace",
                    "cascade_delete": true
                }
            ]
        }"#;
        let schema: TableSchema =
            serde_json::from_str(schema_json).expect("Failed to deserialize transaction_purchase_order");

        assert_eq!(schema.table, "transaction_purchase_order");
        assert_eq!(schema.details.len(), 1);
        let detail = &schema.details[0];
        assert_eq!(detail.field, "items");
        assert_eq!(detail.target_table, "transaction_purchase_order_item");
        assert_eq!(detail.foreign_key_column, "purchase_order_id");
        assert_eq!(detail.update_strategy.as_deref(), Some("replace"));
        assert_eq!(detail.cascade_delete, Some(true));
    }
}

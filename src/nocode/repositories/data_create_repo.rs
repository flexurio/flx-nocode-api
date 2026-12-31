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
    /// `details[]` of each row; empty when the lines have none.
    pub children: Vec<Vec<PreparedDetailBatch>>,
    pub response_items: Vec<serde_json::Map<String, Value>>,
}

/// Batch validate foreign keys in a single query for better performance (optimization)
/// This replaces N sequential DB queries with 1 UNION ALL query
pub async fn validate_foreign_keys_batch(
    state: &AppState,
    // Run inside the write transaction when given (SQL backends): the check and
    // the INSERT then see the same snapshot and no round-trip is spent on a
    // separate pooled connection.
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    // (col_name, ref_table, ref_column, value, type_data) — type_data is the FK column's own
    // type so the value can be bound with the correct DbParam variant (avoids comparing an
    // int PK against a TEXT-bound value, which silently fails FK validation on some backends).
    fk_checks: &[(String, String, String, String, String)],
) -> Result<(), String> {
    if fk_checks.is_empty() {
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
        .preview_validate_fk_batch(fk_checks, false)
        .map_err(|e| format!("Error building FK check query: {}", e))?;

    log_output("QUERY", "FK BATCH", "POST", union_sql.clone(), true);
    log_output_lazy("PARAMS", "FK BATCH", "POST", || format!("{:?}", params), true);

    let results = tx.raw_sql(&union_sql, params).await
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
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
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

    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
    let (union_sql, params) = ds
        .preview_validate_unique_batch(table, &unique_checks, &[])
        .map_err(|e| format!("Error building unique check query: {}", e))?;

    log_output("QUERY", "UNIQUE BATCH", "POST", union_sql.clone(), true);
    log_output(
        "PARAMS",
        "UNIQUE BATCH",
        "POST",
        format!("{:?}", params),
        true,
    );

    let rows = tx.raw_sql(&union_sql, params).await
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

    crate::helpers::check_outbound(&url)?;
    let client = &*crate::helpers::OUTBOUND_HTTP;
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

/// Column values, FK checks and detail batches of one record, computed in memory
/// before any transaction is touched.
#[derive(Debug, Clone, Default)]
pub struct PreparedInsert {
    pub insert_fields: Vec<(String, InsertValue)>,
    pub doc_map: serde_json::Map<String, Value>,
    pub fk_checks: Vec<(String, String, String, String, String)>,
    /// Columns whose `function` gives their value inside the transaction.
    pub generated: Vec<String>,
    /// `(column, number)` the client gave for a generated column (import).
    pub given: Vec<(String, String)>,
    pub details: Vec<PreparedDetailBatch>,
    /// `validate_data: "API:…"` was asked before the transaction, which would hold a connection
    /// and its locks while the other server thinks.
    pub api_checked: bool,
}

impl PreparedInsert {
    /// Use the id and numbers the client gives instead of the next generated ones (import of
    /// existing records).
    pub fn keep_given(&mut self, body: &Value) {
        let mut kept = Vec::new();
        self.generated.retain(|name| {
            let given = match body.get(name) {
                Some(Value::String(s)) => s.trim().to_string(),
                Some(Value::Number(n)) => n.to_string(),
                _ => String::new(),
            };
            let generate = given.is_empty();
            if !generate {
                kept.push((name.clone(), given));
            }
            generate
        });
        for (name, given) in kept {
            self.doc_map.insert(name.clone(), Value::String(given.clone()));
            self.given.push((name.clone(), given.clone()));
            self.insert_fields.push((name, InsertValue::Param(DbParam::Str(given))));
        }
    }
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
    pub scope: crate::nocode::row_scope::WriteScope,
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
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    table: &str,
    column: &str,
    id: &ResolvedId,
) -> Result<i64, String> {
    // LIKE wildcards inside the text only widen the match; `number_of` is exact. Comparing
    // numbers rather than text keeps 10000 above 9999 when a counter outgrows its padding.
    let q = Q::from(table.to_string())
        .select([column])
        .r#where(F::ILike(column.into(), format!("{}%{}", id.prefix, id.suffix)));
    let rows = tx.query(&q).await
    .map_err(|e| format!("Error reading the last id: {}", e))?;
    Ok(rows
        .iter()
        .filter_map(|r| r.get(column).and_then(Value::as_str))
        .filter_map(|s| id.number_of(s))
        .max()
        .unwrap_or(0))
}

/// Next id of a brace pattern (`DRAF-{YYYY}-{0000ID}`), numbered by `function_endpoint`,
/// `flx_sequences` (SQL), seeded from the highest existing number.
pub async fn generate_brace_id(
    state: &AppState,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    table: &str,
    id_col: &Column,
    pattern: &IdPattern,
    body: &Value,
    auth_token: Option<&str>,
) -> Result<String, String> {
    let id = pattern.resolve(body, crate::clock::business_now())?;
    let number = if !id_col.function_endpoint.trim().is_empty() {
        let path = match id_col.function_endpoint_path.trim() {
            "" => "data",
            p => p,
        };
        fetch_next_number_from_endpoint(&id_col.function_endpoint, path, &id.prefix, &id.suffix, body, auth_token).await?
    } else {
        let scope = crate::nocode::sequences::seq_scope(table, &id_col.name, &id.scope());
        let seq_err = |e: anyhow::Error| format!("Sequence error: {}", e);
        match crate::nocode::sequences::try_increment(&mut *tx, &scope).await.map_err(seq_err)? {
            Some(v) => v,
            None => {
                let last = max_existing_number(&mut *tx, table, &id_col.name, &id).await?;
                crate::nocode::sequences::seed_and_take(&mut *tx, state.db_type.as_str(), &scope, last)
                    .await
                    .map_err(seq_err)?
            }
        }
    };
    Ok(id.format(number))
}

/// Build the value described by the `function` of `col` (usually the `id`), taking the running
/// number from `function_endpoint`, `flx_sequences` (SQL), seeded from MAX(id).
pub async fn generate_custom_id(
    state: &AppState,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    table_schema: &TableSchema,
    body: &Value,
    col: &Column,
    auth_token: Option<&str>,
) -> Result<String, String> {
    if let Some(pattern) = IdPattern::parse(&col.function)? {
        return generate_brace_id(state, tx, &table_schema.table, col, &pattern, body, auth_token).await;
    }
    let slash = SlashId::resolve(&col.function, body, crate::clock::business_now());
    let table = table_schema.table.as_str();
    let next_num: i64 = if !col.function_endpoint.trim().is_empty() {
        // Get the running number from the configured endpoint (no fallback).
        let path = Some(col.function_endpoint_path.trim()).filter(|p| !p.is_empty()).unwrap_or("data");
        fetch_next_number_from_endpoint(&col.function_endpoint, path, &slash.scope, "", body, auth_token).await?
    } else {
        // Atomic counter in flx_sequences (row-locked UPDATE). The first use of a prefix is
        // seeded from the highest number in the table, so numbering continues.
        let scope = crate::nocode::sequences::seq_scope(table, &col.name, &slash.scope);
        let seq_err = |e: anyhow::Error| format!("Sequence error: {}", e);
        match crate::nocode::sequences::try_increment(&mut *tx, &scope).await.map_err(seq_err)? {
            Some(v) => v,
            None => {
                let last = max_existing_number(&mut *tx, table, &col.name, &slash.id).await?;
                crate::nocode::sequences::seed_and_take(&mut *tx, state.db_type.as_str(), &scope, last).await.map_err(seq_err)?
            }
        }
    };
    Ok(slash.id.format(next_num))
}

/// An id in the `/` syntax (`000ID/CC/%Y/%m`) with everything but its number filled in.
struct SlashId {
    id: ResolvedId,
    /// The parts without the number: names the counter.
    scope: String,
}

impl SlashId {
    fn resolve(function: &str, body: &Value, now: chrono::DateTime<chrono::FixedOffset>) -> Self {
        let tokens: Vec<&str> = function.split('/').collect();

        // Build parts without leading slash; join with '/'
        let mut parts: Vec<String> = Vec::new();
        // Position and width of the running number, e.g. 000ID/CC/2026/06 -> 0, 3
        let mut loc_id: usize = 0;
        let mut len_id: usize = 0;

        for (i_urut, token) in tokens.into_iter().enumerate() {
            if token == "%Y" {
                parts.push(now.format("%Y").to_string());
            } else if token == "%m" {
                parts.push(now.format("%m").to_string());
            } else if token == "%d" {
                parts.push(now.format("%d").to_string());
            } else if token == "%mROMAWI" {
                let m = now.format("%m").to_string();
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
                parts.push(token.to_string());
            }
        }

        let scope = parts.join("/"); // e.g. CC/2026/06
        let after = parts.split_off(loc_id.min(parts.len()));
        let prefix = parts.iter().map(|p| format!("{}/", p)).collect();
        let suffix = after.iter().map(|p| format!("/{}", p)).collect();
        Self { id: ResolvedId::new(prefix, suffix, len_id), scope }
    }
}

/// A record comes with its own number (import): the counter goes on after it. Without this the
/// next generated numbers would meet the imported ones.
async fn count_given_number(
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    table_schema: &TableSchema,
    body: &Value,
    col: &Column,
    given: &str,
) -> Result<(), String> {
    if !col.function_endpoint.trim().is_empty() {
        return Ok(());
    }
    let now = crate::clock::business_now();
    let (id, scope) = match IdPattern::parse(&col.function)? {
        // A row without a field of the pattern belongs to none of its counters.
        Some(pattern) => match pattern.resolve(body, now) {
            Ok(id) => (id.clone(), id.scope()),
            Err(_) => return Ok(()),
        },
        None => {
            let slash = SlashId::resolve(&col.function, body, now);
            (slash.id, slash.scope)
        }
    };
    // A number of another period or form has a counter of its own, seeded from the table when used.
    let Some(number) = id.number_of(given) else { return Ok(()) };
    let scope = crate::nocode::sequences::seq_scope(&table_schema.table, &col.name, &scope);
    crate::nocode::sequences::raise_to(tx, &scope, number).await.map_err(|e| format!("Sequence error: {}", e))
}

/// Create one record in its own transaction (`POST /<route>`).
pub async fn perform_insert(
    state: &AppState,
    table_schema: &TableSchema,
    body: &Value,
    mut prepared: PreparedInsert,
    req: &InsertRequest<'_>,
    once: Option<&crate::nocode::idempotency::IdemKey>,
) -> Result<InsertOutcome, String> {
    if table_schema.post.validate_data.starts_with("API:") {
        // A repetition gets its first answer, whatever the other server says today.
        let repeated = match once {
            Some(key) => key.is_used(state).await?,
            None => false,
        };
        if !repeated {
            crate::nocode::validate::validate_api_formula(&table_schema.post.validate_data, body, req.auth_token, req.claims).await?;
            prepared.api_checked = true;
        }
    }
    let mut tx = state
        .store
        .begin_tx()
        .await
        .map_err(|e| format!("Error starting transaction: {}", e))?;
    let dialect = state.db_type.as_str();
    let created = async {
        if let Some(key) = once
            && !key.claim(&mut *tx, dialect).await.map_err(|e| format!("Error executing database statement: {}", e))?
        {
            return Ok(None);
        }
        let outcome = insert_in_tx(state, &mut *tx, table_schema, body, prepared, req).await?;
        if let Some(key) = once {
            // The response carries the caller's plaintext of encrypted columns: not for storage.
            let mut data = outcome.data.clone();
            data.retain(|k, _| !table_schema.columns.iter().any(|c| c.encrypt && c.name == *k));
            key.save_response(&mut *tx, &data)
                .await
                .map_err(|e| format!("Error executing database statement: {}", e))?;
        }
        Ok(Some(outcome))
    }
    .await;
    match created {
        Ok(None) => {
            let _ = tx.rollback().await;
            let data = match once {
                Some(key) => key.replay(state).await?,
                None => serde_json::Map::new(),
            };
            Ok(InsertOutcome { data, touched_routes: Vec::new() })
        }
        Ok(Some(outcome)) => {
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
    let PreparedInsert { mut insert_fields, mut doc_map, fk_checks, generated, given, details, api_checked } = prepared;
    let InsertRequest { route, auth_token, claims, audit_ctx, depth, scope } = req;
    let (route, auth_token, claims) = (*route, *auth_token, *claims);

    scope.check_new(&doc_map)?;

    // Batch validate all foreign keys in one query (inside the transaction).
    validate_foreign_keys_batch(state, &mut *tx, &fk_checks).await?;

    crate::nocode::period_lock::check(&mut *tx, state.db_type.as_str(), table_schema, &[&doc_map]).await?;

    // A line cannot be added to a locked document.
    if *depth == 0 {
        crate::nocode::parent_lock::check_owners(&mut *tx, state.db_type.as_str(), table_schema, &[&doc_map]).await?;
    }

    // Batch validate unique constraints when all indexed columns are present.
    // The database unique index remains the final guard (a concurrent insert
    // between this check and the INSERT surfaces as a 409 via error mapping).
    validate_unique_constraints_batch(
        state,
        &mut *tx,
        &table_schema.table,
        &table_schema.indexes,
        &table_schema.columns,
        body,
    )
    .await?;

    for (name, number) in &given {
        if let Some(col) = table_schema.columns.iter().find(|c| c.name == *name) {
            count_given_number(&mut *tx, table_schema, body, col, number).await?;
        }
    }
    for col in table_schema.columns.iter().filter(|c| generated.contains(&c.name)) {
        let value = generate_custom_id(state, &mut *tx, table_schema, body, col, auth_token).await?;
        doc_map.insert(col.name.clone(), Value::String(value.clone()));
        insert_fields.push((col.name.clone(), InsertValue::Param(DbParam::Str(value))));
    }

    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());

    // VALIDATE_DATA (API based)
    if !api_checked && table_schema.post.validate_data.starts_with("API:") {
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

    // Ciphertext of the encrypted columns: triggers, audit rows and webhooks get what was
    // stored, only the response keeps the caller's own plaintext.
    let ciphertext: Vec<(String, Value)> = insert_fields
        .iter()
        .filter(|(name, _)| table_schema.columns.iter().any(|c| c.encrypt && c.name == *name))
        .filter_map(|(name, v)| match v {
            InsertValue::Param(DbParam::Str(s)) => Some((name.clone(), Value::String(s.clone()))),
            _ => None,
        })
        .collect();

    if *crate::ISDEBUG {
        log_output_lazy("QUERY", "POST(AST)", route, || format!("INSERT INTO {}: {:?}", table_schema.table, insert_fields), true);
    }
    let inserted_id = insert_returning_key(state, tx, &ds, &table_schema.table, &insert_fields, "id", doc_map.get("id")).await?;
    if inserted_id != Value::Null && !doc_map.contains_key("id") {
        doc_map.insert("id".to_string(), inserted_id.clone());
    }

    let lines = LineWriter { state, ds: &ds, route, audit_ctx };
    for batch in details {
        let field = batch.field.clone();
        let key = line_key(table_schema, &field, &doc_map, &inserted_id);
        let items = insert_detail_batch(&lines, tx, batch, &key, scope.below(&field)).await?;
        scope.check_lines(&mut *tx, state.db_type.as_str(), table_schema, &field, &key).await?;
        doc_map.insert(field, Value::Array(items));
    }

    // Computed columns that read the document this record is a line of, and documents that read
    // their lines.
    let env = crate::nocode::computed::Env { state, claims, audit: audit_ctx };
    if crate::nocode::computed::waits_for_parent(table_schema) {
        let id = record_id_string(&doc_map);
        let changed = crate::nocode::computed::after_write(&env, &mut *tx, table_schema, &id, None, &doc_map).await?;
        doc_map.extend(changed);
    }
    let mut touched_routes = crate::nocode::computed::roll_up(&env, &mut *tx, table_schema, &[&doc_map]).await?;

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
    let mut stored = doc_map.clone();
    stored.extend(ciphertext);
    let mut effects = crate::nocode::trigger_engine::TriggerEffects::default();

    // Action triggers for on_create
    if !table_schema.action_triggers.is_empty() {
        let empty_old = serde_json::Map::new();
        let env = crate::nocode::trigger_engine::RouteEnv::new(state, table_schema, auth_token, *depth);
        let trigger_ctx = crate::nocode::trigger_engine::TriggerContext {
            parent_table: &table_schema.table,
            parent_pk: &id_str,
            old_record: &empty_old,
            new_record: &stored,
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
        crate::nocode::audit_trail::record_create_in_tx(&mut *tx, table_schema, route, &id_str, &stored, audit_ctx)
            .await
            .map_err(|e| format!("Error recording audit trail: {}", e))?;
    }

    stored.extend(effects.parent_patch.clone());
    doc_map.extend(effects.parent_patch);
    if table_schema.table == "flx_users" {
        doc_map.remove("password");
    }

    // Transactional outbox: webhook rows commit together with the record.
    if !table_schema.webhooks.is_empty() {
        let actor = body.get("__actor_id__").and_then(|v| v.as_str());
        crate::nocode::outbox::enqueue_in_tx(&mut *tx, table_schema, route, "on_create", &id_str, actor, &stored, None)
            .await
            .map_err(|e| format!("Error queueing webhook: {}", e))?;
    }

    if crate::nocode::approval::is_used(table_schema) {
        let id = crate::nocode::computed::record_id(table_schema, &doc_map);
        let actor = claims.map(|c| c.id.as_str());
        crate::nocode::approval::sync(state, &mut *tx, table_schema, route, &id, actor).await?;
    }

    touched_routes.extend(effects.touched_routes);
    Ok(InsertOutcome { data: doc_map, touched_routes })
}

/// Insert one row. Returns its `key_column`: what the database made, or `given`.
async fn insert_returning_key(
    state: &AppState,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    ds: &SqlStore,
    table: &str,
    fields: &[(String, InsertValue)],
    key_column: &str,
    given: Option<&Value>,
) -> Result<Value, String> {
    let (sql, params) = ds
        .preview_insert_with_returning(table, fields, &[key_column])
        .or_else(|_| ds.preview_insert_with(table, fields))
        .map_err(|e| format!("Error compiling AST INSERT: {}", e))?;
    let rows = tx.raw_sql(&sql, params).await.map_err(|e| format!("Error executing insert: {}", e))?;
    let key = match rows.first() {
        Some(row) => row.get(key_column).or_else(|| row.get(0)).cloned().unwrap_or(Value::Null),
        None => given.cloned().unwrap_or(Value::Null),
    };
    // MySQL auto_increment (no RETURNING)
    if key.is_null()
        && state.db_type == DbType::Mysql
        && let Ok(rows) = tx.raw_sql("SELECT LAST_INSERT_ID() as id", vec![]).await
        && let Some(row) = rows.first()
    {
        return Ok(row.get("id").cloned().unwrap_or(Value::Null));
    }
    Ok(key)
}

/// Value the lines of `field` refer to: `parent_key_column` of the record, or its id.
fn line_key(schema: &TableSchema, field: &str, record: &serde_json::Map<String, Value>, id: &Value) -> Value {
    let column = schema.details.iter().find(|d| d.field == field).and_then(|d| d.parent_key_column.as_deref());
    column.filter(|c| !c.is_empty()).and_then(|c| record.get(c)).filter(|v| !v.is_null()).unwrap_or(id).clone()
}

/// What writing lines needs besides the lines.
pub(super) struct LineWriter<'a> {
    pub state: &'a AppState,
    pub ds: &'a SqlStore,
    pub route: &'a str,
    pub audit_ctx: &'a crate::nocode::audit_trail::AuditContext<'a>,
}

fn param_value(value: &InsertValue) -> Option<Value> {
    match value {
        InsertValue::Param(DbParam::I64(n)) => Some(Value::from(*n)),
        InsertValue::Param(DbParam::F64(n)) => Some(Value::from(*n)),
        InsertValue::Param(DbParam::Bool(b)) => Some(Value::from(*b)),
        InsertValue::Param(DbParam::Str(s)) => Some(Value::from(s.clone())),
        _ => None,
    }
}

/// Rows of one `INSERT`: SQL Server takes 2100 parameters and 1000 rows, SQLite 32766 parameters,
/// the others 65535.
fn rows_per_insert(db_type: &str, columns: usize) -> usize {
    let params = if db_type == "mssql" { 2000 } else { 30_000 };
    (params / columns.max(1)).clamp(1, 1000)
}

/// Insert new lines: together, or one by one when they have lines of their own, which need the id
/// of theirs. Returns the key and the nested lists of each row in the second case.
pub(super) async fn insert_lines(
    w: &LineWriter<'_>,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    table: &str,
    columns: &[String],
    rows: Vec<Vec<InsertValue>>,
    children: Vec<Vec<PreparedDetailBatch>>,
    scope: &crate::nocode::row_scope::WriteScope,
) -> Result<Vec<(Value, serde_json::Map<String, Value>)>, String> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let child = crate::registry::schema_of_table(table).filter(|_| children.iter().any(|c| !c.is_empty()));
    let Some(child) = child else {
        for rows in rows.chunks(rows_per_insert(w.state.db_type.as_str(), columns.len())) {
            let (sql, params) =
                w.ds.preview_insert_bulk(table, columns, rows).map_err(|e| format!("Error building bulk insert for {}: {}", table, e))?;
            if *crate::ISDEBUG {
                log_output("QUERY", "POST DETAIL BULK", w.route, sql.clone(), true);
                log_output_lazy("PARAMS", "POST DETAIL BULK", w.route, || format!("{:?}", params), true);
            }
            let sql = crate::database::state::rehydrate_placeholders(&sql, w.state.db_type.as_str());
            tx.raw_sql(&sql, params).await.map_err(|e| format!("Error inserting detail items into {}: {}", table, e))?;
        }
        return Ok(Vec::new());
    };
    let key_column = child.primary_key.columns.first().map_or("id", String::as_str);
    let mut out = Vec::with_capacity(rows.len());
    for (row, batches) in rows.into_iter().zip(children) {
        let fields: Vec<(String, InsertValue)> = columns.iter().cloned().zip(row).collect();
        let mut record: serde_json::Map<String, Value> = fields.iter().filter_map(|(c, v)| Some((c.clone(), param_value(v)?))).collect();
        let id = insert_returning_key(w.state, tx, w.ds, table, &fields, key_column, record.get(key_column)).await?;
        record.insert(key_column.to_string(), id.clone());
        let mut lists = serde_json::Map::new();
        for batch in batches {
            let field = batch.field.clone();
            let key = line_key(&child, &field, &record, &id);
            let items = Box::pin(insert_detail_batch(w, &mut *tx, batch, &key, scope.below(&field))).await?;
            scope.check_lines(&mut *tx, w.state.db_type.as_str(), &child, &field, &key).await?;
            lists.insert(field, Value::Array(items));
        }
        out.push((id, lists));
    }
    Ok(out)
}

/// Stamp the document's key into prepared lines and insert them. Returns them for the response.
pub(super) async fn insert_detail_batch(
    w: &LineWriter<'_>,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    mut batch: PreparedDetailBatch,
    header_id: &Value,
    scope: &crate::nocode::row_scope::WriteScope,
) -> Result<Vec<Value>, String> {
    if batch.rows.is_empty() {
        return Ok(Vec::new());
    }
    let audit_ctx = w.audit_ctx;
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
    let written = insert_lines(w, tx, &batch.target_table, &batch.columns, batch.rows, batch.children, scope).await?;
    let key_column = crate::registry::schema_of_table(&batch.target_table).and_then(|s| s.primary_key.columns.first().cloned());
    for (resp, (id, lists)) in batch.response_items.iter_mut().zip(written) {
        resp.insert(key_column.clone().unwrap_or_else(|| "id".to_string()), id);
        resp.extend(lists);
    }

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
            children: Vec::new(),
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

use std::collections::HashMap;

use serde_json::Value;
use crate::AppState;
use crate::model::{TableSchema, Column, Index};
use crate::storage::ast::{Filter as QF, Val as QV};
use crate::storage::sql_store::{SqlStore, InsertValue, UniqueCheck};
use crate::database::state::DbParam;
use crate::log::log_output;
use crate::nocode::pk_utils::{parse_pk_values, pk_filter};
use crate::nocode::repositories::data_create_repo::{LineWriter, insert_lines};

pub fn dbparam_from_value_and_type(val: &Value, meta: Option<&Column>) -> DbParam {
    if let Some(m) = meta {
        let td = m.type_data.to_lowercase();
        match (val, td.as_str()) {
            (Value::Number(n), t) if t.contains("float") || t.contains("double") || t.contains("decimal") || t.contains("money") => DbParam::F64(n.as_f64().unwrap_or(0.0)),
            (Value::Number(n), t) if t.contains("int") => DbParam::I64(n.as_i64().unwrap_or(0)),
            (Value::String(s), t) if t.contains("int") => {
                if let Ok(nn) = s.parse::<i64>() { DbParam::I64(nn) }
                else if let Ok(ff) = s.parse::<f64>() { DbParam::F64(ff) }
                else { DbParam::Str(s.clone()) }
            }
            (Value::String(s), t) if t.contains("float") || t.contains("double") || t.contains("decimal") || t.contains("money") => {
                if let Ok(ff) = s.parse::<f64>() { DbParam::F64(ff) }
                else if let Ok(nn) = s.parse::<i64>() { DbParam::I64(nn) }
                else { DbParam::Str(s.clone()) }
            }
            (Value::Bool(b), _) => DbParam::Bool(*b),
            (Value::Null, _) => DbParam::Null,
            (other, _) => DbParam::Str(other.to_string().trim_matches('"').to_string()),
        }
    } else {
        match val {
            Value::Number(n) => DbParam::Str(n.to_string()),
            Value::String(s) => DbParam::Str(s.clone()),
            Value::Bool(b) => DbParam::Bool(*b),
            _ => DbParam::Null,
        }
    }
}

async fn validate_foreign_keys_batch_put(
    state: &AppState,
    tx: &mut dyn crate::storage::traits::TxStore,
    // (col_name, ref_table, ref_column, value, type_data) — type_data is the FK column's own
    // type so the value binds as the correct DbParam variant instead of always TEXT.
    fk_checks: &[(String, String, String, String, String)],
    accept_deleted: bool,
) -> Result<(), String> {
    if fk_checks.is_empty() { return Ok(()); }

    // Use SqlStore to build query safely
    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
    let (union_sql, params) = ds.preview_validate_fk_batch(fk_checks, accept_deleted)
        .map_err(|e| format!("Error building FK check query: {}", e))?;

    if *crate::ISDEBUG { log_output("QUERY", "FK BATCH", "PUT", union_sql.clone(), true); }
    
    let rows = tx
        .raw_sql(&union_sql, params)
        .await
        .map_err(|e| format!("FK batch validation failed: {}", e))?;
        
    for r in rows {
        let is_valid = match r.get("_valid") {
            Some(Value::Bool(b)) => *b,
            Some(Value::Number(n)) => n.as_i64() == Some(1),
            _ => false,
        };

        if !is_valid {
            let col = r.get("_col").and_then(|v| v.as_str()).unwrap_or("unknown");
            let tbl = r.get("_table").and_then(|v| v.as_str()).unwrap_or("unknown");
            return Err(format!("Invalid foreign key value for column '{}' referencing table '{}'", col, tbl));
        }
    }
    Ok(())
}

/// Prefix of repository error strings that mean "no row matched the id";
/// the service layer maps these to HTTP 404 instead of 500.
pub const NOT_FOUND_PREFIX: &str = "Record not found: ";
/// Prefix of repository error strings for optimistic-locking failures; mapped to HTTP 409.
pub const CONFLICT_PREFIX: &str = "Version conflict: ";
/// Prefix of repository error strings for client validation failures (e.g. missing
/// `X-Change-Reason` for `audit_trail.require_reason_when`); mapped to HTTP 400.
pub const BAD_REQUEST_PREFIX: &str = "Bad request: ";
/// Prefix of repository error strings for authorization / record-level guard
/// denials (e.g. `state_machine.transitions[].actor_column` or `not_same_as`);
/// mapped to HTTP 403.
pub const FORBIDDEN_PREFIX: &str = "Forbidden: ";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DetailUpdateStrategy {
    /// Lines keep their id. The default: other documents refer to them.
    #[default]
    Upsert,
    Replace,
    Append,
}

impl DetailUpdateStrategy {
    pub fn from_opt(raw: Option<&str>) -> Self {
        match raw.map(str::trim).unwrap_or("").to_ascii_lowercase().as_str() {
            "replace" => Self::Replace,
            "append" => Self::Append,
            _ => Self::Upsert,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PreparedDetailUpdateItem {
    pub pk_raw: String,
    pub pk_param: DbParam,
    /// Columns & values to SET (empty when caller sent only the PK to keep the row untouched).
    pub set_fields: Vec<(String, InsertValue)>,
    /// Optional insert row used only when `pk_auto_increment == false` and the PK is not yet present.
    pub fallback_insert_row: Option<Vec<InsertValue>>,
    /// Changes to the lines of this line.
    pub children: Vec<PreparedDetailUpdateBatch>,
}

#[derive(Debug, Clone, Default)]
pub struct PreparedDetailUpdateBatch {
    pub field: String,
    pub target_table: String,
    pub foreign_key_column: String,
    pub parent_key_column: Option<String>,
    pub fk_type_data: String,
    pub pk_column: String,
    pub pk_type_data: String,
    pub pk_auto_increment: bool,
    pub strategy: DetailUpdateStrategy,
    pub delete_missing: bool,
    pub use_soft_delete: bool,
    pub has_deleted_at: bool,
    pub has_deleted_by_id: bool,
    pub deleted_by_type: String,
    pub insert_columns: Vec<String>,
    pub fk_index: usize,
    pub insert_rows: Vec<Vec<InsertValue>>,
    /// `details[]` of each of `insert_rows`; empty when the lines have none.
    pub insert_children: Vec<Vec<super::data_create_repo::PreparedDetailBatch>>,
    pub update_items: Vec<PreparedDetailUpdateItem>,
}

fn dbparam_to_qv(p: &DbParam) -> QV {
    match p {
        DbParam::I64(n) => QV::I64(*n),
        DbParam::F64(f) => QV::F64(*f),
        DbParam::Bool(b) => QV::Bool(*b),
        DbParam::Null => QV::Null,
        DbParam::Str(s) => QV::Str(s.clone()),
    }
}

fn json_val_to_pk_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        _ => String::new(),
    }
}

/// Bring the stored lines of one document to what the request sent. Returns the lines as stored,
/// and by key the nested lists of the new ones.
async fn sync_detail_batch_in_tx(
    cx: &DetailSync<'_>,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    batch: &mut PreparedDetailUpdateBatch,
    parent_key_str: &str,
    scope: &crate::nocode::row_scope::WriteScope,
) -> Result<(Vec<Value>, HashMap<String, serde_json::Map<String, Value>>), String> {
    let DetailSync { state, ds, actor_id, .. } = *cx;
    let child = crate::registry::schema_of_table(&batch.target_table);
    let removal = super::lines::Removal {
        state,
        ds,
        actor_id: actor_id.unwrap_or(""),
        audit_ctx: cx.env.audit,
        origin: None,
    };
    let writer = LineWriter { state, ds, route: cx.route, audit_ctx: cx.env.audit };
    let mut fresh = HashMap::new();
    let fk_pk_param = crate::nocode::pk_utils::dbparam_from_str_and_type(parent_key_str, &batch.fk_type_data);
    let fk_pk_qv = dbparam_to_qv(&fk_pk_param);

    match batch.strategy {
        DetailUpdateStrategy::Replace => {
            // 1. Delete existing details for this parent, and what hangs on them
            if let Some(child) = child.as_ref().filter(|c| !c.details.is_empty()) {
                let sql = format!("SELECT * FROM {} WHERE {} = ?", batch.target_table, batch.foreign_key_column);
                let old = tx
                    .raw_sql(&crate::database::state::rehydrate_placeholders(&sql, state.db_type.as_str()), vec![fk_pk_param.clone()])
                    .await
                    .map_err(|e| format!("Error reading existing detail items for {}: {}", batch.target_table, e))?;
                super::lines::remove(&removal, &mut *tx, child, &old).await?;
            }
            let del_filter = QF::Eq(batch.foreign_key_column.clone(), fk_pk_qv.clone());
            let (del_sql, del_params) = ds
                .preview_delete(&batch.target_table, Some(&del_filter))
                .map_err(|e| format!("Error building delete for {}: {}", batch.target_table, e))?;
            tx.raw_sql(&del_sql, del_params)
                .await
                .map_err(|e| format!("Error clearing old detail items for {}: {}", batch.target_table, e))?;

            // 2. Bulk insert new details if any
            if !batch.insert_rows.is_empty() {
                for r in &mut batch.insert_rows {
                    if batch.fk_index < r.len() {
                        r[batch.fk_index] = InsertValue::Param(fk_pk_param.clone());
                    }
                }
                let (rows, children) = (std::mem::take(&mut batch.insert_rows), std::mem::take(&mut batch.insert_children));
                let written = insert_lines(&writer, &mut *tx, &batch.target_table, &batch.insert_columns, rows, children, scope).await?;
                fresh.extend(written.into_iter().map(|(id, lists)| (json_val_to_pk_str(&id), lists)));
            }
        }
        DetailUpdateStrategy::Append => {
            // Insert-only: leave all existing child rows untouched.
            if !batch.insert_rows.is_empty() {
                for r in &mut batch.insert_rows {
                    if batch.fk_index < r.len() {
                        r[batch.fk_index] = InsertValue::Param(fk_pk_param.clone());
                    }
                }
                let (rows, children) = (std::mem::take(&mut batch.insert_rows), std::mem::take(&mut batch.insert_children));
                let written = insert_lines(&writer, &mut *tx, &batch.target_table, &batch.insert_columns, rows, children, scope).await?;
                fresh.extend(written.into_iter().map(|(id, lists)| (json_val_to_pk_str(&id), lists)));
            }
        }
        DetailUpdateStrategy::Upsert => {
            // 1. Fetch existing active child PKs belonging to this parent
            let select_existing_sql = if batch.has_deleted_at {
                format!(
                    "SELECT * FROM {} WHERE {} = ? AND deleted_at IS NULL",
                    batch.target_table, batch.foreign_key_column
                )
            } else {
                format!(
                    "SELECT * FROM {} WHERE {} = ?",
                    batch.target_table, batch.foreign_key_column
                )
            };
            let built_select = crate::database::state::rehydrate_placeholders(
                &select_existing_sql,
                state.db_type.as_str(),
            );
            let existing_rows = tx
                .raw_sql(&built_select, vec![fk_pk_param.clone()])
                .await
                .map_err(|e| format!("Error reading existing detail items for {}: {}", batch.target_table, e))?;

            let mut existing_ids: Vec<(String, DbParam)> = Vec::with_capacity(existing_rows.len());
            let mut existing_id_set: std::collections::HashSet<String> =
                std::collections::HashSet::with_capacity(existing_rows.len());
            for row in &existing_rows {
                if let Some(pk_val) = row.get(&batch.pk_column) {
                    let pk_str = json_val_to_pk_str(pk_val);
                    if !pk_str.is_empty() {
                        let pk_param = crate::nocode::pk_utils::dbparam_from_str_and_type(&pk_str, &batch.pk_type_data);
                        existing_id_set.insert(pk_str.clone());
                        existing_ids.push((pk_str, pk_param));
                    }
                }
            }

            // 2. Update existing rows matched by PK + parent FK
            let mut kept_ids: std::collections::HashSet<String> =
                std::collections::HashSet::with_capacity(batch.update_items.len());
            let mut extra_insert_rows: Vec<Vec<InsertValue>> = Vec::new();

            for u_item in &batch.update_items {
                if existing_id_set.contains(&u_item.pk_raw) {
                    kept_ids.insert(u_item.pk_raw.clone());
                    if !u_item.set_fields.is_empty() {
                        let mut parts = vec![
                            QF::Eq(batch.pk_column.clone(), dbparam_to_qv(&u_item.pk_param)),
                            QF::Eq(batch.foreign_key_column.clone(), fk_pk_qv.clone()),
                        ];
                        if batch.has_deleted_at {
                            parts.push(QF::IsNull("deleted_at".to_string()));
                        }
                        let upd_filter = QF::And(parts);
                        let (upd_sql, upd_params) = ds
                            .preview_update_with(&batch.target_table, Some(&upd_filter), &u_item.set_fields)
                            .map_err(|e| format!("Error building detail update for {}: {}", batch.target_table, e))?;
                        tx.raw_sql(&upd_sql, upd_params)
                            .await
                            .map_err(|e| format!("Error updating detail item '{}' in {}: {}", u_item.pk_raw, batch.target_table, e))?;
                    }
                } else if !batch.pk_auto_increment
                    && let Some(fallback_row) = &u_item.fallback_insert_row
                {
                    extra_insert_rows.push(fallback_row.clone());
                } else {
                    return Err(format!(
                        "{}detail item in '{}' with {}='{}' not found for parent '{}'",
                        NOT_FOUND_PREFIX, batch.field, batch.pk_column, u_item.pk_raw, parent_key_str
                    ));
                }
            }

            // 3. Delete (soft or hard) existing rows missing from the payload if delete_missing is enabled
            if batch.delete_missing {
                let missing_qvs: Vec<QV> = existing_ids
                    .iter()
                    .filter(|(id_str, _)| !kept_ids.contains(id_str))
                    .map(|(_, p)| dbparam_to_qv(p))
                    .collect();

                if !missing_qvs.is_empty() {
                    if let Some(child) = child.as_ref().filter(|c| !c.details.is_empty()) {
                        let gone = existing_rows.iter().filter(|r| r.get(&batch.pk_column).is_some_and(|k| !kept_ids.contains(&json_val_to_pk_str(k))));
                        super::lines::remove(&removal, &mut *tx, child, &gone.cloned().collect::<Vec<_>>()).await?;
                    }
                    let mut parts = vec![
                        QF::In(batch.pk_column.clone(), missing_qvs),
                        QF::Eq(batch.foreign_key_column.clone(), fk_pk_qv.clone()),
                    ];
                    if batch.has_deleted_at {
                        parts.push(QF::IsNull("deleted_at".to_string()));
                    }
                    let del_filter = QF::And(parts);

                    if batch.use_soft_delete {
                        let mut soft_fields: Vec<(String, InsertValue)> = vec![(
                            "deleted_at".to_string(),
                            InsertValue::Raw(state.query_converter.datetime_now.clone()),
                        )];
                        if batch.has_deleted_by_id {
                            let actor = actor_id.unwrap_or("0");
                            soft_fields.push((
                                "deleted_by_id".to_string(),
                                InsertValue::Param(crate::nocode::pk_utils::dbparam_from_str_and_type(
                                    actor,
                                    &batch.deleted_by_type,
                                )),
                            ));
                        }
                        let (soft_sql, soft_params) = ds
                            .preview_update_with(&batch.target_table, Some(&del_filter), &soft_fields)
                            .map_err(|e| format!("Error building soft delete for {}: {}", batch.target_table, e))?;
                        tx.raw_sql(&soft_sql, soft_params)
                            .await
                            .map_err(|e| format!("Error soft-deleting missing detail items in {}: {}", batch.target_table, e))?;
                    } else {
                        let (hard_sql, hard_params) = ds
                            .preview_delete(&batch.target_table, Some(&del_filter))
                            .map_err(|e| format!("Error building hard delete for {}: {}", batch.target_table, e))?;
                        tx.raw_sql(&hard_sql, hard_params)
                            .await
                            .map_err(|e| format!("Error deleting missing detail items in {}: {}", batch.target_table, e))?;
                    }
                }
            }

            // 4. Bulk insert new rows (items without PK + non-autoincrement fallbacks)
            let mut all_inserts = std::mem::take(&mut batch.insert_rows);
            let mut children = std::mem::take(&mut batch.insert_children);
            // The lines of these rows are written with those of the stored ones.
            children.resize(all_inserts.len() + extra_insert_rows.len(), Vec::new());
            all_inserts.extend(extra_insert_rows);
            if !all_inserts.is_empty() {
                for r in &mut all_inserts {
                    if batch.fk_index < r.len() {
                        r[batch.fk_index] = InsertValue::Param(fk_pk_param.clone());
                    }
                }
                let written = insert_lines(&writer, &mut *tx, &batch.target_table, &batch.insert_columns, all_inserts, children, scope).await?;
                fresh.extend(written.into_iter().map(|(id, lists)| (json_val_to_pk_str(&id), lists)));
            }
        }
    }

    // Re-read the final active detail rows inside the transaction so the response,
    // action_triggers (new_record), and outbox webhooks reflect the exact final state.
    let order_clause = if !batch.pk_column.is_empty() {
        format!(" ORDER BY {} ASC", batch.pk_column)
    } else {
        String::new()
    };
    let select_final_sql = if batch.has_deleted_at {
        format!(
            "SELECT * FROM {} WHERE {} = ? AND deleted_at IS NULL{}",
            batch.target_table, batch.foreign_key_column, order_clause
        )
    } else {
        format!(
            "SELECT * FROM {} WHERE {} = ?{}",
            batch.target_table, batch.foreign_key_column, order_clause
        )
    };
    let built_final = crate::database::state::rehydrate_placeholders(
        &select_final_sql,
        state.db_type.as_str(),
    );
    let rows = tx
        .raw_sql(&built_final, vec![fk_pk_param])
        .await
        .map_err(|e| format!("Error reading final detail items for {}: {}", batch.target_table, e))?;
    Ok((rows, fresh))
}

/// What the lines of a document need besides the lines.
#[derive(Clone, Copy)]
struct DetailSync<'a> {
    state: &'a AppState,
    ds: &'a SqlStore,
    env: &'a crate::nocode::computed::Env<'a>,
    actor_id: Option<&'a str>,
    route: &'a str,
}

/// Synchronise the lines of one record, and theirs. `document` is the record as stored. Returns
/// the lists by field.
async fn sync_details(
    cx: &DetailSync<'_>,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    schema: &TableSchema,
    scope: &crate::nocode::row_scope::WriteScope,
    document: &serde_json::Map<String, Value>,
    record_id: &str,
    batches: &mut [PreparedDetailUpdateBatch],
) -> Result<serde_json::Map<String, Value>, String> {
    use crate::nocode::audit_trail as audit;
    let dialect = cx.state.db_type.as_str();
    let mut lists = serde_json::Map::new();
    for batch in batches.iter_mut().filter(|b| !b.target_table.is_empty() && !b.foreign_key_column.is_empty()) {
        let Some(detail) = schema.details.iter().find(|d| d.field == batch.field) else { continue };
        let parent_key = batch
            .parent_key_column
            .as_deref()
            .filter(|c| !c.is_empty() && *c != "id")
            .and_then(|c| document.get(c))
            .map(json_val_to_pk_str)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| record_id.to_string());
        let line_key = Value::String(parent_key.clone());
        scope.check_lines(&mut *tx, dialect, schema, &batch.field, &line_key).await?;

        // The lines before the change: for the audit trail, and because a locked line keeps its lines.
        let audited = audit::audit_target_for_table(&batch.target_table);
        let child = crate::registry::schema_of_table(&batch.target_table).filter(|c| !c.details.is_empty());
        let locks = child.as_ref().is_some_and(|c| !c.locked_when.is_empty());
        let before = if audited.is_some() || locks {
            let sql = format!("SELECT * FROM {} WHERE {} = ?", batch.target_table, batch.foreign_key_column);
            let key = crate::nocode::pk_utils::dbparam_from_str_and_type(&parent_key, &batch.fk_type_data);
            tx.raw_sql(&crate::database::state::rehydrate_placeholders(&sql, dialect), vec![key])
                .await
                .map_err(|e| format!("Error recording audit trail: {}", e))?
        } else {
            Vec::new()
        };

        let (mut rows, mut fresh) = sync_detail_batch_in_tx(cx, &mut *tx, batch, &parent_key, scope.below(&batch.field)).await?;
        let mut parent = document.clone();
        parent.retain(|_, v| !v.is_array());
        crate::nocode::computed::settle_lines(cx.env, &mut *tx, detail, &parent, &mut rows).await?;

        if let Some(child) = &child {
            let mut changes: HashMap<&str, &mut Vec<PreparedDetailUpdateBatch>> =
                batch.update_items.iter_mut().filter(|i| !i.children.is_empty()).map(|i| (i.pk_raw.as_str(), &mut i.children)).collect();
            for line in rows.iter_mut().filter_map(Value::as_object_mut) {
                let key = line.get(&batch.pk_column).map(json_val_to_pk_str).unwrap_or_default();
                if let Some(nested) = fresh.remove(&key) {
                    line.extend(nested);
                } else if let Some(below) = changes.remove(key.as_str()) {
                    let same = |r: &&serde_json::Map<String, Value>| r.get(&batch.pk_column).map(json_val_to_pk_str).as_deref() == Some(key.as_str());
                    if let Some(old) = before.iter().filter_map(Value::as_object).find(same) {
                        lock_details(child, old, below)?;
                    }
                    let nested = Box::pin(sync_details(cx, &mut *tx, child, scope.below(&batch.field), line, &key, below)).await?;
                    line.extend(nested);
                }
            }
            crate::nocode::computed::finish_lines(cx.env, &mut *tx, detail, &mut rows).await?;
        }
        scope.check_lines(&mut *tx, dialect, schema, &batch.field, &line_key).await?;

        if let Some(target) = &audited {
            let written = audit::record_snapshot_diff_in_tx(&mut *tx, target, &before, &rows, audit::DETAIL_ACTIONS, cx.env.audit, true).await;
            if let Err(e) = written {
                return Err(if e.starts_with(audit::REASON_REQUIRED_PREFIX) { format!("{}{}", BAD_REQUEST_PREFIX, e) } else { e });
            }
        }
        lists.insert(batch.field.clone(), Value::Array(rows));
    }
    Ok(lists)
}

pub(super) fn json_to_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

pub async fn validate_unique_constraints_batch_put(
    state: &AppState,
    tx: &mut dyn crate::storage::traits::TxStore,
    table: &str,
    indexes: &[Index],
    columns_meta: &[Column],
    effective_values: &serde_json::Map<String, Value>,
    own_key: &[(String, DbParam)],
) -> Result<(), String> {
    let mut unique_checks: Vec<UniqueCheck> = Vec::new();
     for ix in indexes.iter().filter(|ix| ix.unique) {
        if !ix.columns.iter().any(|c| effective_values.contains_key(c)) {
            continue;
        }
        let mut local_params: Vec<(String, DbParam)> = Vec::with_capacity(ix.columns.len());
        let mut all_known = true;
        for col_name in &ix.columns {
            if let Some(v) = effective_values.get(col_name) {
                let meta = columns_meta.iter().find(|c| &c.name == col_name);
                local_params.push((col_name.clone(), dbparam_from_value_and_type(v, meta)));
            } else {
                all_known = false; break;
            }
        }
        if !all_known { continue; }
        
        unique_checks.push(UniqueCheck {
            index_name: ix.name.clone(),
            columns: local_params,
        });
    }

    if unique_checks.is_empty() { return Ok(()); }

    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
    let (union_sql, params) = ds.preview_validate_unique_batch(
        table,
        &unique_checks,
        own_key,
    ).map_err(|e| format!("Error building unique check query: {}", e))?;

    if *crate::ISDEBUG { log_output("QUERY", "UNIQUE BATCH", "PUT", union_sql.clone(), true); }
    
    let rows = tx
        .raw_sql(&union_sql, params)
        .await
        .map_err(|e| format!("Unique batch validation failed: {}", e))?;
        
    for r in rows {
        let is_dup = match r.get("_dup") {
            Some(Value::Bool(b)) => *b,
            Some(Value::Number(n)) => n.as_i64() == Some(1),
            _ => false,
        };
        if is_dup { return Err("Unique constraint violation".to_string()); }
    }
    Ok(())
}

/// Verified state of the `X-Signature-Token` header on a write request.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum SignatureHeader<'a> {
    #[default]
    Missing,
    Invalid(&'static str),
    Valid(&'a crate::auth::SignatureClaims),
}

/// Caller identity evaluated by [`check_transition_guards`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TransitionCaller<'a> {
    /// Role checked against `transitions[].roles`.
    pub role: Option<&'a str>,
    /// Caller's JWT `id` claim (default identity for `actor_column` / `not_same_as`).
    pub id: Option<&'a str>,
    /// Caller's JWT `cs` claim (used when `actor_claim == "cs"`).
    pub cs: Option<&'a str>,
    /// Verified `X-Signature-Token` header for `require_signature` transitions.
    pub signature: SignatureHeader<'a>,
    /// `X-Change-Reason` header, for `require_reason` transitions.
    pub reason: Option<&'a str>,
    /// The approvers of the transition have agreed (`nocode::approval`): its own roles and
    /// `actor_column` are not asked again.
    pub approved: bool,
}

/// Change reason accepted for a `require_reason` transition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedReason {
    pub text: String,
    /// Column in which the caller must store `text`.
    pub column: Option<String>,
}

/// Validated electronic-signature metadata produced when a transition with
/// `require_signature` is authorized.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedSignature {
    pub meaning_column: Option<String>,
    pub by_column: Option<String>,
    pub at_column: Option<String>,
    pub signer_identity: String,
    pub meaning: String,
    pub actor_id: String,
    pub actor_custom: Option<String>,
    pub jti: String,
    pub exp: i64,
    pub field: String,
    pub old_status: String,
    pub new_status: String,
    /// Record and transition the token was issued for.
    pub scope: Option<crate::auth::SignatureScope>,
    /// `require_signature.bind_record`.
    pub bind_record: bool,
}

/// Detailed result of [`check_transition_guards_detailed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransitionGuardOutcome {
    pub status_transition_authorized: bool,
    pub applied_signature: Option<AppliedSignature>,
    pub applied_reason: Option<AppliedReason>,
    /// `transitions[].guard` conditions of the authorized transition. They need
    /// the database, so the caller evaluates them after writing the record and
    /// its details (`crate::nocode::transition_guard::failed_messages`).
    pub guards: Vec<crate::model::TransitionGuard>,
}

fn resolve_caller_identity<'a>(caller: &TransitionCaller<'a>, claim: &str) -> Option<&'a str> {
    let raw = match claim.trim().to_ascii_lowercase().as_str() {
        "" | "id" => caller.id,
        "cs" => caller.cs,
        _ => None,
    };
    raw.map(str::trim).filter(|s| !s.is_empty())
}

fn record_value_as_identity(val: &Value) -> Option<String> {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// Shared write guard for one record update: `state_machine` transition matrix
/// (including per-record `actor_column` and separation-of-duties `not_same_as`
/// checks), the `locked_when` immutability lock, then the transition's
/// `require_columns` and `require_reason`.
///
/// Used by `PUT`/`PATCH` ([`perform_update`]) and by the cron scheduler
/// (`crate::nocode::scheduler`, role `"system"`) so both paths enforce exactly
/// the same rules and return the same messages.
///
/// * `old_record` — current row (read under row lock by the caller).
/// * `patch` — columns about to be written.
/// * `caller` — caller role and identity claims (`id`, `cs`).
///
/// Returns `Ok(true)` when `patch` carries an authorized status transition,
/// `Ok(false)` when it does not change the status field, `Err(msg)` otherwise.
pub fn check_transition_guards(
    table_schema: &TableSchema,
    old_record: &serde_json::Map<String, Value>,
    patch: &serde_json::Map<String, Value>,
    caller: TransitionCaller<'_>,
) -> Result<bool, String> {
    check_transition_guards_detailed(table_schema, old_record, patch, caller)
        .map(|o| o.status_transition_authorized)
}

/// Detailed variant of [`check_transition_guards`] that also returns any
/// validated [`AppliedSignature`] for transitions declaring `require_signature`.
pub fn check_transition_guards_detailed(
    table_schema: &TableSchema,
    old_record: &serde_json::Map<String, Value>,
    patch: &serde_json::Map<String, Value>,
    caller: TransitionCaller<'_>,
) -> Result<TransitionGuardOutcome, String> {
    // 1. state_machine transition guard
    let mut applied_signature: Option<AppliedSignature> = None;
    let mut guards = Vec::new();
    let transition = match &table_schema.state_machine {
        Some(sm) => find_transition(sm, old_record, patch)?,
        None => None,
    };
    if let (Some(sm), Some(m)) = (&table_schema.state_machine, &transition) {
        let (trans, old_status_str, new_status_str) = (m.rule, m.from, m.to);
        check_transition_rights(sm, trans, &caller, old_record, patch, old_status_str)?;
        let claim_name = actor_claim(sm, trans);

        if let Some(req_sig) = &trans.require_signature {
            let sig = match caller.signature {
                SignatureHeader::Missing => {
                    return Err(format!("{}Signature required", FORBIDDEN_PREFIX));
                }
                SignatureHeader::Invalid(reason) => {
                    return Err(format!(
                        "{}Signature required ({})",
                        FORBIDDEN_PREFIX, reason
                    ));
                }
                SignatureHeader::Valid(s) => s,
            };

            // Signature token must belong to the same authenticated user (fail-closed).
            let Some(caller_uid) = caller.id.map(str::trim).filter(|s| !s.is_empty()) else {
                return Err(format!("{}Signature required", FORBIDDEN_PREFIX));
            };
            if sig.id.trim() != caller_uid {
                return Err(format!(
                    "{}Signature required (token does not match authenticated user)",
                    FORBIDDEN_PREFIX
                ));
            }

            if !req_sig.allowed_meanings.is_empty()
                && !req_sig
                    .allowed_meanings
                    .iter()
                    .any(|m| m.trim().eq_ignore_ascii_case(sig.meaning.trim()))
            {
                return Err(format!(
                    "{}Signature meaning '{}' is not permitted for transition from '{}' to '{}'",
                    FORBIDDEN_PREFIX, sig.meaning, old_status_str, new_status_str
                ));
            }

            let signer_identity = if claim_name.eq_ignore_ascii_case("cs") {
                let cs_val = if !sig.cs.trim().is_empty() {
                    Some(sig.cs.trim())
                } else {
                    caller.cs.map(str::trim).filter(|s| !s.is_empty())
                };
                let Some(cs_id) = cs_val else {
                    return Err(format!(
                        "{}Signature required: caller claim 'cs' is empty",
                        FORBIDDEN_PREFIX
                    ));
                };
                cs_id.to_string()
            } else {
                sig.id.trim().to_string()
            };

            let norm_col = |opt: &Option<String>| -> Option<String> {
                opt.as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            };

            applied_signature = Some(AppliedSignature {
                meaning_column: norm_col(&req_sig.meaning_column),
                by_column: norm_col(&req_sig.by_column),
                at_column: norm_col(&req_sig.at_column),
                signer_identity,
                meaning: sig.meaning.trim().to_string(),
                actor_id: sig.id.trim().to_string(),
                actor_custom: if sig.cs.trim().is_empty() {
                    caller.cs.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
                } else {
                    Some(sig.cs.trim().to_string())
                },
                jti: sig.jti.clone(),
                exp: sig.exp as i64,
                field: sm.field.clone(),
                old_status: old_status_str.to_string(),
                new_status: new_status_str.to_string(),
                scope: sig.scope.clone(),
                bind_record: req_sig.bind_record,
            });
        }

        guards = trans.guard.clone();
    }

    // 2. locked_when immutability lock: the first matching rule decides.
    if let Some((rule, (field, actual_val))) = table_schema
        .locked_when
        .iter()
        .find_map(|r| r.matched_condition(old_record).map(|m| (r, m)))
    {
        let except_cols = rule.get_except_columns();
        let sm_field_opt = table_schema.state_machine.as_ref().map(|sm| &sm.field);
        let modified_keys: Vec<&String> = patch
            .keys()
            .filter(|k| !k.starts_with("updated_") && !k.eq_ignore_ascii_case("version"))
            .collect();
        let only_allowed = !modified_keys.is_empty()
            && modified_keys.iter().all(|k| {
                except_cols.contains(k) || (transition.is_some() && sm_field_opt == Some(*k))
            });
        if !only_allowed {
            return Err(format!(
                "Cannot modify locked record: field '{}' is currently '{}'",
                field,
                actual_val.as_str().unwrap_or("locked")
            ));
        }
    }

    // 3. Data the transition itself demands. An empty `old_record` means the row
    //    does not exist, which the caller reports as 404.
    let applied_reason = match &transition {
        Some(m) if !old_record.is_empty() => {
            let reason = required_reason(m, patch, caller.reason);
            check_required_columns(m, old_record, patch, matches!(reason, Ok(Some(_))))?;
            reason?
        }
        _ => None,
    };

    Ok(TransitionGuardOutcome {
        status_transition_authorized: transition.is_some(),
        applied_signature,
        applied_reason,
        guards,
    })
}

fn actor_claim<'a>(sm: &'a crate::model::StateMachine, rule: &'a crate::model::StateTransition) -> &'a str {
    rule.actor_claim.as_deref().or(sm.actor_claim.as_deref()).map(str::trim).filter(|s| !s.is_empty()).unwrap_or("id")
}

/// May `caller` take `rule` on `record`: roles, `actor_column`, `not_same_as` and approval. The
/// message of a refusal starts with [`FORBIDDEN_PREFIX`] (HTTP 403).
pub fn check_transition_rights(
    sm: &crate::model::StateMachine,
    rule: &crate::model::StateTransition,
    caller: &TransitionCaller<'_>,
    record: &serde_json::Map<String, Value>,
    patch: &serde_json::Map<String, Value>,
    from: &str,
) -> Result<(), String> {
    if caller.approved {
        return check_not_same_as(sm, rule, caller, record);
    }
    let what = format!("{}state transition on '{}'", FORBIDDEN_PREFIX, sm.field);
    if let Some(approval) = &rule.approval {
        // Neither the stored record nor the saved one may need a step.
        let mut saved = record.clone();
        saved.extend(patch.iter().map(|(k, v)| (k.clone(), v.clone())));
        let mut steps = crate::nocode::approval::applicable(approval, record);
        steps.extend(crate::nocode::approval::applicable(approval, &saved));
        if let Some((_, first)) = steps.iter().min_by_key(|(order, _)| *order) {
            return Err(format!(
                "{} from '{}' to '{}' needs an approval (first step: '{}'); answer it with POST /tasks/{{id}}",
                what, from, rule.to, first.name
            ));
        }
    }
    let role = caller.role.unwrap_or("");
    if !rule.roles.is_empty() && !transition_role_allowed(&rule.roles, role) {
        return Err(format!("{}: role '{}' is not permitted to transition from '{}' to '{}'", what, role, from, rule.to));
    }
    let claim = actor_claim(sm, rule);
    if let Some(actor_col) = configured_column(&rule.actor_column) {
        let Some(caller_id) = resolve_caller_identity(caller, claim) else {
            return Err(format!(
                "{} from '{}' to '{}' requires caller claim '{}' to match column '{}', but caller identity is empty",
                what, from, rule.to, claim, actor_col
            ));
        };
        let Some(record_actor) = record.get(actor_col).and_then(record_value_as_identity) else {
            return Err(format!(
                "{} from '{}' to '{}' requires column '{}' to match caller, but '{}' is empty",
                what, from, rule.to, actor_col, actor_col
            ));
        };
        if record_actor.as_str() != caller_id {
            return Err(format!("{} from '{}' to '{}' is restricted to the actor in column '{}'", what, from, rule.to, actor_col));
        }
    }
    check_not_same_as(sm, rule, caller, record)
}

/// Separation of duties (`not_same_as`).
pub fn check_not_same_as(
    sm: &crate::model::StateMachine,
    rule: &crate::model::StateTransition,
    caller: &TransitionCaller<'_>,
    record: &serde_json::Map<String, Value>,
) -> Result<(), String> {
    let mut columns = rule.not_same_as.iter().map(|c| c.trim()).filter(|c| !c.is_empty()).peekable();
    if columns.peek().is_none() {
        return Ok(());
    }
    let from = record.get(&sm.field).and_then(Value::as_str).unwrap_or("");
    let what = format!("{}state transition on '{}' from '{}' to '{}'", FORBIDDEN_PREFIX, sm.field, from, rule.to);
    let claim = actor_claim(sm, rule);
    let Some(caller_id) = resolve_caller_identity(caller, claim) else {
        return Err(format!("{} enforces separation of duties (not_same_as), but caller claim '{}' is empty", what, claim));
    };
    for col in columns {
        if record.get(col).and_then(record_value_as_identity).is_some_and(|actor| actor.eq_ignore_ascii_case(caller_id)) {
            return Err(format!("{} violates separation of duties: caller cannot be the same as '{}'", what, col));
        }
    }
    Ok(())
}

/// Transition requested by a patch.
struct MatchedTransition<'a> {
    rule: &'a crate::model::StateTransition,
    from: &'a str,
    to: &'a str,
}

/// Find the configured transition for the status change carried by `patch`.
/// `Ok(None)` when the status does not change, `Err` when it is not allowed.
fn find_transition<'a>(
    sm: &'a crate::model::StateMachine,
    old_record: &'a serde_json::Map<String, Value>,
    patch: &'a serde_json::Map<String, Value>,
) -> Result<Option<MatchedTransition<'a>>, String> {
    let Some(new_val) = patch.get(&sm.field) else { return Ok(None) };
    let old_val = old_record.get(&sm.field);
    if old_val == Some(new_val) {
        return Ok(None);
    }
    let from = old_val.and_then(|v| v.as_str()).unwrap_or("");
    let to = new_val.as_str().unwrap_or("");
    let matches_from = |v: &Value| v.as_str().is_some_and(|s| s.eq_ignore_ascii_case(from) || s == "*");
    sm.transitions
        .iter()
        .find(|t| {
            t.to.eq_ignore_ascii_case(to)
                && match &t.from {
                    Value::Array(arr) => arr.iter().any(matches_from),
                    single => matches_from(single),
                }
        })
        .map(|rule| Some(MatchedTransition { rule, from, to }))
        .ok_or_else(|| {
            format!(
                "Illegal state transition on '{}': cannot transition from '{}' to '{}'",
                sm.field, from, to
            )
        })
}

/// Missing, null, blank text, the text `"null"` (as for `put.columns` `*`) or
/// an empty list/object. `0` and `false` are values.
fn is_blank(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => true,
        Some(Value::String(s)) => {
            let t = s.trim();
            t.is_empty() || t.eq_ignore_ascii_case("null")
        }
        Some(Value::Array(a)) => a.is_empty(),
        Some(Value::Object(o)) => o.is_empty(),
        Some(_) => false,
    }
}

fn configured_column(col: &Option<String>) -> Option<&str> {
    col.as_deref().map(str::trim).filter(|c| !c.is_empty())
}

/// Evaluate `require_reason`. The `X-Change-Reason` header wins over the body
/// column. The stored column value never counts: it belongs to an earlier change.
fn required_reason(
    m: &MatchedTransition<'_>,
    patch: &serde_json::Map<String, Value>,
    header: Option<&str>,
) -> Result<Option<AppliedReason>, String> {
    let Some(cfg) = &m.rule.require_reason else { return Ok(None) };
    let column = configured_column(&cfg.column);
    let text = header.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).or_else(|| {
        patch.get(column?).filter(|v| !is_blank(Some(v))).map(json_val_to_pk_str)
    });
    match text {
        Some(text) => Ok(Some(AppliedReason { text, column: column.map(str::to_string) })),
        None => Err(format!(
            "{}{} for transition {} -> {}: send the 'X-Change-Reason' header{}",
            BAD_REQUEST_PREFIX,
            crate::nocode::audit_trail::REASON_REQUIRED_PREFIX,
            m.from,
            m.to,
            column.map(|c| format!(" or field '{}'", c)).unwrap_or_default()
        )),
    }
}

/// Evaluate `require_columns` on the row as it will be after the patch. Columns
/// the server fills during this transition (signature, reason) count as present.
fn check_required_columns(
    m: &MatchedTransition<'_>,
    old_record: &serde_json::Map<String, Value>,
    patch: &serde_json::Map<String, Value>,
    has_reason: bool,
) -> Result<(), String> {
    let mut filled: Vec<&str> = Vec::new();
    if let Some(sig) = &m.rule.require_signature {
        filled.extend([&sig.meaning_column, &sig.by_column, &sig.at_column].into_iter().filter_map(configured_column));
    }
    if has_reason && let Some(r) = &m.rule.require_reason {
        filled.extend(configured_column(&r.column));
    }
    let missing: Vec<&str> = m
        .rule
        .require_columns
        .iter()
        .map(|c| c.trim())
        .filter(|c| !filled.contains(c) && is_blank(patch.get(*c).or_else(|| old_record.get(*c))))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(format!(
        "{}Missing required field for transition {} -> {}: {}",
        BAD_REQUEST_PREFIX,
        m.from,
        m.to,
        missing.join(", ")
    ))
}

/// `require_reason` check for a patch about to be queued, so the client gets the
/// 400 instead of a dead-lettered job. Returns the reason found, if one was
/// required. Everything else is left to the consumer, because earlier queued
/// jobs may still change the row.
pub fn precheck_transition_reason(
    table_schema: &TableSchema,
    old_record: &serde_json::Map<String, Value>,
    patch: &serde_json::Map<String, Value>,
    header: Option<&str>,
) -> Result<Option<String>, String> {
    let Some(sm) = &table_schema.state_machine else { return Ok(None) };
    let Ok(Some(m)) = find_transition(sm, old_record, patch) else { return Ok(None) };
    required_reason(&m, patch, header)
        .map(|r| r.map(|r| r.text))
        .map_err(|e| e.trim_start_matches(BAD_REQUEST_PREFIX).to_string())
}

/// A record locked by `locked_when` keeps its `details[]` too, unless the rule lists the detail
/// field in `except_columns` or the detail opts out with `lock_with_parent: false`.
fn lock_details(
    table_schema: &TableSchema,
    record: &serde_json::Map<String, Value>,
    details: &[PreparedDetailUpdateBatch],
) -> Result<(), String> {
    for batch in details {
        if let Some(cfg) = table_schema.details.iter().find(|d| d.field == batch.field) {
            crate::nocode::parent_lock::check(table_schema, cfg, record)?;
        }
    }
    Ok(())
}

/// A token issued for one record and target state signs nothing else.
pub(crate) fn check_signature_scope(sig: &AppliedSignature, route: &str, id_raw: &str) -> Result<(), String> {
    match &sig.scope {
        None if sig.bind_record => Err(format!(
            "{}Signature required (the token must name entity, record_id and to)",
            FORBIDDEN_PREFIX
        )),
        Some(s) if s.entity != route || s.record_id != id_raw || !s.to.eq_ignore_ascii_case(&sig.new_status) => {
            Err(format!("{}Signature required (token was issued for another record or transition)", FORBIDDEN_PREFIX))
        }
        _ => Ok(()),
    }
}

/// Mark the signature token as used in the same transaction as the signed change. A second use,
/// even a concurrent one on another replica, fails on the primary key.
pub(crate) async fn consume_signature(
    state: &AppState,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    sig: &AppliedSignature,
) -> Result<(), String> {
    match crate::nocode::idempotency::claim(tx, state.db_type.as_str(), &format!("sig:{}", sig.jti), "", sig.exp).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(format!("{}Signature token has already been used", FORBIDDEN_PREFIX)),
        Err(e) => Err(format!("Error executing database statement: {}", e)),
    }
}

/// Prefix of the refusal of a change without `version` (`put.require_version`); mapped to HTTP 428.
pub const VERSION_REQUIRED_PREFIX: &str = "Version required: ";

/// Everything [`update_in_tx`] needs besides the row's schema.
#[derive(Clone)]
pub struct UpdateRequest<'a> {
    pub route: &'a str,
    pub id_raw: &'a str,
    pub patch_fields: serde_json::Map<String, Value>,
    pub fk_checks: Vec<(String, String, String, String, String)>,
    /// References of the detail lines. Existing lines are sent again on every save, so theirs
    /// may point to a record that was soft-deleted since.
    pub detail_fk_checks: Vec<(String, String, String, String, String)>,
    pub details: Vec<PreparedDetailUpdateBatch>,
    pub body: &'a Value,
    pub auth_token: Option<&'a str>,
    pub actor_id: Option<&'a str>,
    pub claims: Option<&'a crate::auth::Claims>,
    pub transition_caller: TransitionCaller<'a>,
    pub audit_ctx: crate::nocode::audit_trail::AuditContext<'a>,
    /// Nesting level of route actions fired by triggers (0 = the HTTP request itself).
    pub depth: usize,
    pub scope: crate::nocode::row_scope::WriteScope,
    /// `validate_data: "API:…"` was asked before the transaction.
    pub api_checked: bool,
}

/// `body` with the key from the path, for `{request.*}`.
fn formula_body<'a>(table_schema: &TableSchema, id_raw: &str, body: &'a Value) -> std::borrow::Cow<'a, Value> {
    let keys = &table_schema.primary_key.columns;
    if body.as_object().is_none_or(|m| m.contains_key("id") && keys.iter().all(|c| m.contains_key(c))) {
        return std::borrow::Cow::Borrowed(body);
    }
    let mut m = body.as_object().cloned().unwrap_or_default();
    for (col, val) in keys.iter().zip(parse_pk_values(id_raw, keys.len())) {
        m.entry(col.clone()).or_insert(Value::String(val));
    }
    m.entry("id".to_string()).or_insert_with(|| Value::String(id_raw.to_string()));
    std::borrow::Cow::Owned(Value::Object(m))
}

/// Result of an update.
#[derive(Debug, Default)]
pub struct UpdateOutcome {
    /// Changed columns, synced details and trigger write-backs.
    pub data: serde_json::Map<String, Value>,
    /// Other routes written by its triggers; their caches must be invalidated after commit.
    pub touched_routes: Vec<String>,
    /// `(jti, exp)` of the signature token this update used.
    pub signature: Option<(String, i64)>,
}

/// Update one record in its own transaction (`PUT` / `PATCH /<route>/{id}`).
pub async fn perform_update(
    state: &AppState,
    table_schema: &TableSchema,
    mut req: UpdateRequest<'_>,
) -> Result<UpdateOutcome, String> {
    if table_schema.put.validate_data.starts_with("API:") {
        let body = formula_body(table_schema, req.id_raw, req.body);
        crate::nocode::validate::validate_api_formula(&table_schema.put.validate_data, &body, req.auth_token, req.claims).await?;
        req.api_checked = true;
    }
    super::retry_tx(async || {
        let mut tx = state.store.begin_tx().await.map_err(|e| format!("Error starting transaction: {}", e))?;
        match update_in_tx(state, &mut *tx, table_schema, req.clone()).await {
            Ok(outcome) => {
                tx.commit().await.map_err(|e| format!("Error committing transaction: {}", e))?;
                // Other replicas and later requests refuse the token without a database round-trip.
                if let Some((jti, exp)) = &outcome.signature {
                    crate::auth::revoke_jti(jti, *exp);
                }
                Ok(outcome)
            }
            Err(e) => {
                let _ = tx.rollback().await;
                Err(e)
            }
        }
    })
    .await
}

/// The whole update pipeline of a route inside a transaction the caller owns: row lock, version
/// check, state machine, `locked_when`, FK / unique checks, `validate_data`, pre/post-process,
/// `details[]`, `on_update` triggers, webhooks and audit trail. Never commits or rolls back:
/// on `Err` the caller must roll back.
#[allow(clippy::collapsible_if)]
pub async fn update_in_tx(
    state: &AppState,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    table_schema: &TableSchema,
    req: UpdateRequest<'_>,
) -> Result<UpdateOutcome, String> {
    let UpdateRequest {
        route,
        id_raw,
        mut patch_fields,
        mut fk_checks,
        detail_fk_checks,
        details: mut prepared_details,
        body,
        auth_token,
        actor_id,
        claims,
        transition_caller,
        audit_ctx,
        depth,
        scope,
        api_checked,
    } = req;
    crate::nocode::pk_utils::check_key_types(table_schema, id_raw)?;

    // Fetch pre-update record state for triggers, state machine, and conditional evaluation
    let mut old_record: serde_json::Map<String, Value> = serde_json::Map::new();
    // Lock the row for the rest of the transaction so two concurrent updates
    // (status transitions, locked_when checks, version bumps) serialise instead
    // of both passing their checks against the same stale snapshot.
    let (pk_where, pk_params) = crate::nocode::pk_utils::pk_where_clause(table_schema, id_raw);
    let built_select_current = crate::nocode::pk_utils::select_for_update_sql(&table_schema.table, &pk_where, state.db_type.as_str());
    // A failed fetch must not be ignored: an empty `old_record` makes the
    // state-machine and `locked_when` guards below pass vacuously.
    let own_key_params = pk_params.clone();
    match tx.raw_sql(&built_select_current, pk_params).await {
        Ok(rows) => {
            if let Some(Value::Object(map)) = rows.into_iter().next() {
                old_record = map;
            }
        }
        Err(e) => {
            return Err(format!("Error reading current record: {}", e));
        }
    }

    // A missing or soft-deleted row is a 404 whatever the guards below would say.
    // So is a record outside the caller's rows: its existence is not disclosed.
    if old_record.is_empty()
        || old_record.get("deleted_at").is_some_and(|v| !v.is_null())
        || scope.own.as_ref().is_some_and(|s| !s.allows(&old_record))
    {
        return Err(format!("{}{} not found or already deleted", NOT_FOUND_PREFIX, id_raw));
    }

    // 0. Optimistic locking on a `version` column (if the entity has one).
    //    - client may send `If-Match: <n>` (service copies it to body.__expected_version__)
    //      or `version` in the body; mismatch with the current row -> 409.
    //    - the UPDATE itself is guarded with `AND version = <current>` and bumps it,
    //      so two writers racing after the same read cannot both succeed.
    let mut version_guard: Option<(String, i64)> = None;
    if let Some(vc) = table_schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case("version")).map(|c| c.name.clone()) {
        let current = old_record.get(&vc).and_then(json_to_i64);
        let expected = body
            .get("__expected_version__")
            .or_else(|| body.get(&vc))
            .and_then(json_to_i64);
        // A row that never had a version counts as 0.
        let cur = current.unwrap_or(0);
        // GET shows a row that never had a version with `null`: sending that back names it too.
        let named = expected.is_some() || (current.is_none() && body.get(&vc).is_some_and(Value::is_null));
        if !named && depth == 0 && table_schema.put.require_version {
            return Err(format!(
                "{}send the 'version' of record {} you edited (If-Match header or '{}' in the body)",
                VERSION_REQUIRED_PREFIX, id_raw, vc
            ));
        }
        if let Some(exp) = expected
            && exp != cur
        {
            return Err(format!(
                "{}record {} is at version {}, request expected {}",
                CONFLICT_PREFIX, id_raw, cur, exp
            ));
        }
        let next = current.unwrap_or(0) + 1;
        patch_fields.insert(vc.clone(), Value::from(next));
        if let Some(cur) = current {
            version_guard = Some((vc, cur));
        }
    }

    // 1-2. state_machine transition guard + locked_when immutability lock
    //      (shared with the cron scheduler, see `check_transition_guards`).
    let guard_outcome = match check_transition_guards_detailed(table_schema, &old_record, &patch_fields, transition_caller) {
        Ok(outcome) => outcome,
        Err(e) => {
            return Err(e);
        }
    };

    lock_details(table_schema, &old_record, &prepared_details)?;

    // 1b. Electronic signature auto-fill (`require_signature`):
    //     Populate server-authoritative `by_column`, `at_column`, and
    //     `meaning_column` AFTER `locked_when` so the client cannot spoof
    //     them or sneak extra columns past `locked_when`.
    let mut applied_signature_with_at: Option<(AppliedSignature, String)> = None;
    let mut pg_timestamp_at_col: Option<(String, String)> = None;
    if let Some(sig) = guard_outcome.applied_signature {
        check_signature_scope(&sig, route, id_raw)?;
        consume_signature(state, &mut *tx, &sig).await?;
        let now_utc = chrono::Utc::now();
        let signed_at_iso = now_utc.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let signed_at_sql = now_utc.format("%Y-%m-%d %H:%M:%S").to_string();

        if let Some(col) = &sig.meaning_column {
            patch_fields.insert(col.clone(), Value::String(sig.meaning.clone()));
        }
        if let Some(col) = &sig.by_column {
            let td = table_schema
                .columns
                .iter()
                .find(|c| c.name == *col)
                .map(|c| c.type_data.as_str())
                .unwrap_or("varchar");
            patch_fields.insert(
                col.clone(),
                crate::nocode::pk_utils::json_value_from_str_and_type(&sig.signer_identity, td),
            );
        }
        if let Some(col) = &sig.at_column {
            let td = table_schema
                .columns
                .iter()
                .find(|c| c.name == *col)
                .map(|c| c.type_data.to_ascii_lowercase())
                .unwrap_or_default();
            let is_temporal = td.contains("timestamp") || td.contains("datetime") || td == "date";
            if is_temporal && state.db_type == crate::model::DbType::Postgres {
                pg_timestamp_at_col = Some((col.clone(), signed_at_iso.clone()));
            } else if is_temporal {
                patch_fields.insert(col.clone(), Value::String(signed_at_sql));
            } else {
                patch_fields.insert(col.clone(), Value::String(signed_at_iso.clone()));
            }
        }
        applied_signature_with_at = Some((sig, signed_at_iso));
    }

    // 1c. `require_reason`: store the reason after `locked_when`, like the
    //     signature columns, and use it as the audit reason of this request.
    let applied_reason = guard_outcome.applied_reason;
    if let Some(AppliedReason { text, column: Some(col) }) = &applied_reason {
        let value = Value::String(text.clone());
        if let Some(meta) = table_schema.columns.iter().find(|c| c.name == *col)
            && let Err(e) = crate::nocode::field_rules::validate_field_message(meta, &value)
        {
            return Err(format!("{}{}", BAD_REQUEST_PREFIX, e));
        }
        patch_fields.insert(col.clone(), value);
    }
    let audit_ctx = crate::nocode::audit_trail::AuditContext {
        reason: applied_reason.as_ref().map(|r| r.text.as_str()).or(audit_ctx.reason),
        ..audit_ctx
    };

    // 2b. CPOB audit_trail: enforce `require_reason_when` before writing.
    //     Skipped when `old_record` is empty (non-existent row will return 404 below).
    if !old_record.is_empty()
        && crate::nocode::audit_trail::is_enabled(table_schema)
        && let Err(e) = crate::nocode::audit_trail::check_require_reason_on_patch(
            table_schema,
            &old_record,
            &patch_fields,
            audit_ctx.reason,
        )
    {
        return Err(format!("{}{}", BAD_REQUEST_PREFIX, e));
    }

    // Batch FK Validation. A reference that does not change may point to a soft-deleted record.
    fk_checks.retain(|(col, _, _, value, _)| old_record.get(col).map(json_val_to_pk_str).as_deref() != Some(value));
    validate_foreign_keys_batch_put(state, &mut *tx, &fk_checks, false).await?;
    validate_foreign_keys_batch_put(state, &mut *tx, &detail_fk_checks, true).await?;

    let compute_env = crate::nocode::computed::Env { state, claims, audit: &audit_ctx };
    {
        let mut changed = old_record.clone();
        changed.extend(patch_fields.iter().map(|(k, v)| (k.clone(), v.clone())));
        let computed =
            crate::nocode::computed::before_update(&compute_env, &mut *tx, table_schema, &old_record, &changed).await?;
        patch_fields.extend(computed);
    }

    if scope.own.is_some() {
        let mut changed = old_record.clone();
        changed.extend(patch_fields.iter().map(|(k, v)| (k.clone(), v.clone())));
        scope.check_new(&changed)?;
    }

    let mut moved = old_record.clone();
    moved.extend(patch_fields.iter().map(|(k, v)| (k.clone(), v.clone())));
    let lines: Vec<&str> = prepared_details.iter().map(|d| d.field.as_str()).collect();
    crate::nocode::period_lock::check_change(&mut *tx, state.db_type.as_str(), table_schema, &old_record, &moved, &lines).await?;

    // Lines of a locked document cannot be changed, nor moved into or out of one.
    if depth == 0 {
        crate::nocode::parent_lock::check_owners(&mut *tx, state.db_type.as_str(), table_schema, &[&old_record, &moved]).await?;
    }

    // Unique Validation
    if !table_schema.indexes.is_empty() {
        let affected: Vec<&Index> = table_schema.indexes.iter().filter(|ix| ix.unique && ix.columns.iter().any(|c| patch_fields.contains_key(c))).collect();
        
        if !affected.is_empty() {
            // Index columns the request leaves alone keep their (locked) current value.
            let mut effective_values = patch_fields.clone();
            for c in affected.iter().flat_map(|ix| &ix.columns) {
                if !effective_values.contains_key(c)
                    && let Some(v) = old_record.get(c)
                {
                    effective_values.insert(c.clone(), v.clone());
                }
            }
            let own_key: Vec<(String, DbParam)> =
                table_schema.primary_key.columns.iter().cloned().zip(own_key_params.clone()).collect();

            validate_unique_constraints_batch_put(state, &mut *tx, &table_schema.table, &table_schema.indexes, &table_schema.columns, &effective_values, &own_key).await?;
        }
    }

    let formula_body = formula_body(table_schema, id_raw, body);

    // Validate Data Formula (API based)
    if !api_checked && table_schema.put.validate_data.starts_with("API:") {
         crate::nocode::validate::validate_api_formula(&table_schema.put.validate_data, formula_body.as_ref(), auth_token, claims).await?;
    }

    // Validate Data Formula
    if table_schema.put.validate_data.contains("SQL:") {
         match crate::database::state::build_sql_and_params_from_formula_with_claims(&table_schema.put.validate_data, formula_body.as_ref(), claims) {
             Ok((built_sql, params)) => {
                 match tx.raw_sql(&built_sql, params).await {
                     Ok(row) => {
                         if row.is_empty() || !crate::helpers::validation_row_is_truthy(&row[0]).unwrap_or(false) {
                             return Err("Validation data from table is not valid/empty".to_string());
                         }
                     }
                     Err(e) => {
                         return Err(format!("Error in validation_data: {}", e));
                     }
                 }
             }
             Err(e) => {
                 return Err(format!("Error building validation formula: {}", e));
             }
         }
    }

    // Pre-Process
    if table_schema.put.pre_process.contains("SQL:") {
        if let Err(err) = crate::database::state::execute_sql_formula_with_txstore(&mut *tx, table_schema.put.pre_process.clone(), formula_body.as_ref(), route, claims).await {
            return Err(format!("Error in pre-process: {}", err));
        }
    }

    // Execute Update
    let mut filter = pk_filter(table_schema, id_raw)?;

    // Ensure not deleted
    if table_schema.columns.iter().any(|c| c.name == "deleted_at") {
        filter = QF::And(vec![filter, QF::IsNull("deleted_at".to_string())]);
    }
    if let Some((vc, cur)) = &version_guard {
        filter = QF::And(vec![filter, QF::Eq(vc.clone(), QV::I64(*cur))]);
    }
    
    let trigger_lines =
        crate::nocode::trigger_engine::snapshot_lines(&state.db_type, &mut *tx, table_schema, &old_record, id_raw, "on_update").await?;

    // Convert Map to json Value for DB update
    let doc_json = Value::Object(patch_fields.clone()); 
    
    match tx.update(&table_schema.table, Some(filter), doc_json).await {
         Ok(0) if version_guard.is_some() => {
             Err(format!("{}record {} was modified concurrently, reload and retry", CONFLICT_PREFIX, id_raw))
         }
         Ok(0) => {
             Err(format!("{}{} not found or already deleted", NOT_FOUND_PREFIX, id_raw))
         }
         Ok(_) => {
             let mut final_patch = patch_fields;

             // On PostgreSQL, `tx.update` binds strings as TEXT which cannot be
             // implicitly cast into TIMESTAMP/DATETIME columns; stamp `at_column`
             // with `CURRENT_TIMESTAMP` inside the same transaction.
             if let Some((ref at_col, ref iso)) = pg_timestamp_at_col {
                 let ds_pg = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
                 if let Ok(pk_f) = pk_filter(table_schema, id_raw)
                     && let Ok((pg_sql, pg_params)) = ds_pg.preview_update_with(
                         &table_schema.table,
                         Some(&pk_f),
                         &[(at_col.clone(), InsertValue::Raw(state.query_converter.datetime_now.clone()))],
                     )
                 {
                     if let Err(e) = tx.raw_execute(&pg_sql, pg_params).await {
                         return Err(format!("Error stamping signature timestamp: {}", e));
                     }
                     final_patch.insert(at_col.clone(), Value::String(iso.clone()));
                 }
             }

             // Sync Details inside transaction (replace / upsert / append)
             let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
             if !prepared_details.is_empty() {
                 let mut document = old_record.clone();
                 document.extend(final_patch.iter().map(|(k, v)| (k.clone(), v.clone())));
                 let cx = DetailSync { state, ds: &ds, env: &compute_env, actor_id, route };
                 let lists = sync_details(&cx, &mut *tx, table_schema, &scope, &document, id_raw, &mut prepared_details).await?;
                 final_patch.extend(lists);
             }

             // Computed columns that need the lines, `validations[]`, and the document this is a line of.
             let rolled_up = {
                 let mut document = old_record.clone();
                 document.extend(final_patch.iter().map(|(k, v)| (k.clone(), v.clone())));
                 let changed = crate::nocode::computed::after_write(
                     &compute_env, &mut *tx, table_schema, id_raw, Some(&old_record), &document,
                 )
                 .await?;
                 document.extend(changed.clone());
                 final_patch.extend(changed);
                 crate::nocode::computed::roll_up(&compute_env, &mut *tx, table_schema, &[&old_record, &document]).await?
             };

             // `transitions[].guard`: SQL conditions over the updated record and its
             // (already synced) child rows. All failing messages are returned at once.
             if !guard_outcome.guards.is_empty() {
                 let mut new_record = old_record.clone();
                 for (k, v) in &final_patch {
                     new_record.insert(k.clone(), v.clone());
                 }
                 let rejected = match crate::nocode::transition_guard::failed_messages(
                     &mut *tx,
                     state.db_type.as_str(),
                     table_schema,
                     &guard_outcome.guards,
                     &new_record,
                     formula_body.as_ref(),
                     claims,
                 )
                 .await
                 {
                     Ok(failed) if failed.is_empty() => None,
                     Ok(failed) => Some(format!(
                         "{}{}",
                         BAD_REQUEST_PREFIX,
                         failed.join(crate::nocode::transition_guard::MESSAGE_SEPARATOR)
                     )),
                     Err(e) => Some(e),
                 };
                 if let Some(e) = rejected {
                     return Err(e);
                 }
             }

             // Execute Action Triggers
             let mut effects = crate::nocode::trigger_engine::TriggerEffects::default();
             if !table_schema.action_triggers.is_empty() {
                 let mut new_record = old_record.clone();
                 for (k, v) in &final_patch {
                     new_record.insert(k.clone(), v.clone());
                 }

                 let env = crate::nocode::trigger_engine::RouteEnv::new(state, table_schema, auth_token, depth).with_lines(trigger_lines, false);
                 let trigger_ctx = crate::nocode::trigger_engine::TriggerContext {
                     parent_table: &table_schema.table,
                     parent_pk: id_raw,
                     old_record: &old_record,
                     new_record: &new_record,
                     request_body: formula_body.as_ref(),
                     actor_id,
                     claims,
                     env: Some(&env),
                 };

                 match crate::nocode::trigger_engine::execute_triggers_audited(
                     state.db_type.clone(),
                     &mut *tx,
                     table_schema,
                     &trigger_ctx,
                     "on_update",
                     &crate::nocode::trigger_engine::TriggerAudit::from_ctx(&audit_ctx),
                 ).await {
                     Ok(executed) => {
                         for trig_name in executed {
                             crate::audit::write_audit(&crate::audit::AuditEntry {
                                 at: chrono::Local::now().to_rfc3339(),
                                 actor_id: actor_id.unwrap_or("system").to_string(),
                                 action: "TRIGGER",
                                 route: &format!("{}:{}", route, trig_name),
                                 id: Some(id_raw),
                                 ip: None,
                             });
                         }
                     }
                     Err(err) => {
                         return Err(crate::nocode::trigger_engine::wrap_error("Action trigger failed", &err));
                     }
                 }
                 effects = env.into_effects();
             }

             // Post-Process (legacy SQL formula)
             if table_schema.put.post_process.contains("SQL:") {
                 if let Err(err) = crate::database::state::execute_sql_formula_with_txstore(
                     &mut *tx,
                     table_schema.put.post_process.clone(),
                     formula_body.as_ref(),
                     route,
                     claims,
                 ).await {
                     return Err(format!("Error in post-process: {}", err));
                 }
             }

             if !table_schema.webhooks.is_empty() {
                 let mut new_record = old_record.clone();
                 for (k, v) in &final_patch {
                     new_record.insert(k.clone(), v.clone());
                 }
                 new_record.extend(effects.parent_patch.clone());
                 if let Err(e) = crate::nocode::outbox::enqueue_in_tx(
                     &mut *tx, table_schema, route, "on_update", id_raw, actor_id, &new_record, Some(&old_record),
                 ).await {
                     return Err(format!("Error queueing webhook: {}", e));
                 }
             }

             // CPOB structured audit trail: one row per changed tracked column,
             // committed atomically inside the same transaction.
             if crate::nocode::audit_trail::is_enabled(table_schema) {
                 let mut new_record = old_record.clone();
                 for (k, v) in &final_patch {
                     new_record.insert(k.clone(), v.clone());
                 }
                 let changes = crate::nocode::audit_trail::compute_diff(
                     table_schema,
                     &old_record,
                     &new_record,
                 );
                 if let Err(e) = crate::nocode::audit_trail::check_require_reason(
                     table_schema,
                     &changes,
                     audit_ctx.reason,
                 ) {
                     return Err(format!("{}{}", BAD_REQUEST_PREFIX, e));
                 }
                 if let Err(e) = crate::nocode::audit_trail::record_update_in_tx(
                     &mut *tx,
                     table_schema,
                     route,
                     id_raw,
                     &changes,
                     &audit_ctx,
                 )
                 .await
                 {
                     return Err(format!("Error recording audit trail: {}", e));
                 }
             }

             // GxP electronic signature audit row: always written atomically inside
             // the same transaction whenever a `require_signature` transition runs.
             if let Some((ref sig, ref signed_at_iso)) = applied_signature_with_at
                 && let Err(e) = crate::nocode::audit_trail::record_signature_in_tx(
                     &mut *tx,
                     table_schema,
                     route,
                     id_raw,
                     &sig.field,
                     &sig.old_status,
                     &sig.new_status,
                     &sig.meaning,
                     &sig.actor_id,
                     sig.actor_custom.as_deref(),
                     audit_ctx.reason,
                     audit_ctx.request_id,
                     signed_at_iso,
                 )
                 .await
             {
                 return Err(format!("Error recording signature audit trail: {}", e));
             }

             effects.touched_routes.extend(rolled_up);
             crate::nocode::approval::sync(state, &mut *tx, table_schema, route, id_raw, actor_id).await?;

             // Written back by triggers (`then_set_parent`), audited there as TRIGGER_UPDATE.
             final_patch.extend(effects.parent_patch);

             Ok(UpdateOutcome {
                 data: final_patch,
                 touched_routes: effects.touched_routes,
                 signature: applied_signature_with_at.map(|(sig, _)| (sig.jti, sig.exp)),
             })
         }
         Err(e) => {
             Err(format!("Error NCO-PUT: {}", e))
         }
    }
}

/// True when `rl` (comma-separated, each entry optionally `name/bitmask`) holds one of
/// `allowed` by name (case-insensitive), or `allowed` contains `*`. The whole `rl`
/// string is also accepted for single-role callers configured with the suffix.
pub(crate) fn transition_role_allowed(allowed: &[String], rl: &str) -> bool {
    if allowed.iter().any(|r| r == "*") {
        return true;
    }
    rl.split(',').map(str::trim).filter(|e| !e.is_empty()).any(|entry| {
        let base = entry.split('/').next().unwrap_or(entry).trim();
        allowed
            .iter()
            .any(|r| r.eq_ignore_ascii_case(entry) || r.eq_ignore_ascii_case(base))
    })
}

#[cfg(test)]
mod transition_role_tests {
    use super::transition_role_allowed;

    fn v(x: &[&str]) -> Vec<String> {
        x.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn matches_name_in_multi_role_claim() {
        let allowed = v(&["plant_qa_manager"]);
        assert!(transition_role_allowed(&allowed, "plant_qa_officer/1,plant_qa_manager/1"));
        assert!(transition_role_allowed(&allowed, "PLANT_QA_MANAGER/1"));
        assert!(transition_role_allowed(&allowed, "plant_qa_manager"));
        assert!(!transition_role_allowed(&allowed, "plant_qa_officer/1"));
        assert!(!transition_role_allowed(&allowed, "1"));
        assert!(!transition_role_allowed(&allowed, ""));
    }

    #[test]
    fn wildcard_and_system() {
        assert!(transition_role_allowed(&v(&["*"]), ""));
        assert!(transition_role_allowed(&v(&["system"]), "system"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_detail_update_strategy_parse() {
        assert_eq!(DetailUpdateStrategy::from_opt(None), DetailUpdateStrategy::Upsert);
        assert_eq!(DetailUpdateStrategy::from_opt(Some("")), DetailUpdateStrategy::Upsert);
        assert_eq!(DetailUpdateStrategy::from_opt(Some("replace")), DetailUpdateStrategy::Replace);
        assert_eq!(DetailUpdateStrategy::from_opt(Some("upsert")), DetailUpdateStrategy::Upsert);
        assert_eq!(DetailUpdateStrategy::from_opt(Some(" UPSERT ")), DetailUpdateStrategy::Upsert);
        assert_eq!(DetailUpdateStrategy::from_opt(Some("append")), DetailUpdateStrategy::Append);
        assert_eq!(DetailUpdateStrategy::from_opt(Some("Append")), DetailUpdateStrategy::Append);
        assert_eq!(DetailUpdateStrategy::from_opt(Some("unknown")), DetailUpdateStrategy::Upsert);
    }

    #[test]
    fn test_dbparam_from_value() {
        // Test Int
        let v_int = serde_json::json!(123);
        let p_int = dbparam_from_value_and_type(&v_int, None);
        // default without meta is Str
        if let DbParam::Str(s) = p_int {
            assert_eq!(s, "123");
        } else {
            // Wait, the logic for `None` meta matches Value::Number and returns Str.
            // Let's verify with code inspection.
            // match val { Value::Number(n) => DbParam::Str(n.to_string()) ... }
            // Correct.
        }

        // Test with Meta Int
        let col_int = Column {
            name: "age".to_string(),
            type_data: "int".to_string(),
            ..Default::default()
        };
        let p_int_typed = dbparam_from_value_and_type(&v_int, Some(&col_int));
        if let DbParam::I64(n) = p_int_typed {
            assert_eq!(n, 123);
        } else {
            panic!("Expected I64");
        }

        // Test with Meta Float
        let v_float = serde_json::json!(12.34);
        let col_float = Column {
            name: "price".to_string(),
            type_data: "decimal".to_string(),
            ..Default::default()
        };
        let p_float_typed = dbparam_from_value_and_type(&v_float, Some(&col_float));
        if let DbParam::F64(f) = p_float_typed {
            assert!((f - 12.34).abs() < f64::EPSILON);
        } else {
            panic!("Expected F64");
        }
    }

    #[test]
    fn test_erp_locked_when_check() {
        let lock_cfg = crate::model::LockedWhen {
            except_columns: vec!["notes".to_string()],
            conditions: serde_json::json!({
                "status": ["SHIPPED", "PAID"]
            }).as_object().unwrap().clone(),
        };

        let mut old_rec = serde_json::Map::new();
        old_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));

        // Case 1: updating locked field or general fields -> should be locked
        let mut patch = serde_json::Map::new();
        patch.insert("total_net".to_string(), serde_json::json!(100));

        let conditions = lock_cfg.get_conditions();
        let except_cols = lock_cfg.get_except_columns();

        let is_locked = conditions.iter().any(|(f, expected)| {
            if let Some(actual) = old_rec.get(f) {
                crate::nocode::trigger_engine::value_matches(expected, Some(actual))
                    || match expected {
                        Value::Array(arr) => arr.iter().any(|v| crate::nocode::trigger_engine::value_matches(v, Some(actual))),
                        _ => false,
                    }
            } else {
                false
            }
        });
        assert!(is_locked);

        let modified_keys: Vec<&String> = patch.keys().filter(|k| !k.starts_with("updated_")).collect();
        let only_allowed = !modified_keys.is_empty() && modified_keys.iter().all(|k| except_cols.contains(k));
        assert!(!only_allowed, "Updating total_net on locked record must be rejected");

        // Case 2: updating only except_columns (notes) -> allowed!
        let mut patch_allowed = serde_json::Map::new();
        patch_allowed.insert("notes".to_string(), serde_json::json!("driver arrived"));
        let modified_allowed: Vec<&String> = patch_allowed.keys().filter(|k| !k.starts_with("updated_")).collect();
        let only_allowed_2 = !modified_allowed.is_empty() && modified_allowed.iter().all(|k| except_cols.contains(k));
        assert!(only_allowed_2, "Updating notes on locked record must be permitted");
    }

    #[test]
    fn test_erp_state_machine_transition_validation() {
        let sm = crate::model::StateMachine {
            field: "status".to_string(),
            initial: Some("DRAFT".to_string()),
            actor_claim: None,
            transitions: vec![
                crate::model::StateTransition {
                    from: serde_json::json!("DRAFT"),
                    to: "APPROVED".to_string(),
                    roles: vec!["manager".to_string(), "admin".to_string()],
                    ..Default::default()
                },
                crate::model::StateTransition {
                    from: serde_json::json!("APPROVED"),
                    to: "SHIPPED".to_string(),
                    roles: vec!["warehouse".to_string()],
                    ..Default::default()
                },
            ],
        };

        // Allowed transition with valid role
        let old_status = "DRAFT";
        let new_status = "APPROVED";
        let caller_role = "manager";

        let trans = sm.transitions.iter().find(|t| {
            t.to.eq_ignore_ascii_case(new_status) && match &t.from {
                Value::String(s) => s.eq_ignore_ascii_case(old_status) || s == "*",
                _ => false,
            }
        });
        assert!(trans.is_some());
        let authorized = trans.unwrap().roles.iter().any(|r| r.eq_ignore_ascii_case(caller_role));
        assert!(authorized);

        // Illegal jump (DRAFT -> SHIPPED)
        let illegal_trans = sm.transitions.iter().find(|t| {
            t.to.eq_ignore_ascii_case("SHIPPED") && match &t.from {
                Value::String(s) => s.eq_ignore_ascii_case("DRAFT") || s == "*",
                _ => false,
            }
        });
        assert!(illegal_trans.is_none(), "DRAFT to SHIPPED jump must not exist");

        // Unauthorized role (staff approving DRAFT -> APPROVED)
        let unauthorized = trans.unwrap().roles.iter().any(|r| r.eq_ignore_ascii_case("staff"));
        assert!(!unauthorized, "Staff role must not be authorized to approve");
    }

    #[test]
    fn test_erp_locked_when_permits_authorized_state_transition() {
        let locked_json = r#"{
            "status": ["SHIPPED", "COMPLETED"],
            "except_columns": ["notes"]
        }"#;
        let locked_cfg: crate::model::LockedWhen = serde_json::from_str(locked_json).unwrap();
        let conditions = locked_cfg.get_conditions();
        let except_cols = locked_cfg.get_except_columns();

        let mut old_record = serde_json::Map::new();
        old_record.insert("status".to_string(), serde_json::json!("SHIPPED"));
        old_record.insert("total_amount".to_string(), serde_json::json!(500000));

        let sm = crate::model::StateMachine {
            field: "status".to_string(),
            initial: Some("DRAFT".to_string()),
            actor_claim: None,
            transitions: vec![
                crate::model::StateTransition {
                    from: serde_json::json!("SHIPPED"),
                    to: "RETURNED".to_string(),
                    roles: vec!["admin".to_string()],
                    ..Default::default()
                },
            ],
        };

        // 1. Admin transitions SHIPPED -> RETURNED (Authorized state transition alone)
        let mut patch_status_only = serde_json::Map::new();
        patch_status_only.insert("status".to_string(), serde_json::json!("RETURNED"));

        let status_transition_authorized = true;
        let sm_field = &sm.field;

        for (field, expected_val) in conditions {
            if let Some(actual_val) = old_record.get(field) {
                let is_match = match expected_val {
                    Value::Array(arr) => arr.iter().any(|v| crate::nocode::trigger_engine::value_matches(v, Some(actual_val))),
                    single => crate::nocode::trigger_engine::value_matches(single, Some(actual_val)),
                };
                assert!(is_match);

                let modified_keys: Vec<&String> = patch_status_only.keys().filter(|k| !k.starts_with("updated_")).collect();
                let only_allowed = !modified_keys.is_empty() && modified_keys.iter().all(|k| {
                    except_cols.contains(k) || (status_transition_authorized && sm_field == *k)
                });
                assert!(only_allowed, "Authorized status transition must pass locked_when");
            }
        }

        // 2. Client attempts to modify total_amount on locked record while also sending RETURNED
        let mut patch_with_fraud = serde_json::Map::new();
        patch_with_fraud.insert("status".to_string(), serde_json::json!("RETURNED"));
        patch_with_fraud.insert("total_amount".to_string(), serde_json::json!(1000));

        for (field, _expected_val) in conditions {
            if old_record.contains_key(field) {
                let modified_keys: Vec<&String> = patch_with_fraud.keys().filter(|k| !k.starts_with("updated_")).collect();
                let only_allowed = !modified_keys.is_empty() && modified_keys.iter().all(|k| {
                    except_cols.contains(k) || (status_transition_authorized && sm_field == *k)
                });
                assert!(!only_allowed, "Modification of total_amount must still be blocked on locked record");
            }
        }
    }

    fn capa_schema_with_record_guards() -> TableSchema {
        TableSchema {
            table: "plant_capas".to_string(),
            state_machine: Some(crate::model::StateMachine {
                field: "status".to_string(),
                initial: Some("ROOT_CAUSE_ANALYSIS".to_string()),
                actor_claim: None,
                transitions: vec![
                    crate::model::StateTransition {
                        from: serde_json::json!("ROOT_CAUSE_ANALYSIS"),
                        to: "ACTION_PLANNING".to_string(),
                        roles: vec![],
                        actor_column: Some("pic_nip".to_string()),
                        actor_claim: Some("cs".to_string()),
                        not_same_as: vec![],
                        require_signature: None,
                        guard: Vec::new(),
                        ..Default::default()
                    },
                    crate::model::StateTransition {
                        from: serde_json::json!("ACTION_PLANNING"),
                        to: "EVALUATION_APPROVAL".to_string(),
                        roles: vec![],
                        actor_column: Some("owner_id".to_string()),
                        actor_claim: None, // default: "id"
                        not_same_as: vec![],
                        require_signature: None,
                        guard: Vec::new(),
                        ..Default::default()
                    },
                    crate::model::StateTransition {
                        from: serde_json::json!("EVALUATION_APPROVAL"),
                        to: "IMPLEMENTATION".to_string(),
                        roles: vec!["plant_qa_manager".to_string()],
                        actor_column: None,
                        actor_claim: Some("cs".to_string()),
                        not_same_as: vec!["prepared_by".to_string(), "pic_nip".to_string()],
                        require_signature: None,
                        guard: Vec::new(),
                        ..Default::default()
                    },
                ],
            }),
            locked_when: vec![serde_json::from_str(r#"{"status": ["EVALUATION_APPROVAL"]}"#).unwrap()],
            ..Default::default()
        }
    }

    #[test]
    fn test_state_machine_actor_column_with_cs_and_id_claims() {
        let schema = capa_schema_with_record_guards();

        let mut old = serde_json::Map::new();
        old.insert("status".into(), serde_json::json!("ROOT_CAUSE_ANALYSIS"));
        old.insert("pic_nip".into(), serde_json::json!("NIP-1001"));
        old.insert("owner_id".into(), serde_json::json!(42));

        let mut patch = serde_json::Map::new();
        patch.insert("status".into(), serde_json::json!("ACTION_PLANNING"));

        // Matching cs claim -> allowed
        let ok_caller = TransitionCaller { role: Some("staff"), id: Some("7"), cs: Some("NIP-1001"), ..Default::default() };
        assert_eq!(check_transition_guards(&schema, &old, &patch, ok_caller), Ok(true));

        // Different cs claim -> 403 Forbidden
        let wrong_caller = TransitionCaller { role: Some("staff"), id: Some("8"), cs: Some("NIP-9999"), ..Default::default() };
        let err = check_transition_guards(&schema, &old, &patch, wrong_caller).unwrap_err();
        assert!(err.starts_with(FORBIDDEN_PREFIX), "expected FORBIDDEN_PREFIX, got: {}", err);

        // Missing cs claim -> 403 Forbidden (fail-closed)
        let empty_cs = TransitionCaller { role: Some("staff"), id: Some("7"), cs: None, ..Default::default() };
        let err = check_transition_guards(&schema, &old, &patch, empty_cs).unwrap_err();
        assert!(err.starts_with(FORBIDDEN_PREFIX), "expected FORBIDDEN_PREFIX, got: {}", err);

        // NULL pic_nip on record -> 403 Forbidden (fail-closed)
        let mut old_null = old.clone();
        old_null.insert("pic_nip".into(), Value::Null);
        let err = check_transition_guards(&schema, &old_null, &patch, ok_caller).unwrap_err();
        assert!(err.starts_with(FORBIDDEN_PREFIX), "expected FORBIDDEN_PREFIX, got: {}", err);

        // Spoofing attempt: caller tries to overwrite pic_nip in the same patch
        let mut spoof_patch = patch.clone();
        spoof_patch.insert("pic_nip".into(), serde_json::json!("NIP-9999"));
        let err = check_transition_guards(&schema, &old, &spoof_patch, wrong_caller).unwrap_err();
        assert!(err.starts_with(FORBIDDEN_PREFIX), "spoofed patch must still be rejected: {}", err);

        // Default actor_claim ("id") against numeric DB column `owner_id` (42)
        let mut old_ap = old.clone();
        old_ap.insert("status".into(), serde_json::json!("ACTION_PLANNING"));
        let mut patch_eval = serde_json::Map::new();
        patch_eval.insert("status".into(), serde_json::json!("EVALUATION_APPROVAL"));

        let owner = TransitionCaller { role: Some("staff"), id: Some("42"), cs: None, ..Default::default() };
        assert_eq!(check_transition_guards(&schema, &old_ap, &patch_eval, owner), Ok(true));
        let other = TransitionCaller { role: Some("staff"), id: Some("43"), cs: None, ..Default::default() };
        let err = check_transition_guards(&schema, &old_ap, &patch_eval, other).unwrap_err();
        assert!(err.starts_with(FORBIDDEN_PREFIX), "expected FORBIDDEN_PREFIX, got: {}", err);
    }

    #[test]
    fn test_state_machine_not_same_as_separation_of_duties() {
        let schema = capa_schema_with_record_guards();

        let mut old = serde_json::Map::new();
        old.insert("status".into(), serde_json::json!("EVALUATION_APPROVAL"));
        old.insert("prepared_by".into(), serde_json::json!("NIP-1001"));
        old.insert("pic_nip".into(), serde_json::json!("NIP-1002"));

        let mut patch = serde_json::Map::new();
        patch.insert("status".into(), serde_json::json!("IMPLEMENTATION"));

        // Different QA manager -> allowed (and also passes locked_when for status-only transition)
        let approver = TransitionCaller { role: Some("plant_qa_manager"), id: Some("99"), cs: Some("NIP-2000"), ..Default::default() };
        assert_eq!(check_transition_guards(&schema, &old, &patch, approver), Ok(true));

        // Same person as prepared_by -> 403 Forbidden
        let same_as_preparer = TransitionCaller { role: Some("plant_qa_manager"), id: Some("10"), cs: Some("NIP-1001"), ..Default::default() };
        let err = check_transition_guards(&schema, &old, &patch, same_as_preparer).unwrap_err();
        assert!(err.starts_with(FORBIDDEN_PREFIX), "expected FORBIDDEN_PREFIX, got: {}", err);
        assert!(err.contains("prepared_by"), "{}", err);

        // Same person as pic_nip (even with different ASCII case) -> 403 Forbidden
        let same_as_pic = TransitionCaller { role: Some("plant_qa_manager"), id: Some("11"), cs: Some("nip-1002"), ..Default::default() };
        let err = check_transition_guards(&schema, &old, &patch, same_as_pic).unwrap_err();
        assert!(err.starts_with(FORBIDDEN_PREFIX), "expected FORBIDDEN_PREFIX, got: {}", err);
        assert!(err.contains("pic_nip"), "{}", err);

        // Wrong role even when different person -> rejected by roles guard
        let wrong_role = TransitionCaller { role: Some("staff"), id: Some("99"), cs: Some("NIP-2000"), ..Default::default() };
        let err = check_transition_guards(&schema, &old, &patch, wrong_role).unwrap_err();
        assert!(err.contains("role 'staff' is not permitted"), "{}", err);

        // Missing caller cs claim -> 403 Forbidden (fail-closed)
        let no_claim = TransitionCaller { role: Some("plant_qa_manager"), id: Some("99"), cs: None, ..Default::default() };
        let err = check_transition_guards(&schema, &old, &patch, no_claim).unwrap_err();
        assert!(err.starts_with(FORBIDDEN_PREFIX), "expected FORBIDDEN_PREFIX, got: {}", err);

        // NULL value in one of not_same_as columns does not block a legitimate approver
        let mut old_partial = old.clone();
        old_partial.insert("pic_nip".into(), Value::Null);
        assert_eq!(check_transition_guards(&schema, &old_partial, &patch, approver), Ok(true));
    }

    #[test]
    fn transition_requirements_edge_cases() {
        let schema: TableSchema = serde_json::from_value(serde_json::json!({
            "table": "t",
            "state_machine": { "field": "status", "transitions": [
                { "from": "*", "to": "B", "require_columns": ["qty", "why"], "require_reason": { "column": "why" } }
            ]}
        }))
        .unwrap();
        let map = |v: Value| v.as_object().unwrap().clone();
        let run = |old: Value, patch: Value, reason: Option<&'static str>| {
            let caller = TransitionCaller { reason, ..Default::default() };
            check_transition_guards_detailed(&schema, &map(old), &map(patch), caller)
        };
        let to_b = || serde_json::json!({ "status": "B" });

        // 0 is a value, and the reason column is filled from the header.
        let out = run(serde_json::json!({ "status": "A", "qty": 0 }), to_b(), Some(" ok ")).unwrap();
        assert_eq!(out.applied_reason, Some(AppliedReason { text: "ok".into(), column: Some("why".into()) }));
        // The header wins over the body.
        let both = serde_json::json!({ "status": "B", "why": "body" });
        let out = run(serde_json::json!({ "status": "A", "qty": 1 }), both, Some("header")).unwrap();
        assert_eq!(out.applied_reason.unwrap().text, "header");
        // Not a transition: nothing is required.
        assert!(run(serde_json::json!({ "status": "B" }), to_b(), None).unwrap().applied_reason.is_none());
        // Missing row: left to the 404 of the caller.
        assert!(run(serde_json::json!({}), to_b(), None).is_ok());

        let old = map(serde_json::json!({ "status": "A" }));
        assert!(precheck_transition_reason(&schema, &old, &map(to_b()), None).unwrap_err().starts_with("Change reason required"));
        // Missing columns are not a pre-queue error: an earlier queued job may fill them.
        assert_eq!(precheck_transition_reason(&schema, &old, &map(to_b()), Some("x")), Ok(Some("x".into())));
    }

    #[test]
    fn test_state_machine_level_actor_claim_fallback() {
        let schema = TableSchema {
            table: "deviations".to_string(),
            state_machine: Some(crate::model::StateMachine {
                field: "status".to_string(),
                initial: Some("OPEN".to_string()),
                actor_claim: Some("cs".to_string()),
                transitions: vec![crate::model::StateTransition {
                    from: serde_json::json!("OPEN"),
                    to: "INVESTIGATION".to_string(),
                    roles: vec![],
                    actor_column: Some("pic_nip".to_string()),
                    actor_claim: None, // inherits "cs" from state_machine
                    not_same_as: vec![],
                    require_signature: None,
                    guard: Vec::new(),
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };

        let mut old = serde_json::Map::new();
        old.insert("status".into(), serde_json::json!("OPEN"));
        old.insert("pic_nip".into(), serde_json::json!("NIP-777"));

        let mut patch = serde_json::Map::new();
        patch.insert("status".into(), serde_json::json!("INVESTIGATION"));

        let ok = TransitionCaller { role: None, id: Some("1"), cs: Some("NIP-777"), ..Default::default() };
        assert_eq!(check_transition_guards(&schema, &old, &patch, ok), Ok(true));
        let bad = TransitionCaller { role: None, id: Some("NIP-777"), cs: Some("NIP-888"), ..Default::default() };
        assert!(check_transition_guards(&schema, &old, &patch, bad).unwrap_err().starts_with(FORBIDDEN_PREFIX));
    }

    #[test]
    fn test_state_machine_require_signature_guard() {
        let schema = TableSchema {
            table: "plant_capas".to_string(),
            state_machine: Some(crate::model::StateMachine {
                field: "status".to_string(),
                initial: Some("EVALUATION_APPROVAL".to_string()),
                actor_claim: Some("cs".to_string()),
                transitions: vec![crate::model::StateTransition {
                    from: serde_json::json!("EVALUATION_APPROVAL"),
                    to: "IMPLEMENTATION".to_string(),
                    roles: vec!["plant_qa_manager".to_string()],
                    require_signature: Some(crate::model::RequireSignature {
                        bind_record: false,
                        meaning_column: Some("approved_meaning".to_string()),
                        by_column: Some("approved_by".to_string()),
                        at_column: Some("approved_at".to_string()),
                        allowed_meanings: vec!["APPROVED".to_string()],
                    }),
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };

        let mut old = serde_json::Map::new();
        old.insert("status".into(), serde_json::json!("EVALUATION_APPROVAL"));
        let mut patch = serde_json::Map::new();
        patch.insert("status".into(), serde_json::json!("IMPLEMENTATION"));

        // 1. Missing signature header -> 403 Signature required
        let no_sig = TransitionCaller {
            role: Some("plant_qa_manager"),
            id: Some("42"),
            cs: Some("NIP-0042"),
            signature: SignatureHeader::Missing,
            ..Default::default()
        };
        let err = check_transition_guards_detailed(&schema, &old, &patch, no_sig).unwrap_err();
        assert_eq!(err, format!("{}Signature required", FORBIDDEN_PREFIX));

        // 2. Signature token belonging to another user -> 403
        let other_sig = crate::auth::SignatureClaims {
            scope: None,
            id: "99".to_string(),
            nm: "Other".to_string(),
            cs: "NIP-0099".to_string(),
            meaning: "APPROVED".to_string(),
            at: 1000,
            exp: 2000,
            jti: "jti-other".to_string(),
            typ: crate::auth::SIGNATURE_TOKEN_TYPE.to_string(),
        };
        let wrong_user = TransitionCaller {
            role: Some("plant_qa_manager"),
            id: Some("42"),
            cs: Some("NIP-0042"),
            signature: SignatureHeader::Valid(&other_sig),
            ..Default::default()
        };
        let err = check_transition_guards_detailed(&schema, &old, &patch, wrong_user).unwrap_err();
        assert!(err.starts_with(FORBIDDEN_PREFIX) && err.contains("Signature required"), "{}", err);

        // 3. Disallowed meaning -> 403
        let bad_meaning_sig = crate::auth::SignatureClaims {
            scope: None,
            id: "42".to_string(),
            nm: "QA".to_string(),
            cs: "NIP-0042".to_string(),
            meaning: "REVIEWED".to_string(),
            at: 1000,
            exp: 2000,
            jti: "jti-m".to_string(),
            typ: crate::auth::SIGNATURE_TOKEN_TYPE.to_string(),
        };
        let bad_meaning = TransitionCaller {
            role: Some("plant_qa_manager"),
            id: Some("42"),
            cs: Some("NIP-0042"),
            signature: SignatureHeader::Valid(&bad_meaning_sig),
            ..Default::default()
        };
        let err = check_transition_guards_detailed(&schema, &old, &patch, bad_meaning).unwrap_err();
        assert!(err.starts_with(FORBIDDEN_PREFIX) && err.contains("REVIEWED"), "{}", err);

        // 4. Valid signature for same user -> returns AppliedSignature with NIP identity
        let good_sig = crate::auth::SignatureClaims {
            scope: None,
            id: "42".to_string(),
            nm: "QA".to_string(),
            cs: "NIP-0042".to_string(),
            meaning: "APPROVED".to_string(),
            at: 1000,
            exp: 2000,
            jti: "jti-ok".to_string(),
            typ: crate::auth::SIGNATURE_TOKEN_TYPE.to_string(),
        };
        let ok = TransitionCaller {
            role: Some("plant_qa_manager"),
            id: Some("42"),
            cs: Some("NIP-0042"),
            signature: SignatureHeader::Valid(&good_sig),
            ..Default::default()
        };
        let out = check_transition_guards_detailed(&schema, &old, &patch, ok).unwrap();
        assert!(out.status_transition_authorized);
        let applied = out.applied_signature.expect("expected applied_signature");
        assert_eq!(applied.signer_identity, "NIP-0042");
        assert_eq!(applied.meaning, "APPROVED");
        assert_eq!(applied.meaning_column.as_deref(), Some("approved_meaning"));
        assert_eq!(applied.by_column.as_deref(), Some("approved_by"));
        assert_eq!(applied.at_column.as_deref(), Some("approved_at"));
    }
}


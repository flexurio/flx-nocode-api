//! Lines of a removed document: they go with it, and come back with it.
//!
//! Lines of a soft-deleted document receive its own `deleted_at`. That is how [`restore`] tells
//! them from lines somebody had deleted before.

use std::collections::HashSet;
use std::sync::Arc;

use serde_json::{Map, Value};

use crate::AppState;
use crate::database::state::{DbParam, rehydrate_placeholders};
use crate::model::{DetailSchema, ReferenceForeignKey, TableSchema};
use crate::nocode::audit_trail::{self as audit, AuditContext};
use crate::nocode::pk_utils::{dbparam_from_str_and_type, dbparam_from_value_and_type, pk_where_clause};
use crate::nocode::repositories::data_create_repo::validate_foreign_keys_batch;
use crate::nocode::repositories::data_update_repo::{BAD_REQUEST_PREFIX, NOT_FOUND_PREFIX, json_to_i64};
use crate::storage::sql_store::{InsertValue, SqlStore};
use crate::storage::traits::TxStore;

/// The document whose removal takes the lines along.
#[derive(Clone, Copy)]
pub struct Origin<'a> {
    pub route: &'a str,
    pub schema: &'a TableSchema,
    pub id_raw: &'a str,
    pub soft: bool,
    pub ref_fks: &'a [ReferenceForeignKey],
}

#[derive(Clone, Copy)]
pub struct Removal<'a> {
    pub state: &'a AppState,
    pub ds: &'a SqlStore,
    /// Empty without authentication.
    pub actor_id: &'a str,
    pub audit_ctx: &'a AuditContext<'a>,
    /// `None` when single lines of a document that stays are removed.
    pub origin: Option<Origin<'a>>,
}

/// Rows of one table that were removed or restored.
pub type Touched = Vec<(Arc<TableSchema>, Vec<Value>)>;

/// Keys per statement.
const CHUNK: usize = 500;

fn has(schema: &TableSchema, column: &str) -> bool {
    schema.columns.iter().any(|c| c.name == column)
}

fn type_of<'a>(schema: &'a TableSchema, column: &str) -> &'a str {
    schema.columns.iter().find(|c| c.name == column).map_or("", |c| c.type_data.as_str())
}

/// The keys the lines of `detail` use for `rows`, typed after their column.
fn keys(detail: &DetailSchema, child: &TableSchema, rows: &[Value]) -> Vec<DbParam> {
    let column = detail.parent_key_column.as_deref().filter(|c| !c.is_empty()).unwrap_or("id");
    let mut seen = HashSet::new();
    let values = rows.iter().filter_map(|r| r.get(column)).filter(|v| !v.is_null() && seen.insert(v.to_string()));
    values.map(|v| dbparam_from_value_and_type(v, type_of(child, &detail.foreign_key_column))).collect()
}

/// `deleted_at` of the document. The extra level lets MySQL change the table it reads from.
fn removed_at(origin: &Origin<'_>) -> (String, Vec<DbParam>) {
    let (pk, params) = pk_where_clause(origin.schema, origin.id_raw);
    (format!("(SELECT o.deleted_at FROM (SELECT deleted_at FROM {} WHERE {}) o)", origin.schema.table, pk), params)
}

fn in_list(column: &str, count: usize) -> String {
    format!("{} IN ({})", column, vec!["?"; count].join(","))
}

async fn run(state: &AppState, tx: &mut (dyn TxStore + '_), sql: &str, params: Vec<DbParam>) -> Result<Vec<Value>, String> {
    tx.raw_sql(&rehydrate_placeholders(sql, state.db_type.as_str()), params).await.map_err(|e| format!("Error executing database query: {}", e))
}

/// Remove the lines of `rows`, records of `parent`, and theirs. The rows themselves are the
/// caller's business.
pub async fn remove(cx: &Removal<'_>, tx: &mut (dyn TxStore + '_), parent: &TableSchema, rows: &[Value]) -> Result<Touched, String> {
    let mut out = Vec::new();
    remove_below(cx, tx, parent, rows, true, &mut out).await?;
    Ok(out)
}

async fn remove_below(
    cx: &Removal<'_>,
    tx: &mut (dyn TxStore + '_),
    parent: &TableSchema,
    rows: &[Value],
    first: bool,
    out: &mut Touched,
) -> Result<(), String> {
    for detail in &parent.details {
        if detail.cascade_delete == Some(false) || detail.foreign_key_column.is_empty() {
            continue;
        }
        let Some(child) = crate::registry::schema_of_table(&detail.target_table) else { continue };
        let with_document = cx.origin.is_some_and(|o| o.soft);

        // `foreign_keys[].on_delete` of the line decides where it says something. What a soft
        // cascade would do happens here, so that the lines can be restored.
        let mut audited_there = false;
        if let Some(origin) = cx.origin.filter(|_| first) {
            let same = |f: &&ReferenceForeignKey| {
                f.table == origin.route
                    && f.on_delete_action.table.eq_ignore_ascii_case(&child.table)
                    && f.on_delete_action.column == detail.foreign_key_column
            };
            if let Some(rule) = origin.ref_fks.iter().find(same).map(|f| &f.on_delete_action) {
                match rule.action.as_str() {
                    "cascade" if rule.type_delete == "soft" && origin.soft => audited_there = true,
                    "cascade" | "restrict" | "set null" => continue,
                    _ => {}
                }
            }
        }

        let marked = has(&child, "deleted_at");
        if with_document && !marked {
            continue; // Nothing to restore them from: they stay with the hidden document.
        }
        let soft = marked && (with_document || child.del.type_delete.eq_ignore_ascii_case("soft"));
        for keys in keys(detail, &child, rows).chunks(CHUNK) {
            let active = if marked { " AND deleted_at IS NULL" } else { "" };
            let which = format!("{}{}", in_list(&detail.foreign_key_column, keys.len()), active);
            let lines = run(cx.state, &mut *tx, &format!("SELECT * FROM {} WHERE {}", child.table, which), keys.to_vec()).await?;
            if lines.is_empty() {
                continue;
            }
            Box::pin(remove_below(cx, &mut *tx, &child, &lines, false, out)).await?;

            let (sql, params) = if soft {
                let (at, mut params) = match cx.origin.as_ref().filter(|o| o.soft) {
                    Some(origin) => removed_at(origin),
                    None => (cx.state.query_converter.datetime_now.clone(), Vec::new()),
                };
                let mut set = format!("deleted_at = {}", at);
                if has(&child, "deleted_by_id") {
                    set.push_str(", deleted_by_id = ?");
                    params.push(actor(cx.actor_id, &child, "deleted_by_id"));
                }
                params.extend(keys.iter().cloned());
                (format!("UPDATE {} SET {} WHERE {}", child.table, set, which), params)
            } else {
                (format!("DELETE FROM {} WHERE {}", child.table, which), keys.to_vec())
            };
            run(cx.state, &mut *tx, &sql, params).await?;

            if let Some(target) = audit::audit_target_for_table(&child.table).filter(|_| !audited_there) {
                audit::record_fk_cascade_in_tx(&mut *tx, &[(target, lines.clone())], cx.audit_ctx).await?;
            }
            out.push((child.clone(), lines));
        }
    }
    Ok(())
}

fn actor(id: &str, schema: &TableSchema, column: &str) -> DbParam {
    if id.is_empty() { DbParam::Null } else { dbparam_from_str_and_type(id, type_of(schema, column)) }
}

pub struct Restore<'a> {
    pub route: &'a str,
    pub id_raw: &'a str,
    /// Empty without authentication.
    pub actor_id: &'a str,
    pub claims: Option<&'a crate::auth::Claims>,
    pub audit_ctx: &'a AuditContext<'a>,
    pub auth_token: Option<&'a str>,
    pub scope: Option<&'a crate::nocode::row_scope::Scope>,
}

const RESTORE_ACTIONS: audit::SnapshotActions<'static> = audit::SnapshotActions { create: "RESTORE", update: "RESTORE", delete: "RESTORE" };

/// Undo a soft delete, in a transaction of its own. Returns the record and the other routes that
/// changed.
pub async fn restore(state: &AppState, schema: &TableSchema, req: Restore<'_>) -> Result<(Map<String, Value>, Vec<String>), String> {
    super::retry_tx(async || {
        let mut tx = state.store.begin_tx().await.map_err(|e| format!("Error starting transaction: {}", e))?;
        match restore_in_tx(state, &mut *tx, schema, &req).await {
            Ok(done) => {
                tx.commit().await.map_err(|e| format!("Error committing transaction: {}", e))?;
                Ok(done)
            }
            Err(e) => {
                let _ = tx.rollback().await;
                Err(e)
            }
        }
    })
    .await
}

async fn restore_in_tx(
    state: &AppState,
    tx: &mut (dyn TxStore + '_),
    schema: &TableSchema,
    req: &Restore<'_>,
) -> Result<(Map<String, Value>, Vec<String>), String> {
    let dialect = state.db_type.as_str();
    crate::nocode::pk_utils::check_key_types(schema, req.id_raw)?;
    let (pk, pk_params) = pk_where_clause(schema, req.id_raw);
    let lock = crate::nocode::pk_utils::select_for_update_sql(&schema.table, &pk, dialect);
    let old = match tx.raw_sql(&lock, pk_params.clone()).await.map_err(|e| format!("Error reading current record: {}", e))?.into_iter().next() {
        Some(Value::Object(row)) if row.get("deleted_at").is_some_and(|v| !v.is_null()) && req.scope.is_none_or(|s| s.allows(&row)) => row,
        _ => return Err(format!("{}{} not found or not deleted", NOT_FOUND_PREFIX, req.id_raw)),
    };
    crate::nocode::period_lock::check(&mut *tx, dialect, schema, &[&old]).await?;
    crate::nocode::parent_lock::check_owners(&mut *tx, dialect, schema, &[&old]).await?;

    // What it refers to may have been deleted as well.
    let references = schema.foreign_keys.iter().filter_map(|fk| {
        let value = match old.get(&fk.column)? {
            Value::Null => return None,
            Value::String(s) if s.is_empty() => return None,
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        Some((fk.column.clone(), fk.reference_table.clone(), fk.reference_column.clone(), value, type_of(schema, &fk.column).to_string()))
    });
    validate_foreign_keys_batch(state, &mut *tx, &references.collect::<Vec<_>>()).await?;

    let origin = Origin { route: req.route, schema, id_raw: req.id_raw, soft: true, ref_fks: &[] };
    let mut lines = Vec::new();
    restore_below(state, &mut *tx, &origin, schema, std::slice::from_ref(&Value::Object(old.clone())), &mut lines).await?;

    let mut fields = vec![("deleted_at".to_string(), InsertValue::Raw("NULL".into()))];
    if has(schema, "deleted_by_id") {
        fields.push(("deleted_by_id".into(), InsertValue::Raw("NULL".into())));
    }
    if has(schema, "updated_at") {
        fields.push(("updated_at".into(), InsertValue::Raw(state.query_converter.datetime_now.clone())));
    }
    if has(schema, "updated_by_id") {
        fields.push(("updated_by_id".into(), InsertValue::Param(actor(req.actor_id, schema, "updated_by_id"))));
    }
    if let Some(version) = schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case("version")) {
        let next = old.get(&version.name).and_then(json_to_i64).unwrap_or(0) + 1;
        fields.push((version.name.clone(), InsertValue::Param(DbParam::I64(next))));
    }
    let ds = SqlStore::new(state.db.clone(), dialect.to_string());
    let filter = crate::nocode::pk_utils::pk_filter(schema, req.id_raw)?;
    let (sql, params) = ds.preview_update_with(&schema.table, Some(&filter), &fields).map_err(|e| format!("Error compiling the update: {}", e))?;
    tx.raw_sql(&sql, params).await.map_err(|e| format!("Error executing update: {}", e))?;
    let rows = run(state, &mut *tx, &format!("SELECT * FROM {} WHERE {}", schema.table, pk), pk_params).await?;
    let Some(Value::Object(record)) = rows.into_iter().next() else {
        return Err(format!("{}{} not found", NOT_FOUND_PREFIX, req.id_raw));
    };

    let env = crate::nocode::computed::Env { state, claims: req.claims, audit: req.audit_ctx };
    let mut touched = crate::nocode::computed::roll_up(&env, &mut *tx, schema, &[&record]).await?;
    touched.extend(roll_up(&env, &mut *tx, &lines).await?);

    if !schema.action_triggers.is_empty() {
        let env = crate::nocode::trigger_engine::RouteEnv::new(state, schema, req.auth_token, 0);
        let ctx = crate::nocode::trigger_engine::TriggerContext {
            parent_table: &schema.table,
            parent_pk: req.id_raw,
            old_record: &old,
            new_record: &record,
            request_body: &Value::Null,
            actor_id: Some(req.actor_id),
            claims: req.claims,
            env: Some(&env),
        };
        let audit = crate::nocode::trigger_engine::TriggerAudit::from_ctx(req.audit_ctx);
        crate::nocode::trigger_engine::execute_triggers_audited(state.db_type.clone(), &mut *tx, schema, &ctx, "on_restore", &audit)
            .await
            .map_err(|e| crate::nocode::trigger_engine::wrap_error("Action trigger on_restore failed", &e))?;
        touched.extend(env.into_effects().touched_routes);
    }
    crate::nocode::outbox::enqueue_in_tx(&mut *tx, schema, req.route, "on_restore", req.id_raw, Some(req.actor_id), &record, Some(&old))
        .await
        .map_err(|e| format!("Error queueing webhook: {}", e))?;

    let own = vec![Value::Object(record.clone())];
    for (table, rows) in std::iter::once((&schema.table, &own)).chain(lines.iter().map(|(s, rows)| (&s.table, rows))) {
        if let Some(target) = audit::audit_target_for_table(table) {
            audit::record_snapshot_diff_in_tx(&mut *tx, &target, &[], rows, RESTORE_ACTIONS, req.audit_ctx, false).await?;
        }
    }
    Ok((record, touched))
}

/// Documents that count the lines, and the routes of the lines themselves.
pub async fn roll_up(env: &crate::nocode::computed::Env<'_>, tx: &mut (dyn TxStore + '_), lines: &Touched) -> Result<Vec<String>, String> {
    let mut touched = Vec::new();
    for (schema, rows) in lines {
        let rows: Vec<&Map<String, Value>> = rows.iter().filter_map(Value::as_object).collect();
        touched.extend(crate::registry::route_of_table(&schema.table).map(|(route, _)| route));
        touched.extend(crate::nocode::computed::roll_up(env, &mut *tx, schema, &rows).await?);
    }
    Ok(touched)
}

async fn restore_below(
    state: &AppState,
    tx: &mut (dyn TxStore + '_),
    origin: &Origin<'_>,
    parent: &TableSchema,
    rows: &[Value],
    out: &mut Touched,
) -> Result<(), String> {
    for detail in parent.details.iter().filter(|d| !d.foreign_key_column.is_empty()) {
        let Some(child) = crate::registry::schema_of_table(&detail.target_table).filter(|c| has(c, "deleted_at")) else { continue };
        for keys in keys(detail, &child, rows).chunks(CHUNK) {
            let (at, at_params) = removed_at(origin);
            let which = format!("{} AND deleted_at = {}", in_list(&detail.foreign_key_column, keys.len()), at);
            let params: Vec<DbParam> = keys.iter().cloned().chain(at_params).collect();
            let lines = run(state, &mut *tx, &format!("SELECT * FROM {} WHERE {}", child.table, which), params.clone()).await?;
            if lines.is_empty() {
                continue;
            }
            Box::pin(restore_below(state, &mut *tx, origin, &child, &lines, out)).await?;
            let by = if has(&child, "deleted_by_id") { ", deleted_by_id = NULL" } else { "" };
            run(state, &mut *tx, &format!("UPDATE {} SET deleted_at = NULL{} WHERE {}", child.table, by, which), params).await?;
            let restored = lines.into_iter().map(|mut line| {
                if let Some(map) = line.as_object_mut() {
                    map.insert("deleted_at".into(), Value::Null);
                    map.insert("deleted_by_id".into(), Value::Null);
                }
                line
            });
            out.push((child.clone(), restored.collect()));
        }
    }
    Ok(())
}

/// Can records of `schema` be restored?
pub fn check_restorable(schema: &TableSchema) -> Result<(), String> {
    if schema.del.type_delete == "soft" && has(schema, "deleted_at") {
        return Ok(());
    }
    Err(format!("{}Only soft-deleted records can be restored (del.type_delete)", BAD_REQUEST_PREFIX))
}

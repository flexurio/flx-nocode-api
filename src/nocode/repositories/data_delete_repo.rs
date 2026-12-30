use actix_web::web;
use crate::AppState;
use crate::model::{TableSchema, ReferenceForeignKey};
use crate::storage::sql_store::{SqlStore, InsertValue};
use crate::log::log_output;
use crate::nocode::foreign_key::process_foreign_keys_delete_update_txstore;
use crate::nocode::repositories::data_update_repo::{BAD_REQUEST_PREFIX, CONFLICT_PREFIX, NOT_FOUND_PREFIX, json_to_i64};
use crate::database::state::DbParam;
use crate::nocode::pk_utils::{dbparam_from_str_and_type, pk_filter};
use crate::storage::ast::Filter as QF;
use serde_json::Value;

/// Reject the delete of a record locked by any `locked_when` rule, or outside
/// the values listed in `del.allowed_when`.
fn check_delete_allowed(
    table_schema: &TableSchema,
    record: &serde_json::Map<String, Value>,
) -> Result<(), String> {
    if let Some((field, actual)) = table_schema.locked_when.iter().find_map(|r| r.matched_condition(record)) {
        return Err(format!(
            "{}Cannot delete locked record: field '{}' is currently '{}'",
            BAD_REQUEST_PREFIX,
            field,
            actual.as_str().unwrap_or("locked")
        ));
    }
    let allowed = &table_schema.del.allowed_when;
    for (field, expected) in allowed {
        let actual = record.get(field);
        if !crate::model::condition_matches(expected, actual) {
            let text = |v: &Value| v.as_str().map_or_else(|| v.to_string(), str::to_string);
            let expected_text = match expected {
                Value::Array(any_of) => any_of.iter().map(text).collect::<Vec<_>>().join(", "),
                single => text(single),
            };
            return Err(format!(
                "{}Cannot delete record: field '{}' is currently '{}', delete is only allowed for: {}",
                BAD_REQUEST_PREFIX,
                field,
                actual.map(text).unwrap_or_default(),
                expected_text
            ));
        }
    }
    Ok(())
}

/// `If-Match` / `?version=` of the request against the locked row, as on PUT.
fn check_expected_version(
    table_schema: &TableSchema,
    record: &serde_json::Map<String, Value>,
    id_raw: &str,
    expected: Option<&str>,
) -> Result<(), String> {
    let Some(column) = table_schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case("version")) else {
        return Ok(());
    };
    // A row that never had a version counts as 0.
    let cur = record.get(&column.name).and_then(json_to_i64).unwrap_or(0);
    match expected.and_then(|v| v.trim().parse::<i64>().ok()) {
        Some(exp) if exp != cur => Err(format!(
            "{}record {} is at version {}, request expected {}",
            CONFLICT_PREFIX, id_raw, cur, exp
        )),
        _ => Ok(()),
    }
}

/// The addressed row unless it is soft-deleted already.
fn active_row_filter(table_schema: &TableSchema, id_raw: &str, is_soft: bool) -> Result<QF, String> {
    let filter = pk_filter(table_schema, id_raw)?;
    if is_soft || table_schema.columns.iter().any(|c| c.name == "deleted_at") {
        return Ok(QF::And(vec![filter, QF::IsNull("deleted_at".to_string())]));
    }
    Ok(filter)
}

#[allow(clippy::too_many_arguments)]
pub async fn perform_delete_sql(
    state: &web::Data<AppState>,
    table_schema: &TableSchema,
    route: &str,
    id_raw: &str,
    pk_values: &[String],
    ref_fks: &[ReferenceForeignKey],
    actor_id: &str,
    is_soft: bool,
    claims: Option<&crate::auth::Claims>,
    audit_ctx: crate::nocode::audit_trail::AuditContext<'_>,
    auth_token: Option<&str>,
    expected_version: Option<&str>,
    scope: Option<&crate::nocode::row_scope::Scope>,
) -> Result<(), String> {
    
    let (exec_sql, exec_params) = if is_soft {
        // Decide types for deleted_by_id
        let deleted_by_type = table_schema
            .columns
            .iter()
            .find(|c| c.name == "deleted_by_id")
            .map(|c| c.type_data.clone())
            .unwrap_or("int".to_string());
        log_output("TYPE", "deleted_by_id", route, deleted_by_type.clone(), true);

        // Build fields with a raw DB now() expression
        let mut fields: Vec<(String, InsertValue)> = vec![
            ("deleted_at".to_string(), InsertValue::Raw(state.query_converter.datetime_now.clone())),
        ];
        
        // Typed deleted_by_id
        fields.push((
            "deleted_by_id".into(),
            InsertValue::Param(match actor_id {
                "" => DbParam::Null, // no authentication: nobody to name
                id => dbparam_from_str_and_type(id, &deleted_by_type),
            }),
        ));

        let filter = active_row_filter(table_schema, id_raw, is_soft)?;
            
        let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
        match ds.preview_update_with(&table_schema.table, Some(&filter), &fields) {
            Ok((sql, params)) => {
                if *crate::ISDEBUG {
                    log_output("QUERY", "DELETE(AST-soft)", route, sql.clone(), true);
                    log_output("PARAMS", "DELETE(AST-soft)", route, format!("{:?}", params), true);
                }
                (sql, params)
            }
            Err(e) => return Err(format!("Error compiling AST soft delete: {}", e)),
        }
    } else {
        // Hard delete
        let filter = active_row_filter(table_schema, id_raw, is_soft)?;
            
        let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
        match ds.preview_delete(&table_schema.table, Some(&filter)) {
            Ok((sql, params)) => {
                if *crate::ISDEBUG {
                    log_output("QUERY", "DELETE(AST-hard)", route, sql.clone(), true);
                    log_output("PARAMS", "DELETE(AST-hard)", route, format!("{:?}", params), true);
                }
                (sql, params)
            }
            Err(e) => return Err(format!("Error compiling AST hard delete: {}", e)),
        }
    };
    log_output("QUERY", "DELETE(AST)", route, exec_sql.clone(), true);

    // Build a body for SQL formula interpolation in pre/post process
    let body: Value = {
        let mut m = serde_json::Map::new();
        for (col, val) in table_schema.primary_key.columns.iter().zip(pk_values.iter()) {
            m.insert(col.clone(), Value::String(val.clone()));
        }
        if !m.contains_key("id") {
            m.insert("id".to_string(), Value::String(id_raw.to_string()));
        }
        Value::Object(m)
    };

    // Transaction
    let mut tx = state.store.begin_tx().await.map_err(|e| format!("Error starting transaction: {}", e))?;

    // Read and lock the row: the guards and triggers see its last state, and a repeated
    // or concurrent DELETE finds it gone instead of running the triggers again.
    let (pk_where, pk_params) = crate::nocode::pk_utils::pk_where_clause(table_schema, id_raw);
    let select = crate::nocode::pk_utils::select_for_update_sql(&table_schema.table, &pk_where, state.db_type.as_str());
    let old_record = match tx.raw_sql(&select, pk_params).await {
        Ok(rows) => match rows.into_iter().next() {
            Some(Value::Object(row)) if row.get("deleted_at").is_none_or(Value::is_null) && scope.is_none_or(|s| s.allows(&row)) => row,
            _ => {
                let _ = tx.rollback().await;
                return Err(format!("{}{} not found or already deleted", NOT_FOUND_PREFIX, id_raw));
            }
        },
        Err(e) => {
            let _ = tx.rollback().await;
            return Err(format!("Error reading current record: {}", e));
        }
    };

    // 1. Version, document immutability (`locked_when`) and `del.allowed_when`; the lines of a
    //    locked document stay as well.
    let mut guards = check_expected_version(table_schema, &old_record, id_raw, expected_version)
        .and_then(|()| check_delete_allowed(table_schema, &old_record));
    if guards.is_ok() {
        guards =
            crate::nocode::parent_lock::check_owners(&mut *tx, state.db_type.as_str(), table_schema, &[&old_record]).await;
    }
    if let Err(e) = guards {
        let _ = tx.rollback().await;
        return Err(e);
    }

    // PRE-PROCESS
    if table_schema.del.pre_process.contains("SQL:") && let Err(err) = crate::database::state::execute_sql_formula_with_txstore(&mut *tx, table_schema.del.pre_process.clone(), &body, route, claims).await {
        let _ = tx.rollback().await;
        return Err(format!("Error in pre-process: {}", err));
    }

    // CPOB audit trail: before-images of audited child rows touched by FK cascades
    // (taken before the parent DELETE so DB-level ON DELETE CASCADE is covered too).
    let cascade_snapshots = match crate::nocode::audit_trail::snapshot_fk_cascade(&mut *tx, route, ref_fks, id_raw).await {
        Ok(s) => s,
        Err(e) => {
            let _ = tx.rollback().await;
            return Err(e);
        }
    };

    match tx.raw_sql(&exec_sql, exec_params).await {
        Ok(_) => {
            let (is_fk_ok, err_message) = process_foreign_keys_delete_update_txstore(
                "DELETE",
                state.clone(),
                route.to_string(),
                &mut tx,
                ref_fks,
                actor_id.to_string(),
                id_raw.to_string(),
                "".to_string(), // for UPDATE
            ).await;

            if is_fk_ok
                && !cascade_snapshots.is_empty()
                && let Err(e) = crate::nocode::audit_trail::record_fk_cascade_in_tx(&mut *tx, &cascade_snapshots, &audit_ctx).await
            {
                let _ = tx.rollback().await;
                return Err(e);
            }

            if is_fk_ok {
                let env = crate::nocode::computed::Env { state, claims, audit: &audit_ctx };
                let rolled_up = match crate::nocode::computed::roll_up(&env, &mut *tx, table_schema, &[&old_record]).await {
                    Ok(routes) => routes,
                    Err(e) => {
                        let _ = tx.rollback().await;
                        return Err(e);
                    }
                };

                // POST-PROCESS
                if table_schema.del.post_process.contains("SQL:") && let Err(err) = crate::database::state::execute_sql_formula_with_txstore(&mut *tx, table_schema.del.post_process.clone(), &body, route, claims).await {
                    let _ = tx.rollback().await;
                    return Err(format!("Error in post-process: {}", err));
                }

                // Execute Action Triggers for on_delete
                let mut effects = crate::nocode::trigger_engine::TriggerEffects::default();
                if !table_schema.action_triggers.is_empty() {
                    let empty_new = serde_json::Map::new();
                    let env = crate::nocode::trigger_engine::RouteEnv::new(state, table_schema, auth_token, 0);
                    let trigger_ctx = crate::nocode::trigger_engine::TriggerContext {
                        parent_table: &table_schema.table,
                        parent_pk: id_raw,
                        old_record: &old_record,
                        new_record: &empty_new,
                        request_body: &body,
                        actor_id: Some(actor_id),
                        claims,
                        env: Some(&env),
                    };

                    match crate::nocode::trigger_engine::execute_triggers_audited(
                        state.db_type.clone(),
                        &mut *tx,
                        table_schema,
                        &trigger_ctx,
                        "on_delete",
                        &crate::nocode::trigger_engine::TriggerAudit::from_ctx(&audit_ctx),
                    ).await {
                        Ok(executed) => {
                            for trig_name in executed {
                                crate::audit::write_audit(&crate::audit::AuditEntry {
                                    at: chrono::Local::now().to_rfc3339(),
                                    actor_id: actor_id.to_string(),
                                    action: "TRIGGER_DELETE",
                                    route: &format!("{}:{}", route, trig_name),
                                    id: Some(id_raw),
                                    ip: None,
                                });
                            }
                        }
                        Err(err) => {
                            let _ = tx.rollback().await;
                            return Err(crate::nocode::trigger_engine::wrap_error("Action trigger on_delete failed", &err));
                        }
                    }
                    effects = env.into_effects();
                }
                effects.touched_routes.extend(rolled_up);

                if let Err(e) = crate::nocode::approval::cancel(&mut *tx, table_schema, route, id_raw).await {
                    let _ = tx.rollback().await;
                    return Err(e);
                }

                if !table_schema.webhooks.is_empty() {
                    let empty = serde_json::Map::new();
                    if let Err(e) = crate::nocode::outbox::enqueue_in_tx(
                        &mut *tx, table_schema, route, "on_delete", id_raw, Some(actor_id), &empty, Some(&old_record),
                    ).await {
                        let _ = tx.rollback().await;
                        return Err(format!("Error queueing webhook: {}", e));
                    }
                }

                // CPOB structured audit trail (DELETE) committed atomically with the delete.
                if crate::nocode::audit_trail::is_enabled(table_schema)
                    && let Err(e) = crate::nocode::audit_trail::record_delete_in_tx(
                        &mut *tx,
                        table_schema,
                        route,
                        id_raw,
                        &old_record,
                        &audit_ctx,
                    )
                    .await
                {
                    let _ = tx.rollback().await;
                    return Err(format!("Error recording audit trail: {}", e));
                }

                tx.commit().await.map_err(|e| format!("Error committing transaction: {}", e))?;
                crate::database::state::invalidate_routes(state, &effects.touched_routes).await;
                Ok(())
            } else {
                let _ = tx.rollback().await;
                Err(format!("Transaction rolled back due to foreign key failures: {}", err_message))
            }
        }
        Err(err) => {
            let _ = tx.rollback().await;
            Err(format!("Error NCO-DELETE: {}", err))
        }
    }
}


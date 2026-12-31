use actix_web::{HttpResponse, web};
use chrono::Local;
use serde_json::Value;
use std::sync::Arc;

use super::web_err;
use crate::AppState;
use crate::audit::{AuditEntry, write_audit};
use crate::auth::{Claims, check_access, get_user_info_from_token};
use crate::crypt::protect_column;
use crate::database::state::DbParam;
use crate::helpers::get_client_ip;
use crate::model::{ReferenceForeignKey, TableSchema, WebResponse};
use crate::nocode::row_scope::WriteScope;
use crate::nocode::field_rules;
use crate::nocode::pk_utils::{
    bool_kind, dbparam_from_str_and_type, is_bool_type, json_value_from_str_and_type,
    json_value_from_value_and_type, validate_pk_path, dbparam_from_value_and_type,
};
use crate::nocode::repositories::data_update_repo;
use crate::storage::sql_store::InsertValue;

fn unauthorized(msg: impl Into<String>) -> HttpResponse {
    HttpResponse::Unauthorized().json(web_err(msg))
}

fn bad_request(msg: impl Into<String>) -> HttpResponse {
    HttpResponse::BadRequest().json(web_err(msg))
}

fn server_error(msg: impl Into<String>) -> HttpResponse {
    // Typed mapping: unique violation -> 409, FK -> 422, contention -> 503, SQL hidden.
    crate::error::ApiError::respond_message(&msg.into())
}

/// Status and code of a pipeline error, from its prefix or, for database errors, its kind.
fn error_response(e: String) -> HttpResponse {
    crate::error::ApiError::respond_message(&e)
}

fn rejected(msg: impl AsRef<str>) -> String {
    format!("{}{}", data_update_repo::BAD_REQUEST_PREFIX, msg.as_ref())
}

/// Validated changes of one `PUT` body, ready for the transaction.
struct PreparedUpdate {
    patch_fields: serde_json::Map<String, Value>,
    fk_checks: Vec<(String, String, String, String, String)>,
    detail_fk_checks: Vec<(String, String, String, String, String)>,
    details: Vec<data_update_repo::PreparedDetailUpdateBatch>,
}

/// Validate `body` against the route's `put` rules. Pure in-memory work, like `prepare_insert`.
#[allow(clippy::collapsible_if)]
fn prepare_update(
    state: &AppState,
    table_schema: &TableSchema,
    route: &str,
    body: &Value,
    actor_id: &str,
    claims: Option<&Claims>,
) -> Result<PreparedUpdate, String> {
    // Prepare Update Fields
    let mut patch_fields = serde_json::Map::new();
    let mut fk_checks: Vec<(String, String, String, String, String)> = Vec::new();
    let mut detail_fk_checks: Vec<(String, String, String, String, String)> = Vec::new();

    if let Some(body_obj) = body.as_object() {
        for column in table_schema.put.columns.iter() {
            let is_required_marker = column.ends_with('*');
            let clean_column = if is_required_marker {
                column.trim_end_matches('*')
            } else {
                column.as_str()
            };

            // Validate required fields (treat Value::Null and whitespace-only as missing).
            if is_required_marker {
                let present = match body_obj.get(clean_column) {
                    None | Some(Value::Null) => false,
                    Some(Value::String(s)) => {
                        let t = s.trim();
                        !t.is_empty() && !t.eq_ignore_ascii_case("null")
                    }
                    Some(_) => true,
                };
                if !present {
                    return Err(rejected(format!("Missing required field: {}", clean_column)));
                }
            }

            let Some(raw_value) = body_obj.get(clean_column) else {
                continue;
            };

            // Computed in the transaction, whatever the client sends.
            if table_schema.columns.iter().any(|c| c.name == clean_column && !c.compute.is_empty()) {
                continue;
            }

            // Metadata Check (ahead of null/FK handling so col.nullable/type_data are available)
            let Some(col) = table_schema.columns.iter().find(|c| c.name == clean_column) else {
                return Err(rejected(format!(
                    "Unknown column '{}' for route '{}'",
                    clean_column, route
                )));
            };

            // Explicit JSON null: clear a nullable column, reject on NOT NULL.
            // (Empty strings from form posts keep the old "skip" behaviour below.)
            if raw_value.is_null() {
                if !col.nullable {
                    return Err(rejected(format!(
                        "Field '{}' cannot be null (column is NOT NULL)",
                        clean_column
                    )));
                }
                patch_fields.insert(clean_column.to_string(), Value::Null);
                continue;
            }

            // Typed string extraction.
            let str_value: String = match raw_value {
                Value::String(s) => s.trim().to_string(),
                v => v.to_string().trim().to_string(),
            };
            let str_value = crate::nocode::pk_utils::mysql_temporal_text(&str_value, &col.type_data, matches!(state.db_type, crate::model::DbType::Mysql));

            if str_value.is_empty() {
                continue;
            }

            // Declarative column rules (enum/pattern/min/max/length/email/url).
            if let Err(e) = field_rules::validate_field_message(col, raw_value) {
                return Err(rejected(e));
            }

            // Boolean columns: bind a real boolean (bool/boolean) or 0/1 (bit/tinyint(1)).
            if is_bool_type(&col.type_data) {
                let dbparam = dbparam_from_value_and_type(raw_value, &col.type_data);
                if matches!(dbparam, DbParam::Str(_)) {
                    return Err(rejected(format!(
                        "Invalid field '{}': must be a boolean (true/false, 1/0, yes/no)",
                        clean_column
                    )));
                }
                patch_fields.insert(
                    clean_column.to_string(),
                    json_value_from_value_and_type(raw_value, &col.type_data),
                );
                continue;
            }

            // Collect FK Checks
            for fk in table_schema.foreign_keys.iter() {
                if fk.column == clean_column {
                    fk_checks.push((
                        clean_column.to_string(),
                        fk.reference_table.clone(),
                        fk.reference_column.clone(),
                        str_value.clone(),
                        col.type_data.clone(),
                    ));
                }
            }

            // Encrypt
            let value_for_db = if col.encrypt {
                protect_column(&state.encrypt_key, &table_schema.table, clean_column, &str_value)?
            } else {
                str_value.clone()
            };

            // Type-aware binding via shared helpers.
            let json_val = json_value_from_str_and_type(&value_for_db, &col.type_data);
            patch_fields.insert(clean_column.to_string(), json_val);
        }
    }

    let prepared_details = prepare_detail_updates(state, table_schema, body, actor_id, claims, &mut detail_fk_checks)?;

    // Add updated_at/by
    let updated_by_type = table_schema
        .columns
        .iter()
        .find(|c| c.name == "updated_by_id")
        .map(|c| c.type_data.clone())
        .unwrap_or_else(|| "int".to_string());
    patch_fields.insert(
        "updated_by_id".to_string(),
        json_value_from_str_and_type(actor_id, &updated_by_type),
    );

    Ok(PreparedUpdate { patch_fields, fk_checks, detail_fk_checks, details: prepared_details })
}

/// The `details[]` of `body`, and theirs, as changes to the stored lines.
#[allow(clippy::collapsible_if)]
fn prepare_detail_updates(
    state: &AppState,
    table_schema: &TableSchema,
    body: &Value,
    actor_id: &str,
    claims: Option<&Claims>,
    detail_fk_checks: &mut Vec<(String, String, String, String, String)>,
) -> Result<Vec<data_update_repo::PreparedDetailUpdateBatch>, String> {
    let mut prepared_details: Vec<data_update_repo::PreparedDetailUpdateBatch> = Vec::new();
    let skip_columns: std::collections::HashSet<&str> = [
        "created_at", "created_by_id", "updated_at", "updated_by_id", "deleted_at", "deleted_by_id",
    ].iter().copied().collect();

    for detail in &table_schema.details {
        if detail.field.is_empty() || detail.target_table.is_empty() {
            continue;
        }

        if let Some(items_val) = body.get(&detail.field) {
            let items_arr = match items_val {
                Value::Array(arr) => arr,
                Value::Null => continue,
                _ => return Err(rejected(format!("Field '{}' must be an array of objects", detail.field))),
            };

            if let Some(detail_schema) = crate::registry::schema_of_table(&detail.target_table) {
                let detail_schema = detail_schema.as_ref();
                let strategy = data_update_repo::DetailUpdateStrategy::from_opt(
                    detail.update_strategy.as_deref(),
                );
                let delete_missing = detail.delete_missing.unwrap_or(true);

                let pk_column = detail_schema
                    .primary_key
                    .columns
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "id".to_string());
                let pk_col_def = detail_schema.columns.iter().find(|c| c.name == pk_column);
                let pk_type_data = pk_col_def
                    .map(|c| c.type_data.clone())
                    .unwrap_or_else(|| "int".to_string());
                let pk_auto_increment = pk_col_def
                    .map(|c| c.auto_increment)
                    .unwrap_or(false);

                let has_created_at = detail_schema.columns.iter().any(|c| c.name == "created_at");
                let created_by_col = detail_schema.columns.iter().find(|c| c.name == "created_by_id");
                let has_updated_at = detail_schema.columns.iter().any(|c| c.name == "updated_at");
                let updated_by_col = detail_schema.columns.iter().find(|c| c.name == "updated_by_id");
                let has_deleted_at = detail_schema.columns.iter().any(|c| c.name == "deleted_at");
                let deleted_by_col = detail_schema.columns.iter().find(|c| c.name == "deleted_by_id");
                let has_deleted_by_id = deleted_by_col.is_some();
                let deleted_by_type = deleted_by_col
                    .map(|c| c.type_data.clone())
                    .unwrap_or_else(|| "int".to_string());

                let effective_type_delete = if !detail_schema.del.type_delete.is_empty() {
                    detail_schema.del.type_delete.as_str()
                } else if !table_schema.del.type_delete.is_empty() {
                    table_schema.del.type_delete.as_str()
                } else {
                    "hard"
                };
                let use_soft_delete =
                    effective_type_delete.eq_ignore_ascii_case("soft") && has_deleted_at;

                let detail_whitelist: std::collections::HashSet<&str> = detail
                    .columns
                    .iter()
                    .map(|s| s.trim().trim_end_matches('*'))
                    .filter(|s| !s.is_empty())
                    .collect();

                let detail_post_cols: std::collections::HashSet<&str> = detail_schema
                    .post
                    .columns
                    .iter()
                    .map(|s| s.trim_end_matches('*'))
                    .collect();

                let detail_put_cols: std::collections::HashSet<&str> = detail_schema
                    .put
                    .columns
                    .iter()
                    .map(|s| s.trim_end_matches('*'))
                    .collect();

                let mut detail_insert_cols: Vec<String> = detail_schema
                    .columns
                    .iter()
                    .filter(|c| {
                        !c.auto_increment
                            && !skip_columns.contains(c.name.as_str())
                            && (!c.compute.is_empty()
                                || (detail_post_cols.is_empty() || detail_post_cols.contains(c.name.as_str()))
                                    && (detail_whitelist.is_empty() || detail_whitelist.contains(c.name.as_str())))
                    })
                    .map(|c| c.name.clone())
                    .collect();

                if !detail_insert_cols.contains(&detail.foreign_key_column) {
                    detail_insert_cols.insert(0, detail.foreign_key_column.clone());
                }
                if has_created_at && !detail_insert_cols.contains(&"created_at".to_string()) {
                    detail_insert_cols.push("created_at".to_string());
                }
                if created_by_col.is_some() && !detail_insert_cols.contains(&"created_by_id".to_string()) {
                    detail_insert_cols.push("created_by_id".to_string());
                }

                let detail_updatable_cols: Vec<String> = detail_schema
                    .columns
                    .iter()
                    .filter(|c| {
                        !c.auto_increment
                            && c.name != pk_column
                            && c.name != detail.foreign_key_column
                            && !skip_columns.contains(c.name.as_str())
                            && (if !detail_put_cols.is_empty() {
                                detail_put_cols.contains(c.name.as_str())
                            } else if !detail_post_cols.is_empty() {
                                detail_post_cols.contains(c.name.as_str())
                            } else {
                                true
                            })
                            && (detail_whitelist.is_empty() || detail_whitelist.contains(c.name.as_str()))
                    })
                    .map(|c| c.name.clone())
                    .collect();

                let fk_index = detail_insert_cols
                    .iter()
                    .position(|c| c == &detail.foreign_key_column)
                    .unwrap_or(0);

                let fk_col_def = detail_schema
                    .columns
                    .iter()
                    .find(|c| c.name == detail.foreign_key_column);
                let fk_type_data = fk_col_def
                    .map(|c| c.type_data.clone())
                    .unwrap_or_else(|| "int".to_string());

                let mut insert_rows: Vec<Vec<InsertValue>> = Vec::new();
                let mut insert_children = Vec::new();
                let mut update_items: Vec<data_update_repo::PreparedDetailUpdateItem> = Vec::new();
                let mut seen_update_pks: std::collections::HashSet<String> =
                    std::collections::HashSet::new();

                for (idx, item) in items_arr.iter().enumerate() {
                    let Some(item_obj) = item.as_object() else {
                        return Err(rejected(format!("Detail item #{} in '{}' must be an object", idx + 1, detail.field)));
                    };
                    let computed_item;
                    let item_obj = if crate::nocode::computed::needs_values(detail_schema) {
                        let mut line = item_obj.clone();
                        let empty = serde_json::Map::new();
                        crate::nocode::computed::new_lines(detail_schema, &mut line, body.as_object().unwrap_or(&empty), claims);
                        computed_item = line;
                        &computed_item
                    } else {
                        item_obj
                    };
                    if let Err(e) = field_rules::validate_body(&detail_schema.columns, item_obj) {
                        return Err(rejected(format!("Item #{} in '{}': {}", idx + 1, detail.field, e)));
                    }

                    // Extract PK if upsert strategy is active and item supplies a non-empty PK
                    let upsert_pk_opt = if strategy == data_update_repo::DetailUpdateStrategy::Upsert {
                        item_obj.get(&pk_column).and_then(|v| match v {
                            Value::Null => None,
                            Value::String(s) => {
                                let t = s.trim();
                                if t.is_empty() { None } else { Some(t.to_string()) }
                            }
                            Value::Number(n) => Some(n.to_string()),
                            other => {
                                let s = other.to_string();
                                if s.is_empty() { None } else { Some(s) }
                            }
                        })
                    } else {
                        None
                    };

                    // Helper closure to build a full INSERT row for this item
                    let at_item = |e: String| {
                        let text = e.strip_prefix(data_update_repo::BAD_REQUEST_PREFIX).unwrap_or(&e);
                        rejected(format!("Item #{} in '{}': {}", idx + 1, detail.field, text))
                    };
                    let build_insert_row = |fk_checks: &mut Vec<(String, String, String, String, String)>| -> Result<Vec<InsertValue>, String> {
                        let mut row_values: Vec<InsertValue> = Vec::with_capacity(detail_insert_cols.len());
                        for col_name in &detail_insert_cols {
                            if col_name == &detail.foreign_key_column {
                                row_values.push(InsertValue::Param(DbParam::Null));
                                continue;
                            }
                            if col_name == "created_at" {
                                row_values.push(InsertValue::Raw(state.query_converter.datetime_now.clone()));
                                continue;
                            }
                            if col_name == "created_by_id" {
                                let td = created_by_col.map(|c| c.type_data.as_str()).unwrap_or("int");
                                row_values.push(InsertValue::Param(dbparam_from_str_and_type(actor_id, td)));
                                continue;
                            }

                            let col_def_opt = detail_schema.columns.iter().find(|c| &c.name == col_name);
                            let raw_val = item_obj.get(col_name);
                            let str_val = match raw_val {
                                None | Some(Value::Null) => String::new(),
                                Some(Value::String(s)) => s.trim().to_string(),
                                Some(v) => v.to_string().trim().to_string(),
                            };
                            let str_val = crate::nocode::pk_utils::mysql_temporal_text(&str_val, col_def_opt.map(|c| c.type_data.as_str()).unwrap_or(""), matches!(state.db_type, crate::model::DbType::Mysql));

                            if !str_val.is_empty() {
                                for fk in &detail_schema.foreign_keys {
                                    if &fk.column == col_name {
                                        let td = col_def_opt.map(|c| c.type_data.clone()).unwrap_or_else(|| "text".to_string());
                                        fk_checks.push((col_name.clone(), fk.reference_table.clone(), fk.reference_column.clone(), str_val.clone(), td));
                                    }
                                }
                            }

                            let encrypt_col = col_def_opt.map(|c| c.encrypt).unwrap_or(false);
                            let value_for_db = if encrypt_col {
                                protect_column(&state.encrypt_key, &detail_schema.table, col_name, &str_val)?
                            } else {
                                str_val.clone()
                            };

                            let type_lower = col_def_opt.map(|c| c.type_data.to_lowercase()).unwrap_or_default();
                            let bool_col = col_def_opt.and_then(|c| bool_kind(&c.type_data));
                            let is_int = bool_col.is_none() && type_lower.contains("int");
                            let is_float = type_lower.contains("float")
                                || type_lower.contains("double")
                                || type_lower.contains("decimal")
                                || type_lower.contains("numeric")
                                || type_lower.contains("money")
                                || type_lower.contains("real");

                            if bool_col.is_some() {
                                let td = col_def_opt.map(|c| c.type_data.as_str()).unwrap_or("bool");
                                let raw = raw_val.cloned().unwrap_or(Value::Null);
                                let param = if str_val.is_empty() { DbParam::Null } else { dbparam_from_value_and_type(&raw, td) };
                                if matches!(param, DbParam::Str(_)) {
                                    return Err(format!(
                                        "Item #{} in '{}': Invalid field '{}': must be a boolean (true/false, 1/0, yes/no)",
                                        idx + 1, detail.field, col_name
                                    ));
                                }
                                row_values.push(InsertValue::Param(param));
                            } else if is_int || is_float {
                                let param = crate::database::numeric::number_param(&value_for_db, is_int).ok_or_else(|| {
                                    format!(
                                        "Item #{} in '{}': Invalid field '{}': must be a {}",
                                        idx + 1,
                                        detail.field,
                                        col_name,
                                        if is_int { "whole number" } else { "number" }
                                    )
                                })?;
                                row_values.push(InsertValue::Param(param));
                            } else if col_def_opt.map(|c| c.nullable).unwrap_or(false)
                                && (matches!(raw_val, None | Some(Value::Null))
                                    || (str_val.is_empty() && is_temporal_type(&type_lower)))
                            {
                                // Absent key / null -> NULL (was '' for absent keys), and '' on a
                                // nullable date/time column -> NULL: MySQL strict mode rejects ''
                                // for DATE/DATETIME/TIMESTAMP/TIME (error 1292).
                                row_values.push(InsertValue::Param(DbParam::Null));
                            } else {
                                row_values.push(InsertValue::Param(DbParam::Str(value_for_db)));
                            }
                        }
                        Ok(row_values)
                    };

                    if let Some(pk_raw) = upsert_pk_opt {
                        if !seen_update_pks.insert(pk_raw.clone()) {
                            return Err(rejected(format!(
                                "Duplicate detail {} '{}' in '{}'",
                                pk_column, pk_raw, detail.field
                            )));
                        }

                        let mut set_fields: Vec<(String, InsertValue)> = Vec::new();
                        for col_name in &detail_updatable_cols {
                            let Some(raw_val) = item_obj.get(col_name) else {
                                continue;
                            };
                            let Some(col_def) = detail_schema.columns.iter().find(|c| &c.name == col_name) else {
                                continue;
                            };

                            if raw_val.is_null() {
                                if !col_def.nullable {
                                    return Err(rejected(format!(
                                        "Item #{} in '{}': Field '{}' cannot be null (column is NOT NULL)",
                                        idx + 1, detail.field, col_name
                                    )));
                                }
                                set_fields.push((col_name.clone(), InsertValue::Param(DbParam::Null)));
                                continue;
                            }

                            let str_val = match raw_val {
                                Value::String(s) => s.trim().to_string(),
                                v => v.to_string().trim().to_string(),
                            };
                            let str_val = crate::nocode::pk_utils::mysql_temporal_text(&str_val, &col_def.type_data, matches!(state.db_type, crate::model::DbType::Mysql));

                            if !str_val.is_empty() {
                                for fk in &detail_schema.foreign_keys {
                                    if &fk.column == col_name {
                                        detail_fk_checks.push((
                                            col_name.clone(),
                                            fk.reference_table.clone(),
                                            fk.reference_column.clone(),
                                            str_val.clone(),
                                            col_def.type_data.clone(),
                                        ));
                                    }
                                }
                            }

                            if is_bool_type(&col_def.type_data) {
                                let param = dbparam_from_value_and_type(raw_val, &col_def.type_data);
                                if matches!(param, DbParam::Str(_)) {
                                    return Err(rejected(format!(
                                        "Item #{} in '{}': Invalid field '{}': must be a boolean (true/false, 1/0, yes/no)",
                                        idx + 1, detail.field, col_name
                                    )));
                                }
                                set_fields.push((col_name.clone(), InsertValue::Param(param)));
                                continue;
                            }

                            let value_for_db = if col_def.encrypt {
                                protect_column(&state.encrypt_key, &detail_schema.table, col_name, &str_val)?
                            } else {
                                str_val.clone()
                            };
                            // '' on a nullable date/time or numeric column clears it (same as null).
                            let param = if value_for_db.is_empty() && crate::nocode::pk_utils::empty_binds_null(col_def) {
                                DbParam::Null
                            } else {
                                dbparam_from_str_and_type(&value_for_db, &col_def.type_data)
                            };
                            set_fields.push((col_name.clone(), InsertValue::Param(param)));
                        }

                        if !set_fields.is_empty() {
                            if has_updated_at {
                                set_fields.push((
                                    "updated_at".to_string(),
                                    InsertValue::Raw(state.query_converter.datetime_now.clone()),
                                ));
                            }
                            if let Some(upd_by) = updated_by_col {
                                set_fields.push((
                                    "updated_by_id".to_string(),
                                    InsertValue::Param(dbparam_from_str_and_type(actor_id, &upd_by.type_data)),
                                ));
                            }
                        }

                        let fallback_insert_row = if !pk_auto_increment {
                            match build_insert_row(detail_fk_checks) {
                                Ok(r) => Some(r),
                                Err(msg) => return Err(rejected(msg)),
                            }
                        } else {
                            None
                        };

                        let pk_param = dbparam_from_str_and_type(&pk_raw, &pk_type_data);
                        update_items.push(data_update_repo::PreparedDetailUpdateItem {
                            pk_raw,
                            pk_param,
                            set_fields,
                            fallback_insert_row,
                            children: match detail_schema.details.is_empty() {
                                true => Vec::new(),
                                false => {
                                    let line = Value::Object(item_obj.clone());
                                    prepare_detail_updates(state, detail_schema, &line, actor_id, claims, detail_fk_checks).map_err(at_item)?
                                }
                            },
                        });
                    } else {
                        match build_insert_row(detail_fk_checks) {
                            Ok(r) => insert_rows.push(r),
                            Err(msg) => return Err(rejected(msg)),
                        }
                        if !detail_schema.details.is_empty() {
                            let line = Value::Object(item_obj.clone());
                            let actor = Some(actor_id).filter(|a| !a.is_empty());
                            let below = super::data_create_service::prepare_details(state, detail_schema, &line, actor, detail_fk_checks);
                            insert_children.push(below.map_err(|e| at_item(e.message))?);
                        }
                    }
                }

                prepared_details.push(data_update_repo::PreparedDetailUpdateBatch {
                    field: detail.field.clone(),
                    target_table: detail.target_table.clone(),
                    foreign_key_column: detail.foreign_key_column.clone(),
                    parent_key_column: detail.parent_key_column.clone(),
                    fk_type_data,
                    pk_column,
                    pk_type_data,
                    pk_auto_increment,
                    strategy,
                    delete_missing,
                    use_soft_delete,
                    has_deleted_at,
                    has_deleted_by_id,
                    deleted_by_type,
                    insert_columns: detail_insert_cols,
                    fk_index,
                    insert_rows,
                    insert_children,
                    update_items,
                });
            }
        }
    }

    Ok(prepared_details)
}

/// An update made on behalf of a trigger (`update_via_route`).
pub struct RouteUpdate<'a> {
    pub route: &'a str,
    pub id: &'a str,
    /// Apply the caller's `rules.json` access, `allowed_fields` and transition rights; otherwise
    /// the update runs with role `system`.
    pub as_caller: bool,
    /// The approver whose answer moves the record (`nocode::approval`).
    pub decision: Option<data_update_repo::TransitionCaller<'a>>,
    pub actor_id: Option<&'a str>,
    pub claims: Option<&'a Claims>,
    pub auth_token: Option<&'a str>,
    pub audit_ctx: crate::nocode::audit_trail::AuditContext<'a>,
    pub depth: usize,
}

/// Same rules as `PUT /<route>/{id}`, inside a transaction the caller owns (and rolls back on
/// `Err`). The returned record is the stored row.
pub async fn update_route_in_tx(
    state: &AppState,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    table_schema: &TableSchema,
    body: Value,
    update: RouteUpdate<'_>,
) -> Result<data_update_repo::UpdateOutcome, String> {
    let route = update.route;
    if !table_schema.primary_key.columns.is_empty() {
        validate_pk_path(update.id, table_schema.primary_key.columns.len()).map_err(rejected)?;
    }
    let mut caller = update.decision.unwrap_or(data_update_repo::TransitionCaller {
        role: Some(crate::nocode::scheduler::SYSTEM_ROLE),
        reason: update.audit_ctx.reason,
        ..Default::default()
    });
    if update.as_caller {
        if !table_schema.put.enable_method {
            return Err(format!("Forbidden: PUT is disabled for '{}'", route));
        }
        if !state.is_anonymous(route, "PUT") {
            let claims =
                update.claims.ok_or_else(|| format!("Forbidden: '{}' requires an authenticated caller", route))?;
            crate::auth::check_update_access(claims, route, update.id, &body).map_err(|e| format!("Forbidden: {}", e))?;
        }
        caller.role = Some(update.claims.map_or("", |c| c.rl.as_str()));
        caller.id = update.claims.map(|c| c.id.as_str()).filter(|s| !s.is_empty());
        caller.cs = update.claims.map(|c| c.cs.as_str()).filter(|s| !s.is_empty());
    }
    let prepared = prepare_update(state, table_schema, route, &body, update.actor_id.unwrap_or(""), update.claims)?;
    let mut outcome = data_update_repo::update_in_tx(
        state,
        &mut *tx,
        table_schema,
        data_update_repo::UpdateRequest {
            api_checked: false,
            route,
            id_raw: update.id,
            patch_fields: prepared.patch_fields,
            fk_checks: prepared.fk_checks,
            detail_fk_checks: prepared.detail_fk_checks,
            details: prepared.details,
            body: &body,
            auth_token: update.auth_token,
            actor_id: update.actor_id,
            claims: update.claims,
            transition_caller: caller,
            audit_ctx: update.audit_ctx,
            depth: update.depth,
            scope: match update.as_caller {
                true => WriteScope::of(state, table_schema, update.claims, &[(&format!("/{}/{}", route, update.id), "PUT")]),
                false => WriteScope::default(),
            },
        },
    )
    .await?;
    let (pk_where, params) = crate::nocode::pk_utils::pk_where_clause(table_schema, update.id);
    let sql = crate::database::state::rehydrate_placeholders(
        &format!("SELECT * FROM {} WHERE {}", table_schema.table, pk_where),
        state.db_type.as_str(),
    );
    let rows = tx.raw_sql(&sql, params).await.map_err(|e| format!("Error reading updated record: {}", e))?;
    if let Some(Value::Object(row)) = rows.into_iter().next() {
        outcome.data.extend(row);
    }
    Ok(outcome)
}

#[allow(clippy::too_many_arguments, clippy::collapsible_if)]
pub async fn process_update_request(
    state: &web::Data<AppState>,
    parameters: &web::Query<Value>,
    route: &str,
    table_schema: &Arc<TableSchema>,
    _ref_fks: &Arc<Vec<ReferenceForeignKey>>,
    mut body: Value,
    path: web::Path<String>,
    req: &actix_web::HttpRequest,
) -> HttpResponse {
    let id_raw = path.into_inner();

    // Auth Check — single mutable `claims` so the id propagates out of the if-block.
    let mut claims = Claims::default();
    let auth_required = !state.is_anonymous(route, req.method().as_str());

    let actor_id_opt: Option<String> = if auth_required {
        claims = match get_user_info_from_token(req, state.clone()) {
            Ok(c) => c,
            Err(_) => return unauthorized("Invalid token"),
        };
        if let Err(e) = check_access(&claims, req) {
            return unauthorized(format!("Unauthorized: {}", e));
        }
        // rules.json `allowed_fields`: reject keys this role may not write (before any injection).
        if let Err(e) = crate::auth::enforce_allowed_fields(&claims, req, &mut body) {
            return HttpResponse::Forbidden().json(web_err(format!("Forbidden: {}", e)));
        }
        Some(claims.id.clone())
    } else {
        claims.id = "0".to_string();
        Some("0".to_string())
    };

    if let Err(e) = crate::files::check_body(state, route, table_schema, &body).await {
        return error_response(e);
    }

    // Optimistic locking: `If-Match: <version>` (or body.version) must equal the
    // row's current `version` column, when the entity has one.
    if let Some(v) = crate::nocode::audit_trail::extract_if_match(req)
        && let Some(map) = body.as_object_mut()
    {
        map.insert("__expected_version__".to_string(), Value::String(v));
    }

    // Queue Handling
    let isqueue = parameters
        .as_object()
        .and_then(|m| m.get("isqueue"))
        .map(|v| v.as_bool().unwrap_or(false) || v.as_str() == Some("true"))
        .unwrap_or(false);

    if state.write_queue_enabled && isqueue {
        if auth_required {
            if let Some(map) = body.as_object_mut() {
                map.insert("__actor_id__".into(), serde_json::json!(claims.id));
            }
        }

        // CPOB: reject a missing `X-Change-Reason` now (400) instead of letting the
        // queued job dead-letter after the client already received 202.
        if let Err(e) = crate::nocode::audit_trail::precheck_reason_for_queue(
            state,
            table_schema,
            &id_raw,
            &body,
            crate::nocode::audit_trail::extract_change_reason(req).as_deref(),
        )
        .await
        {
            return bad_request(&e);
        }

        let fwd_headers = crate::nocode::audit_trail::forwarded_headers(req);

        let job = crate::nocode::consumer::WriteJob {
            route: route.to_string(),
            op: if req.method() == actix_web::http::Method::PATCH {
                crate::nocode::consumer::WriteOpKind::Patch { id: id_raw }
            } else {
                crate::nocode::consumer::WriteOpKind::Put { id: id_raw }
            },
            body,
            headers: fwd_headers,
            enqueued_at: chrono::Utc::now().to_rfc3339(),
            actor_id: actor_id_opt,
            claims: if auth_required { Some(claims.clone()) } else { None },
        };

        // Acknowledge only after the job is durably in Redis (see create service).
        return match crate::nocode::consumer::enqueue_job(&job).await {
            Ok(_) => HttpResponse::Accepted().json(WebResponse {
                success: true,
                message: "Enqueued".to_string(),
                total_data: 0,
                data: Value::Null,
            }),
            Err(e) => server_error(format!("Queue error: {}", e)),
        };
    }

    // Schema Check
    if table_schema.table.is_empty() {
        return HttpResponse::FailedDependency()
            .json(web_err(format!("Entity {} not found", route)));
    }

    // Validate composite PK shape (only meaningful when the schema declares PK columns).
    if !table_schema.primary_key.columns.is_empty()
        && let Err(e) = validate_pk_path(&id_raw, table_schema.primary_key.columns.len())
    {
        return bad_request(e);
    }

    let prepared = match prepare_update(state, table_schema, route, &body, &claims.id, auth_required.then_some(&claims)) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };

    // Extract Authorization header to forward to API validation
    let auth_token = req
        .headers()
        .get("Authorization")
        .and_then(|h| h.to_str().ok())
        .map(|s| s.to_string());

    let change_reason = crate::nocode::audit_trail::extract_change_reason(req);
    let request_id = crate::nocode::audit_trail::extract_request_id(req);
    let action_method = req.method().as_str();
    let actor_custom = if auth_required && !claims.cs.is_empty() {
        Some(claims.cs.as_str())
    } else {
        None
    };
    let audit_ctx = crate::nocode::audit_trail::AuditContext {
        action: action_method,
        actor_id: actor_id_opt.as_deref().unwrap_or("0"),
        actor_custom,
        reason: change_reason.as_deref(),
        request_id: request_id.as_deref(),
    };

    let raw_sig_token = crate::nocode::audit_trail::extract_signature_token(req);
    let verified_sig_claims = match raw_sig_token.as_deref() {
        Some(tok) => match crate::auth::verify_signature_token(tok) {
            Ok(sig) => Ok(Some(sig)),
            Err(reason) => Err(reason),
        },
        None => Ok(None),
    };
    let sig_header = match &verified_sig_claims {
        Ok(Some(sig)) => data_update_repo::SignatureHeader::Valid(sig),
        Ok(None) => data_update_repo::SignatureHeader::Missing,
        Err(reason) => data_update_repo::SignatureHeader::Invalid(reason),
    };

    let transition_caller = data_update_repo::TransitionCaller {
        role: Some(claims.rl.as_str()),
        id: if auth_required && !claims.id.is_empty() {
            Some(claims.id.as_str())
        } else {
            None
        },
        cs: actor_custom,
        signature: sig_header,
        reason: change_reason.as_deref(),
        approved: false,
    };

    // Call Repository
    let update = data_update_repo::UpdateRequest {
        api_checked: false,
        route,
        id_raw: &id_raw,
        patch_fields: prepared.patch_fields,
        fk_checks: prepared.fk_checks,
        detail_fk_checks: prepared.detail_fk_checks,
        details: prepared.details,
        body: &body,
        auth_token: auth_token.as_deref(),
        actor_id: actor_id_opt.as_deref(),
        claims: if auth_required { Some(&claims) } else { None },
        transition_caller,
        audit_ctx,
        depth: 0,
        scope: WriteScope::of(state, table_schema, auth_required.then_some(&claims), &[(req.path(), req.method().as_str())]),
    };
    match data_update_repo::perform_update(state, table_schema, update).await {
        Ok(outcome) => {
            crate::database::state::invalidate_routes(state, &outcome.touched_routes).await;
            let mut updated_data = outcome.data;
            // Invalidate cached GET pages (L1 + L2) in O(1) via the route version.
            crate::database::state::invalidate_record(state, route, "update", &id_raw).await;
            for line_route in crate::registry::line_routes(table_schema).iter().filter(|r| *r != route) {
                crate::database::state::invalidate_route(state, line_route).await;
            }

            if auth_required {
                let ip_opt = get_client_ip(req);
                write_audit(&AuditEntry {
                    at: Local::now().to_rfc3339(),
                    actor_id: claims.id.clone(),
                    action: action_method,
                    route,
                    id: Some(&id_raw),
                    ip: Some(ip_opt.as_str()),
                });
            }

            updated_data.entry("id").or_insert_with(|| Value::String(id_raw.clone()));

            HttpResponse::Ok().json(WebResponse {
                success: true,
                message: "Data updated successfully".to_string(),
                total_data: 1,
                data: Value::Object(updated_data),
            })
        }
        Err(e) => error_response(e),
    }
}

/// DATE / DATETIME / TIMESTAMP / TIME column types (lower-cased `type_data`).
fn is_temporal_type(type_lower: &str) -> bool {
    type_lower.starts_with("date") || type_lower.starts_with("time") || type_lower.contains("timestamp")
}

#[cfg(test)]
mod temporal_type_tests {
    use super::is_temporal_type;

    #[test]
    fn detects_date_time_columns() {
        for t in ["date", "datetime", "datetime(6)", "timestamp", "time"] {
            assert!(is_temporal_type(t), "{t}");
        }
        for t in ["varchar(20)", "int", "text", "decimal(15,4)"] {
            assert!(!is_temporal_type(t), "{t}");
        }
    }
}

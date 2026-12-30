use crate::AppState;
use crate::auth::{check_access, get_user_info_from_token};
use crate::helpers::{find_column_match, get_client_ip};
use crate::model::{Column, TableSchema, WebResponse};
use actix_web::web;
use serde_json::Value;
use std::sync::Arc;
// use crate::log::log_output;
use super::web_err as err;
use crate::crypt::protect_column;
use crate::database::state::DbParam;
use crate::nocode::field_rules;
use crate::nocode::pk_utils::{bool_kind, parse_bool_value, BoolKind};
use crate::nocode::repositories::data_create_repo;
use crate::storage::sql_store::InsertValue;
use chrono::Local;
use std::collections::HashSet;

// Build (InsertValue, json) pair for the actor id, respecting the audit column type.
fn audit_actor_value(col: &Column, actor_id: &str) -> (InsertValue, Value) {
    let t = col.type_data.to_lowercase();
    if t.contains("int") {
        if let Ok(n) = actor_id.parse::<i64>() {
            return (InsertValue::Param(DbParam::I64(n)), serde_json::json!(n));
        }
    } else if (t.contains("float") || t.contains("decimal"))
        && let Ok(f) = actor_id.parse::<f64>()
    {
        return (InsertValue::Param(DbParam::F64(f)), serde_json::json!(f));
    }
    (
        InsertValue::Param(DbParam::Str(actor_id.to_string())),
        Value::String(actor_id.to_string()),
    )
}

/// A column must be supplied on POST only when nothing else can fill it: NOT NULL, no
/// `default`, not auto-increment, no generator `function`. Explicit `*` markers in
/// `post.columns` are handled by the caller and always win.
fn column_is_mandatory(col: &Column) -> bool {
    !col.nullable && col.default.is_none() && !col.auto_increment && col.function.is_empty()
}

/// Presence check used for required fields: absent, JSON null, "" and "null" count as missing.
fn value_is_present(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => false,
        Some(Value::String(s)) => {
            let t = s.trim();
            !t.is_empty() && !t.eq_ignore_ascii_case("null")
        }
        Some(_) => true,
    }
}

/// Headers of a queued create. It always has an `Idempotency-Key`: a job delivered twice (worker
/// died after its commit) must not create two records.
pub(super) fn queued_create_headers(req: &actix_web::HttpRequest) -> Vec<(String, String)> {
    let mut headers = crate::nocode::audit_trail::forwarded_headers(req);
    let name = crate::nocode::idempotency::HEADER;
    if !headers.iter().any(|(k, _)| k == name) {
        headers.push((name.to_string(), format!("job-{}", crate::auth::new_jti())));
    }
    headers
}

/// Fields the caller may write through `req` (import): what its own rule allows, narrowed by the
/// rule of `POST /<route>` when the caller has one.
pub(super) fn create_access_fields(claims: &crate::auth::Claims, route: &str, req: &actix_web::HttpRequest) -> Option<Vec<String>> {
    crate::auth::intersect_fields(
        crate::auth::allowed_fields_for(claims, req),
        crate::auth::allowed_fields_at(claims, &format!("/{}", route), "POST"),
    )
}

/// `state_machine.initial` enforcement for one record about to be created.
///
/// Opt-in: does nothing when the entity has no `state_machine` or no `initial`.
/// Otherwise the status field is filled with `initial` when absent / null / empty,
/// and any other value is rejected, so a record can only enter the workflow at its
/// first state and must then pass every transition guard (`roles`, `actor_column`,
/// `not_same_as`). The error message contains "Invalid" so it maps to HTTP 400.
pub fn enforce_initial_state(
    table_schema: &TableSchema,
    record: &mut serde_json::Map<String, Value>,
) -> Result<(), String> {
    let Some(sm) = &table_schema.state_machine else { return Ok(()) };
    let Some(initial) = sm.initial.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    let given = match record.get(&sm.field) {
        None | Some(Value::Null) => None,
        // "" and "null" count as absent, same as `value_is_present` (CSV/XLSX cells).
        Some(Value::String(s)) => {
            Some(s.trim().to_string()).filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("null"))
        }
        Some(v) => Some(v.to_string()),
    };
    match given {
        None => {
            record.insert(sm.field.clone(), Value::String(initial.to_string()));
            Ok(())
        }
        Some(v) if v == initial => Ok(()),
        Some(v) => Err(format!(
            "Invalid initial state on '{}': new records must start in '{}' (got '{}')",
            sm.field, initial, v
        )),
    }
}

/// Bind a boolean-like column (`bool`/`boolean` -> Bool, `bit`/`tinyint(1)` -> 0/1).
fn bind_bool(col: &Column, raw: &Value, kind: BoolKind) -> Result<(InsertValue, Value), WebResponse> {
    let Some(b) = parse_bool_value(raw) else {
        return Err(err(format!(
            "Invalid field '{}': must be a boolean (true/false, 1/0, yes/no)",
            col.name
        )));
    };
    Ok(match kind {
        BoolKind::Native => (InsertValue::Param(DbParam::Bool(b)), Value::Bool(b)),
        BoolKind::Int01 => (
            InsertValue::Param(DbParam::I64(b as i64)),
            serde_json::json!(b as i64),
        ),
    })
}

#[allow(clippy::collapsible_if)]
pub async fn process_insert_request(
    state: &web::Data<AppState>,
    parameters: &web::Query<Value>,
    route: &str,
    table_schema: &Arc<TableSchema>,
    mut body: Value,
    req: &actix_web::HttpRequest,
) -> Result<WebResponse, WebResponse> {
    // 1. Auth Check (Early)
    let mut actor_id_opt: Option<String> = None;
    let mut claims_opt: Option<crate::auth::Claims> = None;

    if !state.is_anonymous(route, "POST") {
        let claims =
            get_user_info_from_token(req, state.clone()).map_err(|_| err("Invalid token"))?;
        check_access(&claims, req).map_err(|e| err(format!("Unauthorized: {}", e)))?;
        // rules.json `allowed_fields`: reject keys this role may not write (before any injection).
        crate::auth::enforce_allowed_fields(&claims, req, &mut body)
            .map_err(|e| err(format!("Forbidden: {}", e)))?;
        actor_id_opt = Some(claims.id.clone());
        claims_opt = Some(claims);
    }

    // 1b. state_machine.initial: a new record must start in the initial state
    //     (checked before queueing so a rejected job never enters the queue).
    if let Some(map) = body.as_object_mut() {
        enforce_initial_state(table_schema, map).map_err(err)?;
    }

    crate::files::check_body(state, route, table_schema, &body).await.map_err(err)?;

    // A column that decides who sees the record is set for the caller.
    let scope = crate::nocode::row_scope::WriteScope::of(state, table_schema, claims_opt.as_ref(), &[(req.path(), "POST")]);
    scope.fill(&mut body);

    // 2. Handle Write Queue
    let isqueue = parameters
        .as_object()
        .and_then(|map| map.get("isqueue"))
        .map(|v| *v == Value::Bool(true) || *v == Value::String("true".to_string()))
        .unwrap_or(false);

    if state.write_queue_enabled && isqueue {
        // Add created_by_id if needed for queue
        if let Some(actor_id) = &actor_id_opt {
            if let Some(col) = table_schema
                .columns
                .iter()
                .find(|c| c.name == "created_by_id")
            {
                if let Some(map) = body.as_object_mut() {
                    let (_, json_val) = audit_actor_value(col, actor_id);
                    map.insert("created_by_id".into(), json_val);
                }
            }
        }

        let job = crate::nocode::consumer::WriteJob {
            route: route.to_string(),
            op: crate::nocode::consumer::WriteOpKind::Post,
            body,
            headers: queued_create_headers(req),
            enqueued_at: chrono::Utc::now().to_rfc3339(),
            actor_id: actor_id_opt.clone(),
            claims: claims_opt.clone(),
        };

        // Acknowledge only after the job is durably in Redis. The old "fast ack"
        // replied before LPUSH, so an enqueue failure silently lost the write.
        return match crate::nocode::consumer::enqueue_job(&job).await {
            Ok(_) => Ok(WebResponse {
                success: true,
                message: "Enqueued".to_string(),
                total_data: 0,
                data: Value::Null,
            }),
            Err(e) => Err(err(format!("Queue error: {}", e))),
        };
    }

    let once = crate::nocode::idempotency::IdemKey::from_request(req, route, actor_id_opt.as_deref(), &body).map_err(err)?;
    let prepared = prepare_insert(state, table_schema, route, &mut body, actor_id_opt.as_deref(), claims_opt.as_ref())?;

    // 7. Execute Repository
    let auth_token = req
        .headers()
        .get("Authorization")
        .and_then(|h| h.to_str().ok())
        .map(|s| s.to_string());

    let change_reason = crate::nocode::audit_trail::extract_change_reason(req);
    let request_id = crate::nocode::audit_trail::extract_request_id(req);
    let actor_custom = claims_opt
        .as_ref()
        .map(|c| c.cs.as_str())
        .filter(|s| !s.is_empty());
    let audit_ctx = crate::nocode::audit_trail::AuditContext {
        action: "POST",
        actor_id: actor_id_opt.as_deref().unwrap_or("0"),
        actor_custom,
        reason: change_reason.as_deref(),
        request_id: request_id.as_deref(),
    };

    let insert_req = data_create_repo::InsertRequest {
        route,
        auth_token: auth_token.as_deref(),
        claims: claims_opt.as_ref(),
        audit_ctx,
        depth: 0,
        scope,
    };

    // A `columns[].function` id is MAX(id)+1 read inside the transaction; on MySQL (REPEATABLE READ,
    // non-locking read) two concurrent creates can compute the same number and the loser fails on the
    // primary key. Retry with a fresh transaction (re-reading MAX) instead of answering 409.
    let generated_id = !prepared.generated.is_empty();
    let mut attempt = 0u32;
    let insert_result = loop {
        attempt += 1;
        let r = data_create_repo::perform_insert(state, table_schema, &body, prepared.clone(), &insert_req, once.as_ref()).await;
        match &r {
            Err(e) if attempt < 8
                && ((generated_id && is_generated_id_collision(e, &table_schema.table)) || is_retryable_tx_failure(e)) =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(5 * attempt as u64)).await;
                continue;
            }
            _ => break r,
        }
    };
    match insert_result
    {
        Ok(outcome) => {
            // Invalidate cached GET pages (L1 + L2) in O(1) via the route version.
            let new_id = outcome.data.get("id").map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_string)).unwrap_or_default();
            crate::database::state::invalidate_record(state, route, "create", &new_id).await;
            crate::database::state::invalidate_routes(state, &outcome.touched_routes).await;

            // Audit Log
            if let Some(actor) = &actor_id_opt {
                let ip_opt = get_client_ip(req);

                crate::audit::write_audit(&crate::audit::AuditEntry {
                    at: Local::now().to_rfc3339(),
                    actor_id: actor.clone(),
                    action: "POST",
                    route,
                    id: None,
                    ip: Some(ip_opt.as_str()),
                });
            }

            Ok(WebResponse {
                success: true,
                message: "Data inserted successfully".to_string(),
                total_data: 1,
                data: Value::Object(outcome.data),
            })
        }
        Err(e) => Err(err(e)),
    }
}

/// Validate `body` against the route's `post` rules and turn it into bound column values, FK checks
/// and detail batches. Pure in-memory work: nothing here touches the database.
#[allow(clippy::collapsible_if)]
pub(super) fn prepare_insert(
    state: &AppState,
    table_schema: &TableSchema,
    route: &str,
    body: &mut Value,
    actor_id: Option<&str>,
    claims: Option<&crate::auth::Claims>,
) -> Result<data_create_repo::PreparedInsert, WebResponse> {
    // 3. Validate Table Existence
    if table_schema.table.is_empty() {
        return Err(err(format!(
            "Entity {} on folder config/{}.json not found",
            route, route
        )));
    }

    // Computed columns replace whatever the client sent for them.
    if let Some(map) = body.as_object_mut() {
        crate::nocode::computed::on_create(table_schema, map, claims).map_err(err)?;
    }

    // Pre-compute the cleaned post.columns names once (strip trailing '*').
    let post_column_names: HashSet<&str> = table_schema
        .post
        .columns
        .iter()
        .map(|s| s.split_once('=').map_or(s.trim_end_matches('*'), |(name, _)| name))
        .collect();
    // `column=<sql formula>` entries keep their formula here.
    let post_columns_vec: Vec<&str> = table_schema.post.columns.iter().map(String::as_str).collect();

    // 4. Validate Required Fields
    for post_col in &table_schema.post.columns {
        // Check if column is marked as required with *
        let is_required_marker = post_col.ends_with('*');
        let clean_col_name = if is_required_marker {
            post_col.trim_end_matches('*')
        } else {
            post_col.as_str()
        };

        let Some(col_def) = table_schema
            .columns
            .iter()
            .find(|c| c.name == clean_col_name)
        else {
            continue;
        };

        // get data type
        let data_type = col_def.type_data.to_ascii_lowercase();
        let is_datetime = data_type.contains("datetime")
            || data_type.contains("timestamp")
            || data_type.contains("date");

        // convert empty datetime -> null
        if is_datetime {
            if let Some(value) = body.get_mut(clean_col_name) {
                if let Some(s) = value.as_str() {
                    if s.trim().is_empty() || s.trim().eq_ignore_ascii_case("null") {
                        *value = Value::Null;
                    }
                }
            }
        }
        // Mandatory when marked with `*`, or when the DB cannot fill it itself
        // (NOT NULL without default / auto_increment / generator function).
        let is_mandatory = is_required_marker || column_is_mandatory(col_def);

        if is_mandatory && !value_is_present(body.get(clean_col_name)) {
            return Err(err(format!("Missing required field: {}", clean_col_name)));
        }
    }

    // 4b. Declarative column rules (enum/pattern/min/max/length/email/url) on provided fields.
    if let Some(body_obj) = body.as_object() {
        field_rules::validate_body(&table_schema.columns, body_obj).map_err(err)?;
    }

    // 5. Prepare Logic (Filter Columns, Encrypt, Build Insert Lists)
    let mut filtered_columns: Vec<&Column> = table_schema
        .columns
        .iter()
        .filter(|col| {
            !col.auto_increment
                && !MAINTAINED_COLUMNS.contains(&col.name.as_str())
                && (post_column_names.contains(col.name.as_str()) || !col.compute.is_empty())
        })
        .collect();

    // explicit id check
    if let Some(col) = table_schema
        .columns
        .iter()
        .find(|c| c.name == "id" && !c.auto_increment)
    {
        if !post_column_names.contains("id") {
            filtered_columns.push(col);
        }
    }

    // Filled inside the transaction, whatever the client sent.
    let generated: Vec<String> =
        table_schema.columns.iter().filter(|c| !c.function.is_empty() && !c.auto_increment).map(|c| c.name.clone()).collect();

    // Params collecting
    let mut fk_checks: Vec<(String, String, String, String, String)> =
        Vec::with_capacity(filtered_columns.len());
    let mut insert_fields: Vec<(String, InsertValue)> =
        Vec::with_capacity(filtered_columns.len() + 3);
    let mut doc_map = serde_json::Map::with_capacity(filtered_columns.len() + 3);

    // Loop through filtered columns to prepare header data
    for col in filtered_columns.iter() {
        let mut isformula = false;
        let (exists, matched_string) = find_column_match(&post_columns_vec, &col.name);

        if exists && col.name != "id" {
            let string_formula = matched_string.unwrap_or("").to_string();
            if string_formula.contains('=') {
                isformula = true;
                let rhs = string_formula.split_once('=').map_or("", |(_, rhs)| rhs);
                let (frag, params) = build_formula_value_service(rhs, body);
                insert_fields.push((
                    col.name.clone(),
                    InsertValue::RawWithParams { sql: frag, params },
                ));
            }
        }

        // Skip if handled as formula, or generated via function (handled in repo).
        if isformula || generated.contains(&col.name) {
            continue;
        }

        let raw_value = body.get(&col.name);

        // Absent from the body (or explicit null on a NOT NULL column that has a default):
        // leave the column out of the INSERT so the DB default applies. Required
        // columns were already enforced in step 4, so nothing mandatory is skipped here.
        let Some(raw_value_ref) = raw_value else {
            continue;
        };
        if raw_value_ref.is_null() && !col.nullable && col.default.is_some() {
            continue;
        }

        let type_lower = col.type_data.to_lowercase();
        let is_datetime = type_lower.contains("datetime")
            || type_lower.contains("timestamp")
            || type_lower.contains("date");
        let is_bool = bool_kind(&col.type_data);
        let is_int = is_bool.is_none() && type_lower.contains("int");
        let is_float = type_lower.contains("float")
            || type_lower.contains("double")
            || type_lower.contains("decimal")
            || type_lower.contains("numeric")
            || type_lower.contains("money")
            || type_lower.contains("real");

        // Typed string extraction (avoids "null" leaking from Value::Null via to_string()).
        let str_value: String = match raw_value {
            None | Some(Value::Null) => String::new(),
            Some(Value::String(s)) => s.trim().to_string(),
            Some(v) => v.to_string().trim().to_string(),
        };
        let str_value = crate::nocode::pk_utils::mysql_temporal_text(&str_value, &col.type_data, matches!(state.db_type, crate::model::DbType::Mysql));

        // Boolean columns: JSON true/false (or "yes"/"1"/...) bind as a real boolean / 0|1.
        if let Some(kind) = is_bool {
            if str_value.is_empty() {
                doc_map.insert(col.name.clone(), Value::Null);
                insert_fields.push((col.name.clone(), InsertValue::Param(DbParam::Null)));
                continue;
            }
            let (param, json_val) = bind_bool(col, raw_value_ref, kind)?;
            doc_map.insert(col.name.clone(), json_val);
            insert_fields.push((col.name.clone(), param));
            continue;
        }

        // Datetime null/empty -> bind NULL.
        if is_datetime && (str_value.is_empty() || str_value.eq_ignore_ascii_case("null")) {
            doc_map.insert(col.name.clone(), Value::Null);
            insert_fields.push((col.name.clone(), InsertValue::Param(DbParam::Null)));
            continue;
        }

        // FK Checks (only when we have a real value).
        if !str_value.is_empty() {
            for fk in table_schema.foreign_keys.iter() {
                if fk.column == col.name {
                    fk_checks.push((
                        col.name.clone(),
                        fk.reference_table.clone(),
                        fk.reference_column.clone(),
                        str_value.clone(),
                        col.type_data.clone(),
                    ));
                }
            }
        }

        // Encrypt (after FK check uses plaintext).
        let value_for_db =
            if col.encrypt {
                protect_column(&state.encrypt_key, &table_schema.table, &col.name, &str_value).map_err(err)?
            } else {
                str_value.clone()
            };

        // Bind based on column type.
        if is_int {
            if let Ok(n) = value_for_db.parse::<i64>() {
                doc_map.insert(col.name.clone(), serde_json::json!(n));
                insert_fields.push((col.name.clone(), InsertValue::Param(DbParam::I64(n))));
            } else if value_for_db.is_empty() && col.nullable {
                doc_map.insert(col.name.clone(), Value::Null);
                insert_fields.push((col.name.clone(), InsertValue::Param(DbParam::Null)));
            } else {
                doc_map.insert(
                    col.name.clone(),
                    raw_value.cloned().unwrap_or(Value::String(String::new())),
                );
                insert_fields.push((
                    col.name.clone(),
                    InsertValue::Param(DbParam::Str(value_for_db)),
                ));
            }
        } else if is_float {
            if let Some(f) = value_for_db.parse::<f64>().ok().filter(|_| crate::database::numeric::fits_f64(&value_for_db)) {
                doc_map.insert(col.name.clone(), serde_json::json!(f));
                insert_fields.push((col.name.clone(), InsertValue::Param(DbParam::F64(f))));
            } else if value_for_db.is_empty() && col.nullable {
                doc_map.insert(col.name.clone(), Value::Null);
                insert_fields.push((col.name.clone(), InsertValue::Param(DbParam::Null)));
            } else {
                doc_map.insert(
                    col.name.clone(),
                    raw_value.cloned().unwrap_or(Value::String(String::new())),
                );
                insert_fields.push((
                    col.name.clone(),
                    InsertValue::Param(DbParam::Str(value_for_db)),
                ));
            }
        } else {
            doc_map.insert(
                col.name.clone(),
                raw_value.cloned().unwrap_or(Value::String(String::new())),
            );
            insert_fields.push((
                col.name.clone(),
                InsertValue::Param(DbParam::Str(value_for_db)),
            ));
        }
    }

    // Inject created_by_id when actor is known and the column exists on the table.
    if let Some(actor_id) = actor_id {
        if let Some(col) = table_schema
            .columns
            .iter()
            .find(|c| c.name == "created_by_id")
        {
            if !doc_map.contains_key("created_by_id") {
                let (insert_val, json_val) = audit_actor_value(col, actor_id);
                doc_map.insert("created_by_id".into(), json_val);
                insert_fields.push(("created_by_id".into(), insert_val));
            }
        }
    }

    // The same for the time, unless the database fills it in.
    if let Some(col) = table_schema.columns.iter().find(|c| c.name == "created_at")
        && col.default.is_none()
        && is_temporal_type(&col.type_data.to_ascii_lowercase())
        && !insert_fields.iter().any(|(name, _)| name == "created_at")
    {
        insert_fields.push(("created_at".into(), InsertValue::Raw(state.query_converter.datetime_now.clone())));
    }

    // 6. Detail lines, before the transaction starts.
    let prepared_details = prepare_details(state, table_schema, body, actor_id, &mut fk_checks)?;

    Ok(data_create_repo::PreparedInsert {
        insert_fields,
        doc_map,
        fk_checks,
        generated,
        details: prepared_details,
    })
}

/// Columns the server fills by itself.
const MAINTAINED_COLUMNS: [&str; 6] =
    ["created_at", "created_by_id", "updated_at", "updated_by_id", "deleted_at", "deleted_by_id"];

/// The `details[]` of `body`, and theirs, as rows to insert once the id of `body` is known.
#[allow(clippy::collapsible_if)]
pub(super) fn prepare_details(
    state: &AppState,
    table_schema: &TableSchema,
    body: &Value,
    actor_id: Option<&str>,
    fk_checks: &mut Vec<(String, String, String, String, String)>,
) -> Result<Vec<data_create_repo::PreparedDetailBatch>, WebResponse> {
    let mut prepared_details: Vec<data_create_repo::PreparedDetailBatch> = Vec::new();

    for detail in &table_schema.details {
        if detail.field.is_empty() || detail.target_table.is_empty() {
            continue;
        }

        if let Some(items_val) = body.get(&detail.field) {
            let items_arr = match items_val {
                Value::Array(arr) => arr,
                Value::Null => continue,
                _ => return Err(err(format!("Field '{}' must be an array of objects", detail.field))),
            };

            if let Some(detail_schema) = crate::registry::schema_of_table(&detail.target_table) {
                let detail_post_cols: HashSet<&str> = detail_schema
                    .post
                    .columns
                    .iter()
                    .map(|s| s.trim_end_matches('*'))
                    .collect();

                let listed = |name: &str| {
                    let mut names = detail.columns.iter().map(|s| s.trim().trim_end_matches('*')).filter(|s| !s.is_empty()).peekable();
                    names.peek().is_none() || names.any(|n| n == name)
                };
                let mut detail_insert_cols: Vec<String> = detail_schema
                    .columns
                    .iter()
                    .filter(|c| {
                        let name = c.name.as_str();
                        !c.auto_increment
                            && !MAINTAINED_COLUMNS.contains(&name)
                            && (!c.compute.is_empty() || (detail_post_cols.is_empty() || detail_post_cols.contains(name)) && listed(name))
                    })
                    .map(|c| c.name.clone())
                    .collect();

                let has_created_at = detail_schema.columns.iter().any(|c| c.name == "created_at");
                let created_by_col = detail_schema.columns.iter().find(|c| c.name == "created_by_id");

                if !detail_insert_cols.contains(&detail.foreign_key_column) {
                    detail_insert_cols.insert(0, detail.foreign_key_column.clone());
                }
                if has_created_at && !detail_insert_cols.contains(&"created_at".to_string()) {
                    detail_insert_cols.push("created_at".to_string());
                }
                if created_by_col.is_some()
                    && actor_id.is_some()
                    && !detail_insert_cols.contains(&"created_by_id".to_string())
                {
                    detail_insert_cols.push("created_by_id".to_string());
                }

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

                let mut detail_rows: Vec<Vec<InsertValue>> = Vec::with_capacity(items_arr.len());
                let mut detail_response_items: Vec<serde_json::Map<String, Value>> =
                    Vec::with_capacity(items_arr.len());
                let mut children = Vec::new();

                for (idx, item) in items_arr.iter().enumerate() {
                    let item_obj = item.as_object().ok_or_else(|| {
                        err(format!(
                            "Detail item #{} in '{}' must be a JSON object",
                            idx + 1,
                            detail.field
                        ))
                    })?;

                    // Validate detail item required fields
                    for post_col in &detail_schema.post.columns {
                        let is_required_marker = post_col.ends_with('*');
                        let clean_col_name = if is_required_marker {
                            post_col.trim_end_matches('*')
                        } else {
                            post_col.as_str()
                        };

                        if clean_col_name == detail.foreign_key_column {
                            continue; // FK is injected by backend
                        }

                        let Some(col_def) = detail_schema
                            .columns
                            .iter()
                            .find(|c| c.name == clean_col_name)
                        else {
                            continue;
                        };

                        let is_mandatory = is_required_marker
                            || (!col_def.nullable && !col_def.auto_increment);

                        if is_mandatory && !value_is_present(item_obj.get(clean_col_name)) {
                            return Err(err(format!(
                                "Item #{}: Missing required field '{}' in detail '{}'",
                                idx + 1,
                                clean_col_name,
                                detail.field
                            )));
                        }
                    }

                    // Declarative column rules on the detail item's provided fields.
                    if let Err(e) = field_rules::validate_body(&detail_schema.columns, item_obj) {
                        return Err(err(format!("Item #{} in '{}': {}", idx + 1, detail.field, e)));
                    }

                    let mut row_values: Vec<InsertValue> =
                        Vec::with_capacity(detail_insert_cols.len());
                    let mut item_resp_map =
                        serde_json::Map::with_capacity(detail_insert_cols.len());

                    for col_name in &detail_insert_cols {
                        if col_name == &detail.foreign_key_column {
                            row_values.push(InsertValue::Param(DbParam::Null));
                            continue;
                        }
                        if col_name == "created_at" {
                            row_values.push(InsertValue::Raw(state.query_converter.datetime_now.clone()));
                            continue;
                        }
                        if col_name == "created_by_id"
                            && let (Some(col_def), Some(actor_id)) = (created_by_col, actor_id)
                        {
                            let (insert_val, json_val) = audit_actor_value(col_def, actor_id);
                            item_resp_map.insert(col_name.clone(), json_val);
                            row_values.push(insert_val);
                            continue;
                        }

                        let col_def_opt = detail_schema
                            .columns
                            .iter()
                            .find(|c| &c.name == col_name);

                        let raw_val = item_obj.get(col_name);
                        let str_val = match raw_val {
                            None | Some(Value::Null) => String::new(),
                            Some(Value::String(s)) => s.trim().to_string(),
                            Some(v) => v.to_string().trim().to_string(),
                        };
                        let str_val = crate::nocode::pk_utils::mysql_temporal_text(&str_val, col_def_opt.map(|c| c.type_data.as_str()).unwrap_or(""), matches!(state.db_type, crate::model::DbType::Mysql));

                        // FK Check for detail item
                        if !str_val.is_empty() {
                            for fk in &detail_schema.foreign_keys {
                                if &fk.column == col_name {
                                    let td = col_def_opt
                                        .map(|c| c.type_data.clone())
                                        .unwrap_or_else(|| "text".to_string());
                                    fk_checks.push((
                                        col_name.clone(),
                                        fk.reference_table.clone(),
                                        fk.reference_column.clone(),
                                        str_val.clone(),
                                        td,
                                    ));
                                }
                            }
                        }

                        let encrypt_col = col_def_opt.map(|c| c.encrypt).unwrap_or(false);
                        let value_for_db = if encrypt_col {
                            protect_column(&state.encrypt_key, &detail_schema.table, col_name, &str_val).map_err(err)?
                        } else {
                            str_val.clone()
                        };

                        let type_lower = col_def_opt
                            .map(|c| c.type_data.to_lowercase())
                            .unwrap_or_default();
                        let bool_col = col_def_opt.and_then(|c| bool_kind(&c.type_data));
                        let is_int = bool_col.is_none() && type_lower.contains("int");
                        let is_float = type_lower.contains("float")
                            || type_lower.contains("double")
                            || type_lower.contains("decimal")
                            || type_lower.contains("numeric")
                            || type_lower.contains("money")
                            || type_lower.contains("real");

                        if let (Some(col_def), Some(kind)) = (col_def_opt, bool_col) {
                            match raw_val {
                                Some(rv) if !str_val.is_empty() => {
                                    let (param, json_val) = bind_bool(col_def, rv, kind)?;
                                    item_resp_map.insert(col_name.clone(), json_val);
                                    row_values.push(param);
                                }
                                _ => {
                                    item_resp_map.insert(col_name.clone(), Value::Null);
                                    row_values.push(InsertValue::Param(DbParam::Null));
                                }
                            }
                        } else if is_int || is_float {
                            let param = crate::database::numeric::number_param(&value_for_db, is_int).ok_or_else(|| {
                                err(format!(
                                    "Item #{} in '{}': Invalid field '{}': must be a {}",
                                    idx + 1,
                                    detail.field,
                                    col_name,
                                    if is_int { "whole number" } else { "number" }
                                ))
                            })?;
                            item_resp_map.insert(
                                col_name.clone(),
                                match &param {
                                    DbParam::I64(n) => serde_json::json!(n),
                                    DbParam::F64(f) => serde_json::json!(f),
                                    _ => raw_val.cloned().unwrap_or(Value::Null),
                                },
                            );
                            row_values.push(InsertValue::Param(param));
                        } else if col_def_opt.map(|c| c.nullable).unwrap_or(false)
                            && (matches!(raw_val, None | Some(Value::Null))
                                || (str_val.is_empty() && is_temporal_type(&type_lower)))
                        {
                            // Same rule as the PATCH path (FR-15): an absent/null key on a nullable
                            // column, or '' on a nullable date/time column, binds NULL. MySQL strict
                            // mode rejects '' for DATE/DATETIME/TIMESTAMP/TIME (error 1292).
                            item_resp_map.insert(col_name.clone(), Value::Null);
                            row_values.push(InsertValue::Param(DbParam::Null));
                        } else {
                            item_resp_map.insert(
                                col_name.clone(),
                                raw_val.cloned().unwrap_or(Value::String(String::new())),
                            );
                            row_values.push(InsertValue::Param(DbParam::Str(value_for_db)));
                        }
                    }

                    if !detail_schema.details.is_empty() {
                        let below = prepare_details(state, &detail_schema, item, actor_id, fk_checks)
                            .map_err(|e| err(format!("Item #{} in '{}': {}", idx + 1, detail.field, e.message)))?;
                        children.push(below);
                    }
                    detail_rows.push(row_values);
                    detail_response_items.push(item_resp_map);
                }

                prepared_details.push(data_create_repo::PreparedDetailBatch {
                    field: detail.field.clone(),
                    target_table: detail.target_table.clone(),
                    foreign_key_column: detail.foreign_key_column.clone(),
                    fk_type_data,
                    columns: detail_insert_cols,
                    fk_index,
                    rows: detail_rows,
                    children,
                    response_items: detail_response_items,
                });
            }
        }
    }

    Ok(prepared_details)
}

/// A record created on behalf of a trigger (`create_via_route`).
pub struct RouteCreate<'a> {
    pub route: &'a str,
    /// Apply the caller's `rules.json` access and `allowed_fields` for `POST /<route>`.
    pub as_caller: bool,
    pub actor_id: Option<&'a str>,
    pub request: data_create_repo::InsertRequest<'a>,
}

/// Same rules as `POST /<route>`, inside a transaction the caller owns (and rolls back on `Err`).
/// The returned record is the stored row, so DB defaults and columns stamped by the route's own
/// `on_create` triggers are visible.
pub async fn create_in_tx(
    state: &AppState,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    table_schema: &TableSchema,
    mut body: Value,
    create: &RouteCreate<'_>,
) -> Result<data_create_repo::InsertOutcome, String> {
    let route = create.route;
    if create.as_caller {
        if !table_schema.post.enable_method {
            return Err(format!("Forbidden: POST is disabled for '{}'", route));
        }
        if !state.is_anonymous(route, "POST") {
            let claims = create
                .request
                .claims
                .ok_or_else(|| format!("Forbidden: '{}' requires an authenticated caller", route))?;
            crate::auth::check_create_access(claims, route, &body).map_err(|e| format!("Forbidden: {}", e))?;
        }
    }
    if let Some(map) = body.as_object_mut() {
        enforce_initial_state(table_schema, map)?;
    }
    create.request.scope.fill(&mut body);
    let prepared = prepare_insert(state, table_schema, route, &mut body, create.actor_id, create.request.claims).map_err(|e| e.message)?;
    let mut outcome = data_create_repo::insert_in_tx(state, &mut *tx, table_schema, &body, prepared, &create.request).await?;

    let Some(id) = outcome.data.get("id").filter(|v| !v.is_null()).cloned() else { return Ok(outcome) };
    let id_type = table_schema.columns.iter().find(|c| c.name == "id").map(|c| c.type_data.as_str()).unwrap_or("");
    let sql = crate::database::state::rehydrate_placeholders(
        &format!("SELECT * FROM {} WHERE id = ?", table_schema.table),
        state.db_type.as_str(),
    );
    let rows = tx
        .raw_sql(&sql, vec![crate::nocode::pk_utils::dbparam_from_value_and_type(&id, id_type)])
        .await
        .map_err(|e| format!("Error reading created record: {}", e))?;
    if let Some(Value::Object(row)) = rows.into_iter().next() {
        // Encrypted columns keep the plaintext, as in the POST response.
        let encrypted = |k: &str| table_schema.columns.iter().any(|c| c.encrypt && c.name == k);
        outcome.data.extend(row.into_iter().filter(|(k, _)| !encrypted(k)));
    }
    Ok(outcome)
}

// Validation helper (duplicated from repo/helper logic because it needs body access)
fn build_formula_value_service(raw: &str, body: &Value) -> (String, Vec<DbParam>) {
    let mut sql = raw.to_string();
    let mut params: Vec<DbParam> = Vec::new();
    // In order of appearance, one occurrence at a time: the n-th `?` is the n-th parameter.
    for expr in crate::helpers::extract_expressions(raw) {
        let needle = format!("{{{}}}", expr);
        let replacement = if expr.contains('[') {
            crate::database::state::convert_to_sql(&expr)
        } else if let Some(field) = expr.strip_prefix("request.") {
            let val = match body.get(field) {
                None | Some(Value::Null) => String::new(),
                Some(Value::String(s)) => s.clone(),
                Some(v) => v.to_string(),
            };
            params.push(if let Ok(n) = val.parse::<i64>() {
                DbParam::I64(n)
            } else if let Ok(f) = val.parse::<f64>() {
                DbParam::F64(f)
            } else {
                DbParam::Str(val)
            });
            "?".to_string()
        } else {
            String::new()
        };
        sql = sql.replacen(&needle, &replacement, 1);
    }
    (sql, params)
}

/// DATE / DATETIME / TIMESTAMP / TIME column types (lower-cased `type_data`).
fn is_temporal_type(type_lower: &str) -> bool {
    type_lower.starts_with("date") || type_lower.starts_with("time") || type_lower.contains("timestamp")
}

/// Duplicate-key failure on the header table's primary key (the generated id), on any SQL dialect.
fn is_generated_id_collision(e: &str, table: &str) -> bool {
    let m = e.to_ascii_lowercase();
    let dup = m.contains("1062") || m.contains("duplicate entry") || m.contains("unique constraint")
        || m.contains("23505") || m.contains("2627");
    let pk = m.contains(&format!("'{}.primary'", table.to_ascii_lowercase())) || m.contains("for key 'primary'")
        || m.contains(&format!("{}.id", table.to_ascii_lowercase())) || m.contains("_pkey");
    dup && pk
}

/// Whole-transaction failures that are safe to retry: an InnoDB deadlock (the server already rolled the
/// transaction back) or a `{seq:}` scope whose first-use row could not be created because a concurrent
/// creator won the race inside a transaction that was then rolled back.
pub(super) fn is_retryable_tx_failure(e: &str) -> bool {
    let m = e.to_ascii_lowercase();
    m.contains("1213") || m.contains("deadlock") || m.contains("could not be initialised")
}

#[cfg(test)]
mod formula_value_tests {
    use super::{build_formula_value_service, DbParam};

    #[test]
    fn parameters_follow_the_placeholders() {
        let body = serde_json::json!({ "qty": 3, "price": 2.5, "note": "a \"b\"" });
        let (sql, params) =
            build_formula_value_service("{request.qty} * {request.price} + {request.qty} || {request.note}", &body);
        assert_eq!(sql, "? * ? + ? || ?");
        assert!(matches!(
            params.as_slice(),
            [DbParam::I64(3), DbParam::F64(p), DbParam::I64(3), DbParam::Str(n)] if *p == 2.5 && n == "a \"b\""
        ));
    }
}

#[cfg(test)]
mod initial_state_tests {
    use super::enforce_initial_state;
    use crate::model::{StateMachine, TableSchema};
    use serde_json::{json, Map, Value};

    fn schema(initial: Option<&str>) -> TableSchema {
        TableSchema {
            table: "plant_capas".into(),
            state_machine: Some(StateMachine {
                field: "status".into(),
                initial: initial.map(str::to_string),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn rec(status: Option<Value>) -> Map<String, Value> {
        let mut m = Map::new();
        m.insert("code".into(), json!("CAPA-1"));
        if let Some(s) = status {
            m.insert("status".into(), s);
        }
        m
    }

    #[test]
    fn no_initial_or_no_state_machine_is_unchanged() {
        // Opt-in: entities without `initial` keep today's behaviour.
        let mut r = rec(Some(json!("IMPLEMENTATION")));
        assert_eq!(enforce_initial_state(&schema(None), &mut r), Ok(()));
        assert_eq!(r["status"], "IMPLEMENTATION");

        let mut r = rec(None);
        assert_eq!(enforce_initial_state(&TableSchema::default(), &mut r), Ok(()));
        assert!(!r.contains_key("status"));
    }

    #[test]
    fn missing_or_empty_status_is_filled() {
        let s = schema(Some("DRAFT"));
        for v in [None, Some(Value::Null), Some(json!("")), Some(json!("  ")), Some(json!("null"))] {
            let mut r = rec(v);
            assert_eq!(enforce_initial_state(&s, &mut r), Ok(()));
            assert_eq!(r["status"], "DRAFT");
        }
    }

    #[test]
    fn initial_is_accepted_and_other_states_rejected() {
        let s = schema(Some("DRAFT"));
        let mut r = rec(Some(json!(" DRAFT ")));
        assert_eq!(enforce_initial_state(&s, &mut r), Ok(()));

        let mut r = rec(Some(json!("IMPLEMENTATION")));
        let e = enforce_initial_state(&s, &mut r).unwrap_err();
        assert!(e.starts_with("Invalid initial state on 'status'"), "{}", e);
        // Must map to HTTP 400, not 500.
        assert_eq!(crate::error::ApiError::from_message(&e).status, actix_web::http::StatusCode::BAD_REQUEST);
        // Case matters: state names are exact.
        let mut r = rec(Some(json!("draft")));
        assert!(enforce_initial_state(&s, &mut r).is_err());
    }
}

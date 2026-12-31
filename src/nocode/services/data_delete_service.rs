use actix_web::{web, HttpRequest};
use serde_json::Value;
use std::sync::Arc;
use chrono::Local;

use crate::AppState;
use crate::model::{WebResponse, TableSchema, ReferenceForeignKey};
use crate::auth::{check_access, get_user_info_from_token, Claims};
use crate::log::log_output;
use crate::helpers::get_client_ip;
use crate::audit::{write_audit, AuditEntry};
use crate::nocode::pk_utils::validate_pk_path;
use crate::nocode::repositories::data_delete_repo::{DeleteRequest, delete_in_tx, perform_delete};

pub async fn process_delete_request(
    state: web::Data<AppState>,
    parameters: web::Query<Value>,
    route: String,
    table_schema: Arc<TableSchema>,
    ref_fks: Arc<Vec<ReferenceForeignKey>>,
    id_raw: String,
    req: HttpRequest,
) -> Result<WebResponse, String> {

    // 1. Auth Check
    let mut claims = Claims::default();
    let auth_required = !state.is_anonymous(&route, "DELETE");
    if auth_required {
        claims = get_user_info_from_token(&req, state.clone())
            .map_err(|_| "Invalid token".to_string())?;

        if let Err(e) = check_access(&claims, &req) {
            return Err(format!("Unauthorized: {}", e));
        }
    }

    // 2. Queueing
    let parameters = parameters.into_inner();
    let expected_version = crate::nocode::audit_trail::extract_if_match(&req).or_else(|| match parameters.get("version") {
        Some(Value::String(v)) => Some(v.clone()),
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    });
    let isqueue = parameters
        .get("isqueue")
        .map(|v| *v == Value::Bool(true) || *v == Value::String("true".to_string()))
        .unwrap_or(false);

    if state.write_queue_enabled && isqueue {
        let t0 = std::time::Instant::now();
        // actor_id logic
        let actor_id_opt = if !state.is_anonymous(&route, "DELETE") {
             Some(claims.id.clone())
        } else {
             None
        };

        let job = crate::nocode::consumer::WriteJob {
            route: route.clone(),
            op: crate::nocode::consumer::WriteOpKind::Delete { id: id_raw.clone() },
            body: Value::Null,
            headers: {
                let mut headers = crate::nocode::audit_trail::forwarded_headers(&req);
                if let Some(v) = &expected_version && !headers.iter().any(|(k, _)| k == "if-match") {
                    headers.push(("if-match".to_string(), v.clone()));
                }
                headers
            },
            enqueued_at: Local::now().to_rfc3339(),
            actor_id: actor_id_opt.clone(),
            claims: if actor_id_opt.is_some() { Some(claims.clone()) } else { None },
        };

        // Acknowledge only after the job is durably in Redis (see create service).
        crate::nocode::consumer::enqueue_job(&job).await.map_err(|e| format!("Queue error: {}", e))?;
        log_output("QUEUE", "DELETE-HANDLER", &route, format!("queued in {} ms", t0.elapsed().as_millis()), true);
        return Ok(WebResponse {
            success: true,
            message: "Enqueued".to_string(),
            total_data: 0,
            data: Value::Null,
        });
    }

    // 3. Schema Check
    if table_schema.table.is_empty() {
        return Err(format!("Entity {} on folder config/{}.json not found", route, route));
    }

    let type_delete = table_schema.del.type_delete.clone();
    let is_soft = type_delete == "soft";

    if !table_schema.primary_key.columns.is_empty() {
        validate_pk_path(&id_raw, table_schema.primary_key.columns.len())?;
    }

    // 4. Perform Delete
    let change_reason = crate::nocode::audit_trail::extract_change_reason(&req);
    let request_id = crate::nocode::audit_trail::extract_request_id(&req);
    let actor_id_str = if claims.id.is_empty() { "0" } else { claims.id.as_str() };
    let actor_custom = if claims.cs.is_empty() { None } else { Some(claims.cs.as_str()) };
    let audit_ctx = crate::nocode::audit_trail::AuditContext {
        action: "DELETE",
        actor_id: actor_id_str,
        actor_custom,
        reason: change_reason.as_deref(),
        request_id: request_id.as_deref(),
    };
    let who = auth_required.then_some(&claims);
    let scope = crate::nocode::row_scope::Scope::of(&table_schema, who, &[(req.path(), "DELETE")]);
    let touched = perform_delete(
        &state,
        &table_schema,
        DeleteRequest {
            route: &route,
            id_raw: &id_raw,
            ref_fks: &ref_fks,
            actor_id: &claims.id,
            claims: who,
            audit_ctx: &audit_ctx,
            auth_token: req.headers().get("Authorization").and_then(|h| h.to_str().ok()),
            expected_version: expected_version.as_deref(),
            scope: scope.as_ref(),
            depth: 0,
        },
    )
    .await?;

    // 5. Invalidate cached GET pages (L1 + L2) in O(1) via the route version.
    crate::database::state::invalidate_routes(&state, &touched).await;
    crate::database::state::invalidate_record(&state, &route, "delete", &id_raw).await;

    // 6. Audit
    let ip_opt = get_client_ip(&req);
    write_audit(&AuditEntry {
        at: Local::now().to_rfc3339(),
        actor_id: claims.id.clone(),
        action: "DELETE",
        route: &route,
        id: Some(&id_raw),
        ip: Some(ip_opt.as_str()),
    });

    Ok(WebResponse {
        success: true,
        message: if is_soft { "Data soft-deleted".to_string() } else { "Data deleted".to_string() },
        total_data: 1,
        data: Value::Null,
    })
}

/// `POST /<route>/{id}/restore`: undo a soft delete.
pub async fn process_restore_request(
    state: &web::Data<AppState>,
    route: &str,
    table_schema: &TableSchema,
    id_raw: &str,
    req: &HttpRequest,
) -> Result<WebResponse, crate::error::ApiError> {
    use crate::nocode::repositories::lines;
    let mut claims = None;
    if !state.is_anonymous(route, "POST") {
        let c = get_user_info_from_token(req, state.clone()).map_err(|_| crate::error::ApiError::from_route_error("Invalid token"))?;
        check_access(&c, req).map_err(|e| crate::error::ApiError::from_route_error(&format!("Unauthorized: {}", e)))?;
        claims = Some(c);
    }
    let fail = |e: String| crate::error::ApiError::from_route_error(&e);
    lines::check_restorable(table_schema).map_err(fail)?;
    validate_pk_path(id_raw, table_schema.primary_key.columns.len().max(1)).map_err(fail)?;
    let reason = crate::nocode::audit_trail::extract_change_reason(req);
    let request_id = crate::nocode::audit_trail::extract_request_id(req);
    let actor_id = claims.as_ref().map_or("", |c| c.id.as_str());
    let audit_ctx = crate::nocode::audit_trail::AuditContext {
        action: "RESTORE",
        actor_id: if actor_id.is_empty() { "0" } else { actor_id },
        actor_custom: claims.as_ref().map(|c| c.cs.as_str()).filter(|s| !s.is_empty()),
        reason: reason.as_deref(),
        request_id: request_id.as_deref(),
    };
    // The rows a caller may restore are those they may delete.
    let record_path = format!("/{}/{}", route, id_raw);
    let scope = crate::nocode::row_scope::Scope::of(table_schema, claims.as_ref(), &[(req.path(), "POST"), (&record_path, "DELETE")]);
    let restore = lines::Restore {
        route,
        id_raw,
        actor_id,
        claims: claims.as_ref(),
        audit_ctx: &audit_ctx,
        auth_token: req.headers().get("Authorization").and_then(|h| h.to_str().ok()),
        scope: scope.as_ref(),
    };
    let (mut record, touched) = lines::restore(state, table_schema, restore).await.map_err(fail)?;
    crate::database::state::invalidate_routes(state, &touched).await;
    crate::database::state::invalidate_record(state, route, "restore", id_raw).await;
    write_audit(&AuditEntry {
        at: Local::now().to_rfc3339(),
        actor_id: actor_id.to_string(),
        action: "RESTORE",
        route,
        id: Some(id_raw),
        ip: Some(get_client_ip(req).as_str()),
    });
    // The caller reads the record under the rules of GET.
    record.retain(|k, _| k == "id" || k.eq_ignore_ascii_case("version") || table_schema.primary_key.columns.contains(k));
    Ok(WebResponse { success: true, message: "Data restored".to_string(), total_data: 1, data: Value::Object(record) })
}

/// A delete made by a trigger (`delete_via_route`) or a schedule.
pub struct RouteDelete<'a> {
    pub route: &'a str,
    pub id: &'a str,
    /// Apply the caller's `rules.json` access and row scope for `DELETE /<route>/{id}`.
    pub as_caller: bool,
    pub actor_id: Option<&'a str>,
    pub claims: Option<&'a Claims>,
    pub auth_token: Option<&'a str>,
    pub audit_ctx: crate::nocode::audit_trail::AuditContext<'a>,
    pub depth: usize,
}

/// Same rules as `DELETE /<route>/{id}`, inside a transaction the caller owns (and rolls back on
/// `Err`). Returns the other routes that changed.
pub async fn delete_route_in_tx(
    state: &AppState,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    table_schema: &TableSchema,
    delete: RouteDelete<'_>,
) -> Result<Vec<String>, String> {
    let RouteDelete { route, id, .. } = delete;
    if !table_schema.primary_key.columns.is_empty() {
        validate_pk_path(id, table_schema.primary_key.columns.len())
            .map_err(|e| format!("{}{}", crate::nocode::repositories::data_update_repo::BAD_REQUEST_PREFIX, e))?;
    }
    let mut scope = None;
    if delete.as_caller {
        if !table_schema.del.enable_method {
            return Err(format!("Forbidden: DELETE is disabled for '{}'", route));
        }
        let mut who = None;
        if !state.is_anonymous(route, "DELETE") {
            let claims = delete.claims.ok_or_else(|| format!("Forbidden: '{}' requires an authenticated caller", route))?;
            crate::auth::check_delete_access(claims, route, id).map_err(|e| format!("Forbidden: {}", e))?;
            who = Some(claims);
        }
        scope = crate::nocode::row_scope::Scope::of(table_schema, who, &[(&format!("/{}/{}", route, id), "DELETE")]);
    }
    let ref_fks = crate::registry::current().ref_foreign_keys.clone();
    delete_in_tx(
        state,
        tx,
        table_schema,
        DeleteRequest {
            route,
            id_raw: id,
            ref_fks: &ref_fks,
            actor_id: delete.actor_id.unwrap_or(""),
            claims: delete.claims,
            audit_ctx: &delete.audit_ctx,
            auth_token: delete.auth_token,
            expected_version: None,
            scope: scope.as_ref(),
            depth: delete.depth,
        },
    )
    .await
}

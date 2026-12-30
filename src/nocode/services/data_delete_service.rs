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
use crate::nocode::repositories::data_delete_repo::perform_delete_sql;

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

    let pk_values = if table_schema.primary_key.columns.is_empty() {
        vec![id_raw.clone()]
    } else {
        validate_pk_path(&id_raw, table_schema.primary_key.columns.len())?
    };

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
    perform_delete_sql(
        &state,
        &table_schema,
        &route,
        &id_raw,
        &pk_values,
        &ref_fks,
        &claims.id,
        is_soft,
        if auth_required { Some(&claims) } else { None },
        audit_ctx,
        req.headers().get("Authorization").and_then(|h| h.to_str().ok()),
        expected_version.as_deref(),
        crate::nocode::row_scope::Scope::of(&table_schema, auth_required.then_some(&claims), &[(req.path(), "DELETE")]).as_ref(),
    ).await?;

    // 5. Invalidate cached GET pages (L1 + L2) in O(1) via the route version.
    crate::database::state::invalidate_route(&state, &route).await;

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

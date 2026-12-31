//! Route registration for the Actix-web application.
//!
//! Static (core) endpoints are registered first. Entity endpoints are **not**
//! registered per entity any more: a handful of catch-all resources
//! (`/{route}`, `/{route}/{id}`, `/import/{route}`, …) resolve the entity from
//! the live [`crate::registry`] on every request, which is what makes a hot
//! reload (`POST /admin/reload`, `SIGHUP`) take effect without a restart.
//! Resource order matters: actix matches in registration order, so the static
//! resources above always win over `/{route}`.

use actix_files::Files;
use actix_multipart::Multipart;
use actix_web::http::Method;
use actix_web::web::Path;
use actix_web::{HttpRequest, HttpResponse, Responder, web};
use colored::Colorize;
use serde_json::Value;
use std::sync::Arc;

use crate::config::ISDEBUG;
use crate::core::{get_roles, login, logout, refresh_token, register, verify_password};
use crate::database::state::AppState;
use crate::log::log_output;
use crate::metrics::METRICS;
use crate::model::{TableSchema, WebResponse};
use crate::nocode::generate::create_table;
use crate::nocode::seed::seed_table;
use crate::nocode::validate::check_table_design;
use crate::registry;

// ── Logging helper ────────────────────────────────────────────────────────────

/// Emit a single `METHOD → URL` log line. No-op when `do_log` is false.
#[inline]
fn log_ep(do_log: bool, label: &str, method: &str, host: &str, port: &str, path: &str) {
    if !do_log {
        return;
    }
    log_output(
        label,
        "METHOD",
        method,
        format!("http://{}:{}/{}", host.red(), port.green(), path.purple()),
        false,
    );
}

fn json_err(status: actix_web::http::StatusCode, msg: impl Into<String>) -> HttpResponse {
    HttpResponse::build(status).json(WebResponse {
        success: false,
        message: msg.into(),
        total_data: 0,
        data: Value::Null,
    })
}

/// Resolve `route` against the live registry. `flx_users` / `flx_roles` are
/// hidden when authentication is disabled (they are not generated either).
fn resolve(state: &AppState, route: &str) -> Result<Arc<TableSchema>, Box<HttpResponse>> {
    if !state.require_auth && (route == "flx_users" || route == "flx_roles") {
        return Err(Box::new(json_err(actix_web::http::StatusCode::NOT_FOUND, format!("Route '{}' not found", route))));
    }
    registry::schema(route)
        .ok_or_else(|| Box::new(json_err(actix_web::http::StatusCode::NOT_FOUND, format!("Route '{}' not found", route))))
}

fn method_disabled(route: &str, method: &Method) -> HttpResponse {
    json_err(
        actix_web::http::StatusCode::METHOD_NOT_ALLOWED,
        format!("{} is not enabled for route '{}'", method, route),
    )
}

fn is_audit_trail_target(route: &str, schema: &TableSchema) -> bool {
    route.eq_ignore_ascii_case(crate::nocode::audit_trail::TABLE)
        || route.eq_ignore_ascii_case("audit_trail")
        || [crate::nocode::audit_trail::TABLE, crate::nocode::audit_seal::TABLE].iter().any(|t| schema.table.eq_ignore_ascii_case(t))
}

fn audit_trail_immutable_err() -> HttpResponse {
    json_err(
        actix_web::http::StatusCode::METHOD_NOT_ALLOWED,
        "Audit trail is read-only and immutable; rows cannot be created, modified, or deleted via API",
    )
}

async fn audit_trail_immutable() -> HttpResponse {
    audit_trail_immutable_err()
}

/// Read-only `GET /audit_trail?record_id.eq=…&entity.eq=…` with standard filters.
///
/// Restricted to roles in `ADMIN_ROLES` (full access) or roles listed in an
/// entity's `audit_trail.readers` (scoped to those entities only).
async fn audit_trail_get(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
) -> HttpResponse {
    let params_map = match parameters.into_inner() {
        Value::Object(map) => map,
        _ => return json_err(actix_web::http::StatusCode::BAD_REQUEST, "Invalid parameters format"),
    };

    let mut allowed_entities: Option<Vec<String>> = None;
    if state.require_auth {
        use actix_web::HttpMessage;
        let claims = match req.extensions().get::<crate::auth::Claims>().cloned() {
            Some(c) => c,
            None => match crate::auth::get_user_info_from_token(&req, state.clone()) {
                Ok(c) => c,
                Err(_) => {
                    return json_err(actix_web::http::StatusCode::UNAUTHORIZED, "Invalid token");
                }
            },
        };

        if !is_admin(&state, &req) {
            let reg = registry::current();
            let readable = crate::nocode::audit_trail::readable_entities_for_roles(
                &reg.schemas,
                &claims.get_roles(),
            );
            if readable.is_empty() {
                return json_err(
                    actix_web::http::StatusCode::FORBIDDEN,
                    "Forbidden: Admin role or audit_trail.readers role required",
                );
            }
            // If caller explicitly filters by `entity.eq` / `entity`, reject immediately
            // with 403 when that entity is outside their reader scope.
            if let Some(req_entity) = params_map
                .get("entity.eq")
                .or_else(|| params_map.get("entity"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && !readable.iter().any(|e| e.eq_ignore_ascii_case(req_entity))
            {
                return json_err(
                    actix_web::http::StatusCode::FORBIDDEN,
                    format!("Forbidden: role is not permitted to read audit trail for entity '{}'", req_entity),
                );
            }
            let param = |name: &str| {
                let v = params_map.get(&format!("{}.eq", name)).or_else(|| params_map.get(name))?;
                v.as_str().map(str::trim).filter(|s| !s.is_empty())
            };
            let scoped = crate::nocode::row_scope::audit_entities(&state, &claims, readable, param("entity"), param("record_id"));
            match scoped.await {
                Ok(entities) if entities.is_empty() => {
                    return json_err(
                        actix_web::http::StatusCode::FORBIDDEN,
                        "Forbidden: row_scope limits this caller to the audit trail of its own records; pass entity and record_id",
                    );
                }
                Ok(entities) => allowed_entities = Some(entities),
                Err(e) => return crate::error::ApiError::respond_message(&e),
            }
        }
    }

    match crate::nocode::audit_trail::query_audit_trail(
        &state,
        &params_map,
        allowed_entities.as_deref(),
    )
    .await
    {
        Ok((rows, total, next_cursor)) => {
            let mut resp = HttpResponse::Ok();
            if let Some(c) = next_cursor.as_deref() {
                resp.insert_header(("X-Next-Cursor", c.to_string()));
                resp.insert_header((
                    actix_web::http::header::LINK,
                    crate::nocode::services::data_read_service::next_page_link(
                        req.path(),
                        req.query_string(),
                        c,
                    ),
                ));
            }
            resp.json(WebResponse {
                success: true,
                message: "Data found".to_string(),
                total_data: total as i32,
                data: Value::Array(rows),
            })
        }
        Err(e) => json_err(actix_web::http::StatusCode::BAD_REQUEST, e),
    }
}

fn boxed(r: impl Responder, req: &HttpRequest) -> HttpResponse {
    r.respond_to(req).map_into_boxed_body()
}

// ── Dynamic entity handlers ───────────────────────────────────────────────────

async fn entity_get(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
    path: Path<String>,
) -> HttpResponse {
    let route = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if !schema.get.enable_method {
        return method_disabled(&route, req.method());
    }
    boxed(crate::nocode::handlers::get_handler::select(state, parameters, route, schema, None, req.clone()).await, &req)
}

async fn entity_get_one(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
    path: Path<(String, String)>,
) -> HttpResponse {
    let (route, id) = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if !schema.get.enable_method {
        return method_disabled(&route, req.method());
    }
    boxed(crate::nocode::handlers::get_handler::select(state, parameters, route, schema, Some(id), req.clone()).await, &req)
}

async fn entity_post(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
    payload: web::Payload,
    path: Path<String>,
) -> HttpResponse {
    let route = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if is_audit_trail_target(&route, &schema) {
        return audit_trail_immutable_err();
    }
    if !schema.post.enable_method {
        return method_disabled(&route, req.method());
    }
    boxed(
        crate::nocode::handlers::post_handler::insert(state, parameters, route, schema, payload, req.clone()).await,
        &req,
    )
}

async fn entity_trace(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
    path: Path<String>,
) -> HttpResponse {
    let route = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if is_audit_trail_target(&route, &schema) {
        return audit_trail_immutable_err();
    }
    if !schema.trace.enable_method {
        return method_disabled(&route, req.method());
    }
    boxed(crate::nocode::handlers::trace_handler::process(state, parameters, route, schema, req.clone()).await, &req)
}

async fn entity_patch(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
    path: Path<String>,
) -> HttpResponse {
    let route = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if is_audit_trail_target(&route, &schema) {
        return audit_trail_immutable_err();
    }
    if !schema.patch.enable_method {
        return method_disabled(&route, req.method());
    }
    boxed(crate::nocode::handlers::patch_handler::process_sp(state, parameters, route, schema, req.clone()).await, &req)
}

async fn entity_delete(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
    path: Path<(String, String)>,
) -> HttpResponse {
    let (route, id) = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if is_audit_trail_target(&route, &schema) {
        return audit_trail_immutable_err();
    }
    if !schema.del.enable_method {
        return method_disabled(&route, req.method());
    }
    let ref_fks = registry::current().ref_foreign_keys.clone();
    boxed(
        crate::nocode::handlers::delete_handler::delete(
            state, parameters, route, schema, ref_fks, Path::from(id), req.clone(),
        )
        .await,
        &req,
    )
}

async fn entity_restore(state: web::Data<AppState>, req: HttpRequest, path: Path<(String, String)>) -> HttpResponse {
    let (route, id) = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if is_audit_trail_target(&route, &schema) {
        return audit_trail_immutable_err();
    }
    if !schema.del.enable_method {
        return method_disabled(&route, req.method());
    }
    match crate::nocode::services::data_delete_service::process_restore_request(&state, &route, &schema, &id, &req).await {
        Ok(done) => HttpResponse::Ok().json(done),
        Err(e) => e.respond(),
    }
}

/// `POST /files/{route}/{column}`: a file for a record that is saved afterwards.
async fn file_upload(state: web::Data<AppState>, req: HttpRequest, path: Path<(String, String)>, mut form: Multipart) -> HttpResponse {
    use actix_web::http::StatusCode;
    use futures_util::StreamExt;
    let (route, name) = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    let Some(column) = schema.columns.iter().find(|c| c.name == name && c.file.is_some()) else {
        return json_err(StatusCode::NOT_FOUND, format!("'{}' has no file column '{}'", route, name));
    };
    let caller = caller_of(&req);
    if state.require_auth && !caller.as_ref().is_some_and(|c| crate::files::may_upload(c, &route, &name)) {
        return json_err(StatusCode::FORBIDDEN, format!("Forbidden: you may not write '{}' of '{}'", name, route));
    }
    let max = column.file.as_ref().map_or(0, |f| f.max_bytes());
    while let Some(part) = form.next().await {
        let mut part = match part {
            Ok(p) => p,
            Err(e) => return json_err(StatusCode::BAD_REQUEST, format!("Failed to parse request payload: {}", e)),
        };
        let Some(filename) = part.content_disposition().and_then(|cd| cd.get_filename()).map(str::to_string) else { continue };
        let content = match crate::helpers::read_part(&mut part, max).await {
            Ok(c) => c,
            Err(e) => return json_err(e.as_response_error().status_code(), e.to_string()),
        };
        return match crate::files::store(&state, &route, column, &filename, content, caller.as_ref().map(|c| c.id.as_str())).await {
            Ok(file) => envelope("Success", 1, file),
            Err(e) => e.respond(),
        };
    }
    json_err(StatusCode::BAD_REQUEST, "Send the file as a part of a multipart form")
}

/// `GET /{route}/{id}/files/{column}[?inline=true|?info=true]`
async fn file_download(state: web::Data<AppState>, req: HttpRequest, path: Path<(String, String, String)>, query: QueryMap) -> HttpResponse {
    use actix_web::http::header::{self, Charset, ContentDisposition, DispositionParam, DispositionType, ExtendedValue};
    let (route, id, column) = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    let caller = if state.is_anonymous(&route, "GET") { None } else { caller_of(&req) };
    if caller.is_none() && !state.is_anonymous(&route, "GET") {
        return json_err(actix_web::http::StatusCode::UNAUTHORIZED, "Invalid token");
    }
    let file = match crate::files::of_record(&state, caller.as_ref(), &route, &schema, &id, &column).await {
        Ok(f) => f,
        Err(e) => return e.respond(),
    };
    let asked = |name: &str| query.get(name).is_some_and(|v| v == "true" || v == "1");
    if asked("info") {
        return envelope("Success", 1, file.describe());
    }
    let etag = format!("\"{}\"", file.sha256);
    if req.headers().get(header::IF_NONE_MATCH).and_then(|v| v.to_str().ok()).is_some_and(|v| v.contains(&etag)) {
        return HttpResponse::NotModified().insert_header((header::ETAG, etag)).finish();
    }
    let content = match file.content().await {
        Ok(c) => c,
        Err(e) => return e.respond(),
    };
    let plain: String = file.name.chars().map(|c| if c.is_ascii() && !matches!(c, '"' | '\\') { c } else { '_' }).collect();
    let disposition = ContentDisposition {
        disposition: if asked("inline") && file.is_displayable() { DispositionType::Inline } else { DispositionType::Attachment },
        parameters: vec![
            DispositionParam::Filename(plain),
            DispositionParam::FilenameExt(ExtendedValue { charset: Charset::Ext("UTF-8".into()), language_tag: None, value: file.name.clone().into_bytes() }),
        ],
    };
    HttpResponse::Ok()
        .content_type(file.mime.clone())
        .insert_header((header::ETAG, etag))
        .insert_header((header::CACHE_CONTROL, "private, no-cache"))
        .insert_header((header::X_CONTENT_TYPE_OPTIONS, "nosniff"))
        .insert_header(disposition)
        .no_chunking(file.size)
        .streaming(content)
}

/// PUT and PATCH on `/{route}/{id}` share the update handler (PATCH = partial / status update).
async fn entity_put(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
    payload: web::Payload,
    path: Path<(String, String)>,
) -> HttpResponse {
    let (route, id) = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if is_audit_trail_target(&route, &schema) {
        return audit_trail_immutable_err();
    }
    if !schema.put.enable_method {
        return method_disabled(&route, req.method());
    }
    let ref_fks = registry::current().ref_foreign_keys.clone();
    boxed(
        crate::nocode::handlers::put_handler::update(
            state, parameters, route, schema, ref_fks, payload, Path::from(id), req.clone(),
        )
        .await,
        &req,
    )
}

async fn entity_import(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
    multipart: Multipart,
    path: Path<String>,
) -> HttpResponse {
    let route = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if is_audit_trail_target(&route, &schema) {
        return audit_trail_immutable_err();
    }
    if !schema.post.enable_method {
        return method_disabled(&route, req.method());
    }
    boxed(
        crate::nocode::handlers::import_handler::import(state, parameters, route, schema, multipart, req.clone()).await,
        &req,
    )
}

async fn entity_export_get(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
    path: Path<String>,
) -> HttpResponse {
    let route = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if !schema.get.enable_method {
        return method_disabled(&route, req.method());
    }
    boxed(
        crate::nocode::handlers::export_handler::export_get(state, parameters, route, schema, req.clone()).await,
        &req,
    )
}

async fn entity_export_post(
    state: web::Data<AppState>,
    req: HttpRequest,
    parameters: web::Query<Value>,
    multipart: Multipart,
    path: Path<String>,
) -> HttpResponse {
    let route = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if !schema.get.enable_method {
        return method_disabled(&route, req.method());
    }
    boxed(
        crate::nocode::handlers::export_handler::export_post(state, parameters, route, schema, multipart, req.clone())
            .await,
        &req,
    )
}

async fn entity_validate(state: web::Data<AppState>, req: HttpRequest, path: Path<String>) -> HttpResponse {
    let route = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    boxed(check_table_design(state, route, schema, req.clone()).await, &req)
}

async fn entity_generate_table(state: web::Data<AppState>, req: HttpRequest, path: Path<String>) -> HttpResponse {
    let route = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if !schema.auto_generate || route == "flx_users" || route == "flx_roles" {
        return json_err(
            actix_web::http::StatusCode::NOT_FOUND,
            format!("Table generation is not enabled for route '{}'", route),
        );
    }
    boxed(create_table(state, route, schema, req.clone()).await, &req)
}

async fn entity_seed(state: web::Data<AppState>, req: HttpRequest, path: Path<String>) -> HttpResponse {
    let route = path.into_inner();
    let schema = match resolve(&state, &route) { Ok(s) => s, Err(r) => return *r };
    if !schema.seed || route == "flx_users" || route == "flx_roles" {
        return json_err(
            actix_web::http::StatusCode::NOT_FOUND,
            format!("Seeding is not enabled for route '{}'", route),
        );
    }
    boxed(seed_table(state, route, schema, req.clone()).await, &req)
}

// ── Admin: hot reload ─────────────────────────────────────────────────────────

fn is_admin(state: &AppState, req: &HttpRequest) -> bool {
    use actix_web::HttpMessage;
    // Without logins nobody can prove to be an administrator: only this machine may.
    let local = || {
        let proxied = ["x-forwarded-for", "x-real-ip", "forwarded"].iter().any(|h| req.headers().contains_key(*h));
        !proxied && req.peer_addr().is_some_and(|a| a.ip().to_canonical().is_loopback())
    };
    (!state.require_auth && local()) || req.extensions().get::<crate::auth::Claims>().is_some_and(crate::auth::is_admin)
}

async fn admin_reload(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    if !is_admin(&state, &req) {
        return json_err(actix_web::http::StatusCode::FORBIDDEN, "Admin role required");
    }
    match registry::reload(&state).await {
        Ok(report) => {
            registry::announce(&state).await;
            HttpResponse::Ok().json(WebResponse {
                success: true,
                message: format!("Configuration reloaded (generation {})", report.generation),
                total_data: report.routes as i32,
                data: serde_json::to_value(report).unwrap_or(Value::Null),
            })
        }
        Err(e) => {
            log_output("ERROR", "CONFIG-RELOAD", "admin", e.clone(), true);
            json_err(actix_web::http::StatusCode::UNPROCESSABLE_ENTITY, format!("Reload rejected, previous configuration kept: {}", e))
        }
    }
}

/// `POST /admin/migrate?dry_run=false&allow_destructive=true`: compare the entity files in service
/// with the database; without `dry_run=false` nothing is changed.
async fn admin_migrate(state: web::Data<AppState>, req: HttpRequest, query: web::Query<std::collections::HashMap<String, String>>) -> HttpResponse {
    use actix_web::HttpMessage;
    if !is_admin(&state, &req) {
        return json_err(actix_web::http::StatusCode::FORBIDDEN, "Admin role required");
    }
    let flag = |name: &str| query.get(name).map(|v| matches!(v.to_ascii_lowercase().as_str(), "true" | "1" | "yes"));
    let dry_run = flag("dry_run") != Some(false);
    let actor = req.extensions().get::<crate::auth::Claims>().map(|c| c.id.clone()).unwrap_or_default();
    let schemas = registry::current().schemas.clone();
    let destructive = flag("allow_destructive") == Some(true);
    // On a task of its own: a client that hangs up does not cut a statement short.
    let run = tokio::spawn(async move {
        crate::nocode::migrate::run(&state.db, state.db_type.as_str(), &schemas, &actor, dry_run, destructive).await
    });
    match run.await.unwrap_or_else(|e| Err(e.to_string())) {
        Ok(report) => {
            let done = report.failed.is_none();
            let message = match (&report.failed, dry_run) {
                (Some((step, _)), _) => format!("Migration stopped at '{}' of '{}'", step.name, step.table),
                (None, true) => format!("{} step(s) pending", report.pending.len()),
                (None, false) => format!("{} step(s) applied, {} pending", report.applied.len(), report.pending.len()),
            };
            let total = report.applied.len() + if dry_run { report.pending.len() } else { 0 };
            let body = WebResponse { success: done, message, total_data: total as i32, data: serde_json::to_value(report).unwrap_or(Value::Null) };
            if done { HttpResponse::Ok().json(body) } else { HttpResponse::UnprocessableEntity().json(body) }
        }
        Err(e) => {
            log_output("ERROR", "MIGRATE", "admin", e.clone(), true);
            crate::error::ApiError::respond_message(&e)
        }
    }
}

async fn admin_registry(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    if !is_admin(&state, &req) {
        return json_err(actix_web::http::StatusCode::FORBIDDEN, "Admin role required");
    }
    let reg = registry::current();
    HttpResponse::Ok().json(WebResponse {
        success: true,
        message: "Live configuration".to_string(),
        total_data: reg.routes.len() as i32,
        data: serde_json::json!({
            "generation": reg.generation,
            "loaded_at": reg.loaded_at.to_rfc3339(),
            "routes": reg.routes,
            "route_publics": reg.route_publics,
            "schedules": reg.schedules.iter().map(|s| &s.name).collect::<Vec<_>>(),
        }),
    })
}

async fn admin_list_schedules(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    if !is_admin(&state, &req) {
        return json_err(actix_web::http::StatusCode::FORBIDDEN, "Admin role required");
    }
    let reg = registry::snapshot();
    let now_utc = chrono::Utc::now();
    let mut last_runs = std::collections::HashMap::new();
    for s in reg.schedules.iter() {
        match crate::nocode::scheduler::runs(&state, Some(&s.name), 1).await {
            Ok(rows) => last_runs.extend(rows.into_iter().next().map(|r| (s.name.clone(), r))),
            Err(e) => return crate::error::ApiError::respond_message(&e),
        }
    }
    let items: Vec<Value> = reg
        .schedules
        .iter()
        .map(|s| {
            let next_run = crate::nocode::scheduler::parse_timezone(&s.timezone)
                .ok()
                .and_then(|tz| {
                    crate::nocode::scheduler::CronExpr::parse(&s.cron)
                        .ok()
                        .and_then(|c| c.next_after(now_utc, &tz))
                })
                .map(|dt| dt.to_rfc3339());
            serde_json::json!({
                "name": s.name,
                "cron": s.cron,
                "timezone": s.timezone,
                "enabled": s.enabled,
                "owner_route": s.owner_route,
                "catch_up_secs": s.catch_up_secs,
                "max_rows": s.max_rows,
                "lock_ttl_secs": s.lock_ttl_secs,
                "actions_count": s.actions.len(),
                "next_run_at": next_run,
                "last_run": last_runs.get(&s.name),
            })
        })
        .collect();
    HttpResponse::Ok().json(WebResponse {
        success: true,
        message: "Configured schedules".to_string(),
        total_data: items.len() as i32,
        data: Value::Array(items),
    })
}

/// `GET /admin/schedules/{name}/runs?limit=50`: newest first.
async fn admin_schedule_runs(
    state: web::Data<AppState>,
    req: HttpRequest,
    path: Path<String>,
    query: web::Query<std::collections::HashMap<String, String>>,
) -> HttpResponse {
    if !is_admin(&state, &req) {
        return json_err(actix_web::http::StatusCode::FORBIDDEN, "Admin role required");
    }
    let limit = query.get("limit").and_then(|v| v.parse().ok()).unwrap_or(50);
    match crate::nocode::scheduler::runs(&state, Some(&path.into_inner()), limit).await {
        Ok(rows) => HttpResponse::Ok().json(WebResponse { success: true, message: "Runs".into(), total_data: rows.len() as i32, data: Value::Array(rows) }),
        Err(e) => crate::error::ApiError::respond_message(&e),
    }
}

async fn admin_run_schedule(
    state: web::Data<AppState>,
    req: HttpRequest,
    path: Path<String>,
) -> HttpResponse {
    if !is_admin(&state, &req) {
        return json_err(actix_web::http::StatusCode::FORBIDDEN, "Admin role required");
    }
    let name = path.into_inner();
    let Some(schedule) = registry::current().schedule(&name) else {
        return json_err(
            actix_web::http::StatusCode::NOT_FOUND,
            format!("Schedule '{}' not found", name),
        );
    };

    let ip = crate::helpers::get_client_ip(&req);
    let ip_opt = if ip.is_empty() { None } else { Some(ip.as_str()) };
    let actor_id = {
        use actix_web::HttpMessage;
        req.extensions()
            .get::<crate::auth::Claims>()
            .map(|c| c.id.trim().to_string())
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| crate::nocode::scheduler::SYSTEM_ROLE.to_string())
    };

    use crate::nocode::scheduler::{run_now, RunError};
    match run_now(&state, &schedule, &actor_id, ip_opt).await {
        Ok(report) => HttpResponse::Ok().json(WebResponse {
            success: report.failed_rows == 0,
            message: if report.failed_rows == 0 {
                format!("Schedule '{}' executed", name)
            } else {
                format!("Schedule '{}' completed with {} failed row(s)", name, report.failed_rows)
            },
            total_data: report.matched_rows as i32,
            data: serde_json::to_value(report).unwrap_or(Value::Null),
        }),
        Err(RunError::Busy) => json_err(
            actix_web::http::StatusCode::CONFLICT,
            format!("Schedule '{}' is already running (cron or manual); try again later", name),
        ),
        Err(RunError::Failed(e)) => {
            log_output("ERROR", "SCHEDULER", &name, e.clone(), true);
            json_err(
                actix_web::http::StatusCode::UNPROCESSABLE_ENTITY,
                format!("Schedule '{}' failed: {}", name, e),
            )
        }
    }
}

// ── Admin: outbox ─────────────────────────────────────────────────────────────

type QueryMap = web::Query<std::collections::HashMap<String, String>>;

fn outbox_failed(e: anyhow::Error) -> HttpResponse {
    crate::error::ApiError::respond_message(&format!("Error reading outbox: {}", e))
}

async fn admin_outbox_list(state: web::Data<AppState>, req: HttpRequest, query: QueryMap) -> HttpResponse {
    if !is_admin(&state, &req) {
        return json_err(actix_web::http::StatusCode::FORBIDDEN, "Admin role required");
    }
    match crate::nocode::outbox::list(&state, &query).await {
        Ok((rows, next)) => with_cursor(envelope("Success", rows.len(), Value::Array(rows)), next),
        Err(e) => outbox_failed(e),
    }
}

async fn admin_outbox_get(state: web::Data<AppState>, req: HttpRequest, path: Path<i64>) -> HttpResponse {
    if !is_admin(&state, &req) {
        return json_err(actix_web::http::StatusCode::FORBIDDEN, "Admin role required");
    }
    match crate::nocode::outbox::get(&state, path.into_inner()).await {
        Ok(Some(row)) => envelope("Success", 1, row),
        Ok(None) => json_err(actix_web::http::StatusCode::NOT_FOUND, "Delivery not found"),
        Err(e) => outbox_failed(e),
    }
}

/// `POST /admin/outbox/replay` and `POST /admin/outbox/{id}/replay`.
async fn admin_outbox_replay(state: web::Data<AppState>, req: HttpRequest, query: QueryMap) -> HttpResponse {
    if !is_admin(&state, &req) {
        return json_err(actix_web::http::StatusCode::FORBIDDEN, "Admin role required");
    }
    let id = match req.match_info().get("id").map(str::parse::<i64>) {
        None => None,
        Some(Ok(id)) => Some(id),
        Some(Err(_)) => return json_err(actix_web::http::StatusCode::NOT_FOUND, "Delivery not found"),
    };
    match crate::nocode::outbox::replay(&state, id, &query).await {
        Ok(0) if id.is_some() => json_err(actix_web::http::StatusCode::NOT_FOUND, "No finished delivery with this id"),
        Ok(n) => envelope(&format!("{} delivery(ies) queued again", n), n as usize, Value::Null),
        Err(e) => outbox_failed(e),
    }
}

async fn events_get(state: web::Data<AppState>, req: HttpRequest, query: QueryMap) -> HttpResponse {
    crate::nocode::events::open(state, caller_of(&req), query.get("entity").map_or("", String::as_str))
}

/// Add `X-Next-Cursor`, the `after` of the next page.
fn with_cursor(mut res: HttpResponse, next: Option<i64>) -> HttpResponse {
    if let Some(next) = next {
        res.headers_mut().insert(actix_web::http::header::HeaderName::from_static("x-next-cursor"), next.into());
    }
    res
}

// ── Admin: configuration ──────────────────────────────────────────────────────

fn answer_config(result: Result<Value, crate::error::ApiError>) -> HttpResponse {
    match result {
        Ok(data) => envelope("Success", 1, data),
        Err(e) => e.respond(),
    }
}

fn admin_only(state: &AppState, req: &HttpRequest) -> Result<String, Box<HttpResponse>> {
    if !is_admin(state, req) {
        return Err(json_err(actix_web::http::StatusCode::FORBIDDEN, "Admin role required").into());
    }
    Ok(caller_of(req).map(|c| c.id).unwrap_or_default())
}

async fn config_overview(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    if let Err(r) = admin_only(&state, &req) { return *r; }
    answer_config(crate::nocode::config_admin::overview(&state).await)
}

async fn config_document(state: web::Data<AppState>, req: HttpRequest, path: Path<String>) -> HttpResponse {
    if let Err(r) = admin_only(&state, &req) { return *r; }
    answer_config(crate::nocode::config_admin::document(&path))
}

async fn config_history(state: web::Data<AppState>, req: HttpRequest, query: QueryMap) -> HttpResponse {
    if let Err(r) = admin_only(&state, &req) { return *r; }
    let number = |name: &str| query.get(name).and_then(|v| v.parse::<i64>().ok());
    match crate::nocode::config_admin::history(&state, number("after"), number("limit").unwrap_or(50)).await {
        Ok((rows, next)) => with_cursor(envelope("Success", rows.len(), Value::Array(rows)), next),
        Err(e) => e.respond(),
    }
}

async fn config_change(state: web::Data<AppState>, req: HttpRequest, path: Path<i64>) -> HttpResponse {
    if let Err(r) = admin_only(&state, &req) { return *r; }
    answer_config(crate::nocode::config_admin::change(&state, path.into_inner()).await)
}

fn audit_config(req: &HttpRequest, actor: String, result: &Result<Value, crate::error::ApiError>) {
    if let Ok(done) = result && let Some(change) = done["change"].as_i64() {
        crate::audit::write_audit(&crate::audit::AuditEntry {
            at: chrono::Local::now().to_rfc3339(),
            actor_id: actor,
            action: "CONFIG",
            route: &done["documents"].to_string(),
            id: Some(&change.to_string()),
            ip: Some(crate::helpers::get_client_ip(req).as_str()),
        });
    }
}

async fn config_apply(state: web::Data<AppState>, req: HttpRequest, body: web::Json<crate::nocode::config_admin::ChangeSet>) -> HttpResponse {
    let actor = match admin_only(&state, &req) { Ok(a) => a, Err(r) => return *r };
    let result = crate::nocode::config_admin::apply(&state, body.into_inner(), &actor).await;
    audit_config(&req, actor, &result);
    answer_config(result)
}

async fn config_rollback(state: web::Data<AppState>, req: HttpRequest, body: web::Json<crate::nocode::config_admin::Rollback>) -> HttpResponse {
    let actor = match admin_only(&state, &req) { Ok(a) => a, Err(r) => return *r };
    let result = crate::nocode::config_admin::rollback(&state, body.into_inner(), &actor).await;
    audit_config(&req, actor, &result);
    answer_config(result)
}

// ── API keys ──────────────────────────────────────────────────────────────────

async fn api_key_list(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    if let Err(r) = admin_only(&state, &req) { return *r; }
    match crate::api_keys::list(&state).await {
        Ok(keys) => envelope("Success", keys.len(), Value::Array(keys)),
        Err(e) => e.respond(),
    }
}

fn audit_key(req: &HttpRequest, actor: String, action: &str, id: &str) {
    crate::audit::write_audit(&crate::audit::AuditEntry {
        at: chrono::Local::now().to_rfc3339(),
        actor_id: actor,
        action,
        route: crate::api_keys::TABLE,
        id: Some(id),
        ip: Some(crate::helpers::get_client_ip(req).as_str()),
    });
}

async fn api_key_create(state: web::Data<AppState>, req: HttpRequest, body: web::Json<crate::api_keys::NewKey>) -> HttpResponse {
    let actor = match admin_only(&state, &req) { Ok(a) => a, Err(r) => return *r };
    match crate::api_keys::create(&state, body.into_inner(), &actor).await {
        Ok(key) => {
            audit_key(&req, actor, "API_KEY_CREATE", &key["id"].to_string());
            envelope("Success", 1, key)
        }
        Err(e) => e.respond(),
    }
}

async fn api_key_revoke(state: web::Data<AppState>, req: HttpRequest, path: Path<i64>) -> HttpResponse {
    let actor = match admin_only(&state, &req) { Ok(a) => a, Err(r) => return *r };
    let id = path.into_inner();
    match crate::api_keys::revoke(&state, id).await {
        Ok(()) => {
            audit_key(&req, actor, "API_KEY_REVOKE", &id.to_string());
            envelope("API key revoked", 1, Value::Null)
        }
        Err(e) => e.respond(),
    }
}

/// `GET /admin/audit/verify?from=<seal>`: does the audit trail still match its seals?
async fn audit_verify(state: web::Data<AppState>, req: HttpRequest, query: QueryMap) -> HttpResponse {
    if let Err(r) = admin_only(&state, &req) { return *r; }
    let from = query.get("from").and_then(|v| v.parse().ok()).unwrap_or(0);
    match crate::nocode::audit_seal::verify(&state, from).await {
        Ok(report) => envelope(if report["valid"] == true { "The audit trail matches its seals" } else { "The audit trail was changed" }, 1, report),
        Err(e) => json_err(actix_web::http::StatusCode::UNPROCESSABLE_ENTITY, e.to_string()),
    }
}

// ── Queues ────────────────────────────────────────────────────────────────────

fn queue_failed(e: anyhow::Error) -> HttpResponse {
    log_output("ERROR", "QUEUE", "admin", e.to_string(), true);
    json_err(actix_web::http::StatusCode::SERVICE_UNAVAILABLE, "Redis does not answer")
}

fn queue_named(name: &str) -> Result<crate::nocode::stream_queue::StreamQueue, Box<HttpResponse>> {
    crate::nocode::dead_jobs::queue(name)
        .ok_or_else(|| json_err(actix_web::http::StatusCode::NOT_FOUND, format!("There is no queue '{}' (write, email)", name)).into())
}

fn audit_queue(req: &HttpRequest, actor: String, action: &str, queue: &str, id: Option<&str>) {
    crate::audit::write_audit(&crate::audit::AuditEntry {
        at: chrono::Local::now().to_rfc3339(),
        actor_id: actor,
        action,
        route: queue,
        id,
        ip: Some(crate::helpers::get_client_ip(req).as_str()),
    });
}

async fn queues_get(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    if let Err(r) = admin_only(&state, &req) { return *r; }
    match crate::nocode::dead_jobs::overview().await {
        Ok(queues) => envelope("Success", queues.len(), Value::Array(queues)),
        Err(e) => queue_failed(e),
    }
}

/// `GET /admin/queues/{queue}/dead?after=&limit=`
async fn dead_list(state: web::Data<AppState>, req: HttpRequest, path: Path<String>, query: QueryMap) -> HttpResponse {
    if let Err(r) = admin_only(&state, &req) { return *r; }
    let q = match queue_named(&path) { Ok(q) => q, Err(r) => return *r };
    let limit = query.get("limit").and_then(|v| v.parse().ok()).unwrap_or(50usize).clamp(1, 500);
    match crate::nocode::dead_jobs::list(&q, query.get("after").map(String::as_str), limit).await {
        Ok((jobs, next)) => {
            let mut res = envelope("Success", jobs.len(), Value::Array(jobs));
            if let Some(next) = next.and_then(|n| n.parse().ok()) {
                res.headers_mut().insert(actix_web::http::header::HeaderName::from_static("x-next-cursor"), next);
            }
            res
        }
        Err(e) => queue_failed(e),
    }
}

async fn replay_dead(req: HttpRequest, actor: String, name: &str, id: Option<&str>) -> HttpResponse {
    let q = match queue_named(name) { Ok(q) => q, Err(r) => return *r };
    match crate::nocode::dead_jobs::replay(&q, id).await {
        Ok((0, 0)) if id.is_some() => json_err(actix_web::http::StatusCode::NOT_FOUND, "There is no such dead job"),
        Ok((sent, unusable)) => {
            audit_queue(&req, actor, "QUEUE_REPLAY", name, id);
            let left = if unusable > 0 { format!("; {} cannot be, because they are not valid jobs", unusable) } else { String::new() };
            envelope(&format!("{} job(s) queued again{}", sent, left), sent, Value::Null)
        }
        Err(e) => queue_failed(e),
    }
}

async fn dead_replay_all(state: web::Data<AppState>, req: HttpRequest, path: Path<String>) -> HttpResponse {
    let actor = match admin_only(&state, &req) { Ok(a) => a, Err(r) => return *r };
    replay_dead(req, actor, &path, None).await
}

async fn dead_replay(state: web::Data<AppState>, req: HttpRequest, path: Path<(String, String)>) -> HttpResponse {
    let actor = match admin_only(&state, &req) { Ok(a) => a, Err(r) => return *r };
    replay_dead(req, actor, &path.0, Some(&path.1)).await
}

async fn dead_drop(state: web::Data<AppState>, req: HttpRequest, path: Path<(String, String)>) -> HttpResponse {
    let actor = match admin_only(&state, &req) { Ok(a) => a, Err(r) => return *r };
    let q = match queue_named(&path.0) { Ok(q) => q, Err(r) => return *r };
    match crate::nocode::dead_jobs::drop_one(&q, &path.1).await {
        Ok(true) => {
            audit_queue(&req, actor, "QUEUE_DROP", &path.0, Some(&path.1));
            envelope("Dead job removed", 1, Value::Null)
        }
        Ok(false) => json_err(actix_web::http::StatusCode::NOT_FOUND, "There is no such dead job"),
        Err(e) => queue_failed(e),
    }
}

// ── Metadata ──────────────────────────────────────────────────────────────────

async fn meta_list(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    let routes = crate::nocode::meta::list(&state, caller_of(&req).as_ref());
    envelope("Success", routes.len(), Value::Array(routes))
}

async fn meta_get(state: web::Data<AppState>, req: HttpRequest, path: Path<String>) -> HttpResponse {
    match crate::nocode::meta::describe(&state, caller_of(&req).as_ref(), &path) {
        Some(meta) => envelope("Success", 1, meta),
        None => json_err(actix_web::http::StatusCode::NOT_FOUND, format!("'{}' is not an entity you can use", path)),
    }
}

async fn openapi_get(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    HttpResponse::Ok().json(crate::nocode::meta::openapi(&state, caller_of(&req).as_ref()))
}

// ── Approvals ─────────────────────────────────────────────────────────────────

fn envelope(message: &str, total: usize, data: Value) -> HttpResponse {
    HttpResponse::Ok().json(WebResponse { success: true, message: message.into(), total_data: total as i32, data })
}

/// The authenticated caller; `None` for an anonymous request (public route, `REQUIRE_AUTH=false`).
fn caller_of(req: &HttpRequest) -> Option<crate::auth::Claims> {
    use actix_web::HttpMessage;
    req.extensions().get::<crate::auth::Claims>().cloned()
}

/// Tasks belong to people: without an identity there is nothing to list or answer.
fn person_of(req: &HttpRequest) -> Result<crate::auth::Claims, Box<HttpResponse>> {
    caller_of(req)
        .filter(|c| !c.id.is_empty())
        .ok_or_else(|| json_err(actix_web::http::StatusCode::UNAUTHORIZED, "Tasks need an authenticated caller").into())
}

async fn tasks_get(state: web::Data<AppState>, req: HttpRequest, query: web::Query<std::collections::HashMap<String, String>>) -> HttpResponse {
    let claims = match person_of(&req) { Ok(c) => c, Err(r) => return *r };
    let number = |name: &str| query.get(name).and_then(|v| v.parse::<i64>().ok());
    let limit = number("limit").unwrap_or(20).clamp(1, 100) as usize;
    let entity = query.get("entity").map(String::as_str).filter(|s| !s.is_empty());
    match crate::nocode::approval::inbox(&state, &claims, entity, number("after").unwrap_or(0), limit).await {
        Ok((tasks, next)) => {
            let total = tasks.len();
            with_cursor(envelope("Success", total, Value::Array(tasks)), next)
        }
        Err(e) => e.respond(),
    }
}

async fn task_answer(state: web::Data<AppState>, req: HttpRequest, path: Path<i64>, body: web::Json<crate::nocode::approval::Answer>) -> HttpResponse {
    use crate::nocode::audit_trail;
    use crate::nocode::repositories::data_update_repo::SignatureHeader;
    let claims = match person_of(&req) { Ok(c) => c, Err(r) => return *r };
    let id = path.into_inner();
    let (reason, request_id) = (audit_trail::extract_change_reason(&req), audit_trail::extract_request_id(&req));
    let signature = audit_trail::extract_signature_token(&req).map(|t| crate::auth::verify_signature_token(&t));
    let ctx = crate::nocode::approval::AnswerContext {
        claims: &claims,
        auth_token: req.headers().get("Authorization").and_then(|h| h.to_str().ok()),
        reason: reason.as_deref(),
        request_id: request_id.as_deref(),
        signature: match &signature {
            None => SignatureHeader::Missing,
            Some(Ok(sig)) => SignatureHeader::Valid(sig),
            Some(Err(e)) => SignatureHeader::Invalid(e),
        },
    };
    match crate::nocode::approval::answer(&state, id, &body, &ctx).await {
        Ok(data) => {
            crate::audit::write_audit(&crate::audit::AuditEntry {
                at: chrono::Local::now().to_rfc3339(),
                actor_id: claims.id.clone(),
                action: "ANSWER",
                route: "tasks",
                id: Some(&id.to_string()),
                ip: Some(crate::helpers::get_client_ip(&req).as_str()),
            });
            envelope("Answer recorded", 1, data)
        }
        Err(e) => e.respond(),
    }
}

async fn delegations_get(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    let claims = match person_of(&req) { Ok(c) => c, Err(r) => return *r };
    match crate::nocode::approval::delegates(&state, &claims).await {
        Ok(list) => envelope("Success", list.len(), Value::Array(list)),
        Err(e) => e.respond(),
    }
}

async fn delegations_post(state: web::Data<AppState>, req: HttpRequest, body: web::Json<crate::nocode::approval::NewDelegate>) -> HttpResponse {
    let claims = match person_of(&req) { Ok(c) => c, Err(r) => return *r };
    match crate::nocode::approval::add_delegate(&state, &claims, &body).await {
        Ok(row) => envelope("Delegation saved", 1, row),
        Err(e) => e.respond(),
    }
}

async fn delegations_delete(state: web::Data<AppState>, req: HttpRequest, path: Path<i64>) -> HttpResponse {
    let claims = match person_of(&req) { Ok(c) => c, Err(r) => return *r };
    match crate::nocode::approval::revoke_delegate(&state, &claims, path.into_inner()).await {
        Ok(()) => envelope("Delegation ended", 1, Value::Null),
        Err(e) => e.respond(),
    }
}

async fn record_transitions(state: web::Data<AppState>, req: HttpRequest, path: Path<(String, String)>) -> HttpResponse {
    let (route, id) = path.into_inner();
    if let Err(r) = resolve(&state, &route) {
        return *r;
    }
    match crate::nocode::approval::transitions(&state, caller_of(&req).as_ref(), &route, &id).await {
        Ok(data) => envelope("Success", data["transitions"].as_array().map_or(0, Vec::len), data),
        Err(e) => e.respond(),
    }
}

async fn record_approvals(state: web::Data<AppState>, req: HttpRequest, path: Path<(String, String)>) -> HttpResponse {
    let (route, id) = path.into_inner();
    if let Err(r) = resolve(&state, &route) {
        return *r;
    }
    let claims = caller_of(&req);
    if req.method() == actix_web::http::Method::POST
        && let Err(e) = crate::nocode::approval::start(&state, claims.as_ref(), &route, &id).await
    {
        return e.respond();
    }
    match crate::nocode::approval::history(&state, claims.as_ref(), &route, &id).await {
        Ok(rounds) => envelope("Success", rounds.len(), Value::Array(rounds)),
        Err(e) => e.respond(),
    }
}

// ── Public registration function ──────────────────────────────────────────────

/// Uploads may lie below `/static`: a browser must not guess a type, nor run the scripts of a picture.
async fn harmless_files(
    req: actix_web::dev::ServiceRequest,
    next: actix_web::middleware::Next<impl actix_web::body::MessageBody>,
) -> Result<actix_web::dev::ServiceResponse<impl actix_web::body::MessageBody>, actix_web::Error> {
    use actix_web::http::header::{CONTENT_SECURITY_POLICY, HeaderValue, X_CONTENT_TYPE_OPTIONS};
    let svg = req.path().to_ascii_lowercase().ends_with(".svg");
    let mut res = next.call(req).await?;
    res.headers_mut().insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    if svg {
        res.headers_mut().insert(CONTENT_SECURITY_POLICY, HeaderValue::from_static("script-src 'none'; sandbox"));
    }
    Ok(res)
}

/// Register all routes — static (core) and dynamic (nocode) — on `cfg`.
///
/// Called once per Actix worker from inside `HttpServer::new(move || { ... })`.
pub fn configure_routes(
    cfg: &mut web::ServiceConfig,
    require_auth: bool,
    do_log: bool,
    host: &'static str,
    port: u16,
    app_state: web::Data<AppState>,
) {
    let port_str = port.to_string();

    // ── Static files ─────────────────────────────────────────────────────────
    {
        let static_loc = std::env::var("LOC_STATIC").unwrap_or_else(|_| "static".to_string());
        let static_files = Files::new("/static", static_loc);
        let static_files = if *ISDEBUG { static_files.show_files_listing() } else { static_files };
        cfg.service(web::scope("").guard(actix_web::guard::fn_guard(|ctx| matches!(ctx.head().uri.path().strip_prefix("/static"), Some(rest) if rest.is_empty() || rest.starts_with('/')))).wrap(actix_web::middleware::from_fn(harmless_files)).service(static_files));
        log_ep(do_log, "CORE ENDPOINT", "GET", host, &port_str, "static");
    }

    // ── Auth endpoints ────────────────────────────────────────────────────────
    if require_auth {
        cfg.service(web::resource("/login").route(web::post().to(
            move |state: web::Data<AppState>, req: HttpRequest| login(state, req),
        )));
        log_ep(do_log, "CORE ENDPOINT", "POST", host, &port_str, "login");

        cfg.service(web::resource("/register").route(web::post().to(
            move |state: web::Data<AppState>, multipart: Multipart| register(state, multipart),
        )));
        log_ep(do_log, "CORE ENDPOINT", "POST", host, &port_str, "register");

        cfg.service(web::resource("/token/refresh").route(web::post().to(refresh_token)));
        cfg.service(web::resource("/logout").route(web::post().to(logout)));
        cfg.service(web::resource("/auth/verify-password").route(web::post().to(verify_password)));
        log_ep(do_log, "CORE ENDPOINT", "POST", host, &port_str, "token/refresh | logout | auth/verify-password");
    }

    // ── Roles ─────────────────────────────────────────────────────────────────
    cfg.service(web::resource("/roles").route(web::get().to(move |state: web::Data<AppState>| get_roles(state))));
    log_ep(do_log, "CORE ENDPOINT", "GET", host, &port_str, "roles");

    // ── Health: liveness (process up) and readiness (database reachable) ─────
    cfg.service(web::resource("/livez").route(web::get().to(|| async {
        HttpResponse::Ok().json(serde_json::json!({ "status": "ok" }))
    })));
    let readiness = {
        let state = app_state.clone();
        move || {
            let state = state.clone();
            async move {
                let db_ok = tokio::time::timeout(std::time::Duration::from_secs(2), state.db.query("SELECT 1"))
                    .await
                    .map(|r| r.is_ok())
                    .unwrap_or(false);
                let redis = match state.is_cachedb {
                    false => "off",
                    true if crate::database::redis::answers().await => "up",
                    true => "down",
                };
                // Requests are answered without Redis and without a worker, so those do not take
                // this replica out of service. Watch `status`, or `flx_worker_up`.
                let silent = crate::workers::silent();
                let config_error = registry::follow_error();
                let leaving = crate::shutdown::is_leaving();
                let body = serde_json::json!({
                    "status": match db_ok && redis != "down" && silent.is_empty() && config_error.is_none() {
                        _ if leaving => "stopping",
                        true => "ok",
                        false => "degraded",
                    },
                    "db": if db_ok { "up" } else { "down" },
                    "redis": redis,
                    "silent_workers": silent,
                    "db_type": state.db_type,
                    "config_generation": registry::current().generation,
                    "config_hash": registry::current().hash,
                    "config_error": config_error,
                });
                if db_ok && !leaving { HttpResponse::Ok().json(body) } else { HttpResponse::ServiceUnavailable().json(body) }
            }
        }
    };
    cfg.service(web::resource("/healthz").route(web::get().to(readiness.clone())));
    cfg.service(web::resource("/readyz").route(web::get().to(readiness)));
    log_ep(do_log, "CORE ENDPOINT", "GET", host, &port_str, "healthz | livez | readyz");

    // ── Prometheus metrics ────────────────────────────────────────────────────
    cfg.service(web::resource("/metrics").route(web::get().to({
        let state = app_state.clone();
        move || {
            let state = state.clone();
            async move {
                let out = METRICS.to_prometheus_format(state.db.pool_stats());
                HttpResponse::Ok()
                    .content_type("text/plain; version=0.0.4; charset=utf-8")
                    .body(out)
            }
        }
    })));
    log_ep(do_log, "CORE ENDPOINT", "GET", host, &port_str, "metrics");

    // ── Email queue: POST /email/send ─────────────────────────────────────────
    cfg.service(web::resource("/email/send").route(web::post().to(crate::nocode::handlers::email_handler::send)));
    log_ep(do_log, "CORE ENDPOINT", "POST", host, &port_str, "email/send");

    // ── Admin: live configuration & schedules ────────────────────────────────
    cfg.service(web::resource("/admin/reload").route(web::post().to(admin_reload)));
    cfg.service(web::resource("/admin/migrate").route(web::post().to(admin_migrate)));
    cfg.service(web::resource("/admin/registry").route(web::get().to(admin_registry)));
    cfg.service(web::resource("/admin/config").route(web::get().to(config_overview)).route(web::post().to(config_apply)));
    cfg.service(web::resource("/admin/config/history").route(web::get().to(config_history)));
    cfg.service(web::resource("/admin/config/history/{id}").route(web::get().to(config_change)));
    cfg.service(web::resource("/admin/config/rollback").route(web::post().to(config_rollback)));
    cfg.service(web::resource("/admin/config/doc/{document:.+}").route(web::get().to(config_document)));
    cfg.service(web::resource("/admin/api-keys").route(web::get().to(api_key_list)).route(web::post().to(api_key_create)));
    cfg.service(web::resource("/admin/api-keys/{id}").route(web::delete().to(api_key_revoke)));
    cfg.service(web::resource("/admin/audit/verify").route(web::get().to(audit_verify)));
    cfg.service(web::resource("/admin/queues").route(web::get().to(queues_get)));
    cfg.service(web::resource("/admin/queues/{queue}/dead").route(web::get().to(dead_list)));
    cfg.service(web::resource("/admin/queues/{queue}/dead/replay").route(web::post().to(dead_replay_all)));
    cfg.service(web::resource("/admin/queues/{queue}/dead/{id}").route(web::delete().to(dead_drop)));
    cfg.service(web::resource("/admin/queues/{queue}/dead/{id}/replay").route(web::post().to(dead_replay)));
    cfg.service(web::resource("/admin/outbox").route(web::get().to(admin_outbox_list)));
    cfg.service(web::resource("/admin/outbox/replay").route(web::post().to(admin_outbox_replay)));
    cfg.service(web::resource("/admin/outbox/{id}").route(web::get().to(admin_outbox_get)));
    cfg.service(web::resource("/admin/outbox/{id}/replay").route(web::post().to(admin_outbox_replay)));
    cfg.service(web::resource("/admin/schedules").route(web::get().to(admin_list_schedules)));
    cfg.service(web::resource("/admin/schedules/{name}/runs").route(web::get().to(admin_schedule_runs)));
    cfg.service(web::resource("/admin/schedules/{name}/run").route(web::post().to(admin_run_schedule)));
    log_ep(do_log, "CORE ENDPOINT", "POST", host, &port_str, "admin/reload | admin/schedules/{name}/run");

    // ── CPOB Audit Trail (read-only, immutable) ───────────────────────────────
    cfg.service(
        web::resource("/audit_trail")
            .route(web::get().to(audit_trail_get))
            .route(web::post().to(audit_trail_immutable))
            .route(web::put().to(audit_trail_immutable))
            .route(web::patch().to(audit_trail_immutable))
            .route(web::delete().to(audit_trail_immutable))
            .route(web::trace().to(audit_trail_immutable)),
    );
    cfg.service(
        web::resource("/audit_trail/{id}")
            .route(web::post().to(audit_trail_immutable))
            .route(web::put().to(audit_trail_immutable))
            .route(web::patch().to(audit_trail_immutable))
            .route(web::delete().to(audit_trail_immutable)),
    );
    log_ep(do_log, "CORE ENDPOINT", "GET", host, &port_str, "audit_trail");

    // ── Approval inbox. An entity named `tasks` keeps its own endpoint. ───────
    for name in ["tasks", "approvals"] {
        cfg.service(
            web::scope(&format!("/{}", name))
                .guard(actix_web::guard::fn_guard(move |_| registry::schema(name).is_none()))
                .service(web::resource("").route(web::get().to(tasks_get)))
                .service(web::resource("/delegations").route(web::get().to(delegations_get)).route(web::post().to(delegations_post)))
                .service(web::resource("/delegations/{id}").route(web::delete().to(delegations_delete)))
                .service(web::resource("/{id}").route(web::post().to(task_answer))),
        );
    }
    log_ep(do_log, "CORE ENDPOINT", "GET", host, &port_str, "tasks | tasks/delegations");

    // ── Change stream. An entity named `events` keeps its own endpoint. ───────
    for name in ["events", "changes"] {
        cfg.service(
            web::resource(format!("/{}", name))
                .guard(actix_web::guard::fn_guard(move |_| registry::schema(name).is_none()))
                .route(web::get().to(events_get)),
        );
    }
    log_ep(do_log, "CORE ENDPOINT", "GET", host, &port_str, "events");

    // ── Descriptions of the entities. An entity named `meta` keeps its own endpoint. ──
    cfg.service(web::resource("/openapi.json").route(web::get().to(openapi_get)));
    for name in ["meta", "describe"] {
        cfg.service(
            web::scope(&format!("/{}", name))
                .guard(actix_web::guard::fn_guard(move |_| registry::schema(name).is_none()))
                .service(web::resource("").route(web::get().to(meta_list)))
                .service(web::resource("/{route}").route(web::get().to(meta_get))),
        );
    }
    log_ep(do_log, "CORE ENDPOINT", "GET", host, &port_str, "meta | meta/{route} | openapi.json");

    // ── Dynamic nocode routes (resolved per request from the registry) ────────
    // Specific prefixes first, then the two catch-alls.
    cfg.service(web::resource("/import/{route}").route(web::post().to(entity_import)));
    cfg.service(
        web::resource("/export/{route}")
            .route(web::get().to(entity_export_get))
            .route(web::post().to(entity_export_post)),
    );
    cfg.service(web::resource("/validate/{route}").route(web::get().to(entity_validate)));
    cfg.service(web::resource("/generate/table/{route}").route(web::post().to(entity_generate_table)));
    cfg.service(web::resource("/generate/seed/{route}").route(web::post().to(entity_seed)));
    cfg.service(web::resource("/seed/{route}").route(web::post().to(entity_seed)));
    cfg.service(web::resource("/{route}/{id}/restore").route(web::post().to(entity_restore)));
    cfg.service(web::resource("/{route}/{id}/files/{column}").route(web::get().to(file_download)));
    cfg.service(web::resource("/files/{route}/{column}").route(web::post().to(file_upload)));
    cfg.service(web::resource("/{route}/{id}/transitions").route(web::get().to(record_transitions)));
    cfg.service(
        web::resource("/{route}/{id}/approvals")
            .route(web::get().to(record_approvals))
            .route(web::post().to(record_approvals)),
    );
    cfg.service(
        web::resource("/{route}")
            .route(web::get().to(entity_get))
            .route(web::post().to(entity_post))
            .route(web::trace().to(entity_trace))
            .route(web::patch().to(entity_patch)),
    );
    cfg.service(
        web::resource("/{route}/{id}")
            .route(web::get().to(entity_get_one))
            .route(web::delete().to(entity_delete))
            .route(web::put().to(entity_put))
            .route(web::patch().to(entity_put)),
    );

    if do_log {
        let reg = registry::current();
        for route in reg.routes.iter() {
            if !require_auth && (route == "flx_users" || route == "flx_roles") {
                continue;
            }
            let Some(schema) = reg.schemas.get(route) else { continue };
            let mut methods: Vec<&str> = Vec::new();
            if schema.get.enable_method { methods.push("GET"); methods.push("GET /{id}"); methods.push("GET /export"); }
            if schema.post.enable_method { methods.push("POST"); methods.push("POST /import"); }
            if schema.put.enable_method { methods.push("PUT /{id}"); methods.push("PATCH /{id}"); }
            if schema.patch.enable_method { methods.push("PATCH"); }
            if schema.del.enable_method { methods.push("DELETE /{id}"); }
            if schema.trace.enable_method { methods.push("TRACE"); }
            if schema.auto_generate { methods.push("POST /generate/table"); }
            if schema.seed { methods.push("POST /seed"); }
            log_ep(true, "ENDPOINT", &methods.join(", "), host, &port_str, route);
        }
        println!("\n");
    }
}

use actix_multipart::Multipart;
use actix_web::{web, HttpResponse, Responder};
use serde_json::Value;
use std::sync::Arc;
use crate::AppState;
use crate::model::TableSchema;
use crate::nocode::services::data_import_service::process_import_request;

pub async fn import(
    state: web::Data<AppState>,
    parameters: web::Query<Value>,
    route: String,
    table_schema: Arc<TableSchema>,
    multipart: Multipart,
    req: actix_web::HttpRequest,
) -> impl Responder {
    
    match process_import_request(state, parameters, route, table_schema, multipart, req).await {
        Ok(res) => HttpResponse::Ok().json(res),
        Err(res) => {
            use actix_web::http::StatusCode;
            let mut e = crate::error::ApiError::from_message(&res.message);
            if res.message.starts_with("Entity ") {
                e.status = StatusCode::FAILED_DEPENDENCY;
                e.code = "not_configured";
            } else if res.message.contains("too large") {
                e.status = StatusCode::PAYLOAD_TOO_LARGE;
                e.code = "payload_too_large";
            } else if e.status == StatusCode::INTERNAL_SERVER_ERROR && e.detail.is_none() {
                e.status = StatusCode::BAD_REQUEST;
                e.code = "bad_request";
            }
            // A generic database message still names the row.
            if e.detail.is_some() && let Some((row, _)) = res.message.split_once(": ").filter(|(r, _)| r.starts_with("Row ")) {
                e.message = format!("{}: {}", row, e.message);
            }
            e.respond()
        }
    }
}

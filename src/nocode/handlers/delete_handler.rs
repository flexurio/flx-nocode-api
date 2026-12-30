use actix_web::{web, HttpResponse, Responder};
use serde_json::Value;
use std::sync::Arc;
use crate::AppState;
use crate::model::{TableSchema, ReferenceForeignKey};
use crate::nocode::services::data_delete_service::process_delete_request;

pub async fn delete(
    state: web::Data<AppState>,
    parameters: web::Query<Value>,
    route: String,
    table_schema: Arc<TableSchema>,
    ref_fks: Arc<Vec<ReferenceForeignKey>>,
    path: web::Path<String>,
    req: actix_web::HttpRequest,
) -> impl Responder {
    let id_raw = path.into_inner();

    match process_delete_request(state, parameters, route, table_schema, ref_fks, id_raw, req).await {
        Ok(res) => if res.message == "Enqueued" {
             HttpResponse::Accepted().json(res)
        } else {
             HttpResponse::Ok().json(res)
        },
        Err(err) => {
            let bad_request = err.strip_prefix(crate::nocode::repositories::data_update_repo::BAD_REQUEST_PREFIX);
            let mut status = match bad_request {
                // Guard rejections: fixed status, whatever words the config values contain.
                Some(msg) => crate::error::ApiError {
                    status: actix_web::http::StatusCode::BAD_REQUEST,
                    message: msg.to_string(),
                    detail: None,
                },
                None => crate::error::ApiError::from_message(&err),
            };
            let missing_row = err.starts_with(crate::nocode::repositories::data_update_repo::NOT_FOUND_PREFIX);
            if bad_request.is_none() && !missing_row && err.contains("not found") {
                // The route's own configuration is missing.
                status.status = actix_web::http::StatusCode::FAILED_DEPENDENCY;
            }
            let message = status.message.clone();
            let mut status = {
                if let Some(d) = &status.detail { tracing::warn!(detail = %d, "delete failed"); }
                HttpResponse::build(status.status)
            };

            status.json(crate::model::WebResponse {
                success: false,
                message,
                total_data: 0,
                data: Value::Null,
            })
        }
    }
}

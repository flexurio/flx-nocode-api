use actix_web::{web, HttpResponse, Responder};
use serde_json::Value;
use std::sync::Arc;
use crate::AppState;
use crate::model::TableSchema;
use crate::nocode::services::data_trace_service::process_trace_request;

pub async fn process(
    state: web::Data<AppState>,
    parameters: web::Query<Value>,
    route: String,
    table_schema: Arc<TableSchema>,
    req: actix_web::HttpRequest,
) -> impl Responder {

    match process_trace_request(state, parameters, route, table_schema, req).await {
        Ok(res) => HttpResponse::Ok().json(res),
        Err(err) => {
            use actix_web::http::StatusCode;
            let mut e = crate::error::ApiError::from_route_error(&err);
            if e.status == StatusCode::INTERNAL_SERVER_ERROR && e.detail.is_none() {
                e.status = StatusCode::BAD_REQUEST;
                e.code = "bad_request";
            }
            e.respond()
        }
    }
}

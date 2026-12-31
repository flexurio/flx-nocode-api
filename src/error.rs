use thiserror::Error;
use actix_web::{HttpResponse, ResponseError};

#[derive(Error, Debug)]
#[allow(dead_code)]
pub enum AppError {
    #[error("Configuration error: {0}")]
    Config(String),
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Validation error: {0}")]
    Validation(String),
    #[error("Authentication error: {0}")]
    Auth(String),
    #[error("Internal server error: {0}")]
    Internal(String),
    #[error("Not Found: {0}")]
    NotFound(String),
    #[error("Bad Request: {0}")]
    BadRequest(String),

    // Add support for anyhow to wrap miscellaneous errors
    #[error(transparent)]
    Anyhow(#[from] anyhow::Error),
}

impl ResponseError for AppError {
    fn error_response(&self) -> HttpResponse {
        match self {
            AppError::Validation(msg) => HttpResponse::BadRequest().json(serde_json::json!({"message": msg, "success": false})),
            AppError::BadRequest(msg) => HttpResponse::BadRequest().json(serde_json::json!({"message": msg, "success": false})),
            AppError::Auth(msg) => HttpResponse::Unauthorized().json(serde_json::json!({"message": msg, "success": false})),
            AppError::NotFound(msg) => HttpResponse::NotFound().json(serde_json::json!({"message": msg, "success": false})),
            AppError::Config(msg) => HttpResponse::InternalServerError().json(serde_json::json!({"message": format!("Configuration Error: {}", msg), "success": false})),
            // Don't leak internal DB/IO errors to client, log them if needed in the caller or here via tracing
            AppError::Database(e) => {
                eprintln!("Database Error: {}", e);
                HttpResponse::InternalServerError().json(serde_json::json!({"message": "Internal Database Error", "success": false}))
            }
            AppError::Io(e) => {
                eprintln!("IO Error: {}", e);
                HttpResponse::InternalServerError().json(serde_json::json!({"message": "Internal IO Error", "success": false}))
            }
            AppError::Internal(msg) => {
                eprintln!("Internal Error: {}", msg);
                HttpResponse::InternalServerError().json(serde_json::json!({"message": "Internal Server Error", "success": false}))
            },
            AppError::Anyhow(e) => {
                eprintln!("Unexpected Error: {}", e);
                HttpResponse::InternalServerError().json(serde_json::json!({"message": "Internal Server Error", "success": false}))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validation_error_display() {
        let e = AppError::Validation("field required".to_string());
        assert!(e.to_string().contains("Validation error"));
        assert!(e.to_string().contains("field required"));
    }

    #[test]
    fn test_auth_error_display() {
        let e = AppError::Auth("invalid token".to_string());
        assert!(e.to_string().contains("Authentication error"));
        assert!(e.to_string().contains("invalid token"));
    }

    #[test]
    fn test_config_error_display() {
        let e = AppError::Config("missing key".to_string());
        assert!(e.to_string().contains("Configuration error"));
        assert!(e.to_string().contains("missing key"));
    }

    #[test]
    fn test_not_found_error_display() {
        let e = AppError::NotFound("resource missing".to_string());
        assert!(e.to_string().contains("Not Found"));
        assert!(e.to_string().contains("resource missing"));
    }

    #[test]
    fn test_bad_request_error_display() {
        let e = AppError::BadRequest("malformed input".to_string());
        assert!(e.to_string().contains("Bad Request"));
        assert!(e.to_string().contains("malformed input"));
    }

    #[test]
    fn test_internal_error_display() {
        let e = AppError::Internal("unexpected crash".to_string());
        assert!(e.to_string().contains("Internal server error"));
        assert!(e.to_string().contains("unexpected crash"));
    }

    #[test]
    fn test_io_error_display() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "file missing");
        let e: AppError = io_err.into();
        assert!(e.to_string().contains("IO error"));
    }

    #[test]
    fn test_from_anyhow_error() {
        let anyhow_err = anyhow::anyhow!("something failed");
        let e: AppError = anyhow_err.into();
        assert!(matches!(e, AppError::Anyhow(_)));
        assert!(e.to_string().contains("something failed"));
    }

    #[test]
    fn test_error_debug_format() {
        let e = AppError::Validation("test".to_string());
        let debug_str = format!("{:?}", e);
        assert!(debug_str.contains("Validation"));
    }
}

// ── Typed API error mapping ───────────────────────────────────────────────────
//
// Services still report failures as messages (a full migration to typed errors
// is a larger refactor); this is the single place that turns such a message
// into an HTTP status and a client-safe text. Database driver details (SQL
// text, constraint names) go to the server log with the request id, never to
// the client.

use actix_web::http::StatusCode;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbErrorKind {
    UniqueViolation,
    ForeignKeyViolation,
    /// Statement/lock timeout, deadlock, "database is locked", cancelled statement.
    Contention,
    Other,
    NotDatabase,
}

/// Recognise constraint and contention errors across sqlx (PostgreSQL, MySQL,
/// SQLite) and tiberius (MSSQL) message formats.
pub fn classify_db_error(msg: &str) -> DbErrorKind {
    let m = msg.to_ascii_lowercase();
    let is_db = m.contains("error executing")
        || m.contains("error returned from database")
        || m.contains("database")
        || m.contains("constraint")
        || m.contains("sqlstate")
        || m.contains("msg ")
        || m.contains("timed out");
    if !is_db {
        return DbErrorKind::NotDatabase;
    }
    if m.contains("unique constraint")        // PostgreSQL / SQLite
        || m.contains("duplicate key")        // PostgreSQL 23505 / MSSQL 2627
        || m.contains("duplicate entry")      // MySQL 1062
        || m.contains("23505")
        || m.contains("cannot insert duplicate key") // MSSQL 2601/2627
        || m.contains("violation of unique key")
        || m.contains("violation of primary key")
    {
        return DbErrorKind::UniqueViolation;
    }
    if m.contains("foreign key constraint")   // PostgreSQL / MySQL 1452 / SQLite
        || m.contains("23503")
        || m.contains("conflicted with the foreign key") // MSSQL 547
        || m.contains("reference constraint")
    {
        return DbErrorKind::ForeignKeyViolation;
    }
    if m.contains("timed out")
        || m.contains("statement timeout")
        || m.contains("canceling statement")
        || m.contains("lock wait timeout")
        || m.contains("lock request time out")
        || m.contains("deadlock")
        || m.contains("database is locked")
        || m.contains("max_statement_time")
        || m.contains("max_execution_time")
    {
        return DbErrorKind::Contention;
    }
    DbErrorKind::Other
}

/// HTTP status + client-safe message derived from a service error message.
#[derive(Debug, Clone)]
pub struct ApiError {
    pub status: StatusCode,
    /// Stable, machine-readable reason (see [`code_for`] and the README).
    pub code: &'static str,
    pub message: String,
    /// Server-side detail (logged, never sent).
    pub detail: Option<String>,
}

/// Default `code` of a status, refined by the fixed prefixes of our own messages.
pub fn code_for(status: StatusCode, msg: &str) -> &'static str {
    use crate::nocode::repositories::data_update_repo as guards;
    match status.as_u16() {
        400 => "bad_request",
        401 if msg.starts_with("Unauthorized") => "access_denied",
        401 => "unauthenticated",
        403 => "forbidden",
        404 => "not_found",
        405 => "method_not_allowed",
        409 if msg.starts_with(guards::CONFLICT_PREFIX) => "version_conflict",
        409 => "duplicate",
        413 => "payload_too_large",
        422 if msg.starts_with(crate::nocode::idempotency::ERROR_PREFIX) => "idempotency_mismatch",
        422 if msg.contains("foreign key") => "reference_invalid",
        422 => "unprocessable",
        424 => "not_configured",
        428 => "version_required",
        429 => "rate_limited",
        503 => "unavailable",
        s if s >= 500 => "internal",
        _ => "bad_request",
    }
}

/// The one shape of an error response.
pub fn error_body(code: &str, message: &str, request_id: Option<&str>) -> serde_json::Value {
    let mut body = serde_json::json!({ "success": false, "code": code, "message": message, "total_data": 0, "data": null });
    if let Some(id) = request_id {
        body["request_id"] = id.into();
    }
    body
}

/// Middleware: every error answer, whoever built it, leaves as [`error_body`]. `data` and a `code`
/// the handler set are kept; headers (`WWW-Authenticate`, `Retry-After`) stay as they are.
pub async fn uniform_errors(
    req: actix_web::dev::ServiceRequest,
    next: actix_web::middleware::Next<actix_web::body::BoxBody>,
) -> Result<actix_web::dev::ServiceResponse<actix_web::body::BoxBody>, actix_web::Error> {
    #[cfg(feature = "mcp")]
    let json_rpc = crate::mcp::MCP_CONFIG.is_mcp_path(req.path());
    #[cfg(not(feature = "mcp"))]
    let json_rpc = false;
    let req_path = req.path().to_string();
    let res = next.call(req).await?;
    let status = res.status();
    // The probes say why they refuse.
    if status.as_u16() < 400 || json_rpc || matches!(req_path.as_str(), "/readyz" | "/healthz") {
        return Ok(res);
    }
    let (request, res) = res.into_parts();
    let (mut res, body) = res.into_parts();
    let bytes = actix_web::body::to_bytes(body).await.unwrap_or_default();
    let sent = serde_json::from_slice::<serde_json::Value>(&bytes)
        .unwrap_or_else(|_| serde_json::Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    let field = |name: &str| sent.get(name).and_then(serde_json::Value::as_str);
    let message = field("message")
        .or_else(|| field("error"))
        .or(sent.as_str())
        .filter(|m| !m.trim().is_empty())
        .unwrap_or_else(|| status.canonical_reason().unwrap_or("Error"));
    let request_id = request.headers().get("x-request-id").and_then(|v| v.to_str().ok());
    let mut body = error_body(field("code").unwrap_or_else(|| code_for(status, message)), message, request_id);
    if let Some(data) = sent.get("data").filter(|d| !d.is_null()) {
        body["data"] = data.clone();
    }
    use actix_web::http::header;
    res.headers_mut().remove(header::CONTENT_LENGTH);
    res.headers_mut().insert(header::CONTENT_TYPE, header::HeaderValue::from_static("application/json"));
    let res = res.set_body(actix_web::body::BoxBody::new(body.to_string()));
    Ok(actix_web::dev::ServiceResponse::new(request, res))
}

impl ApiError {
    pub fn from_message(msg: &str) -> ApiError {
        let lower = msg.to_ascii_lowercase();
        let plain = |status: StatusCode| ApiError { status, code: code_for(status, msg), message: msg.to_string(), detail: None };

        if msg == "Invalid token" || lower.starts_with("unauthorized") || lower.contains("invalid or expired token") {
            return plain(StatusCode::UNAUTHORIZED);
        }
        // Guard rejections: fixed status, whatever words the config values contain.
        use crate::nocode::repositories::data_update_repo as guards;
        if let Some(rest) = msg.strip_prefix(guards::BAD_REQUEST_PREFIX) {
            return ApiError { status: StatusCode::BAD_REQUEST, code: "validation_failed", message: rest.to_string(), detail: None };
        }
        if msg.starts_with(guards::CONFLICT_PREFIX) {
            return plain(StatusCode::CONFLICT);
        }
        if msg.starts_with(guards::VERSION_REQUIRED_PREFIX) {
            return plain(StatusCode::PRECONDITION_REQUIRED);
        }
        if msg.starts_with(guards::NOT_FOUND_PREFIX) {
            return plain(StatusCode::NOT_FOUND);
        }
        if lower.starts_with("forbidden") {
            return plain(StatusCode::FORBIDDEN);
        }
        if lower.contains("too many") {
            return plain(StatusCode::TOO_MANY_REQUESTS);
        }
        if msg.starts_with(crate::nocode::idempotency::ERROR_PREFIX) {
            return plain(StatusCode::UNPROCESSABLE_ENTITY);
        }
        match classify_db_error(msg) {
            DbErrorKind::UniqueViolation => {
                return ApiError {
                    status: StatusCode::CONFLICT,
                    code: "duplicate",
                    message: "Duplicate value: a record with the same unique key already exists".into(),
                    detail: Some(msg.to_string()),
                };
            }
            DbErrorKind::ForeignKeyViolation => {
                return ApiError {
                    status: StatusCode::UNPROCESSABLE_ENTITY,
                    code: "reference_invalid",
                    message: "Referenced record does not exist or is still referenced by other records".into(),
                    detail: Some(msg.to_string()),
                };
            }
            DbErrorKind::Contention => {
                return ApiError {
                    status: StatusCode::SERVICE_UNAVAILABLE,
                    code: "database_busy",
                    message: "The database is busy; please retry".into(),
                    detail: Some(msg.to_string()),
                };
            }
            DbErrorKind::Other => {
                return ApiError {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    code: "database_error",
                    message: "Database error; see server log (x-request-id)".into(),
                    detail: Some(msg.to_string()),
                };
            }
            DbErrorKind::NotDatabase => {}
        }
        if lower.contains("unique constraint violation") || lower.contains("version mismatch") || lower.contains("conflict") {
            return plain(StatusCode::CONFLICT);
        }
        if lower.contains("invalid foreign key value") {
            return plain(StatusCode::UNPROCESSABLE_ENTITY);
        }
        if lower.contains("not found") {
            return plain(StatusCode::NOT_FOUND);
        }
        if lower.contains("missing required")
            || lower.contains("required parameters")
            || lower.contains("invalid")
            || lower.contains("must be")
            || lower.contains("mismatch")
            || lower.contains("not allowed")
            || lower.contains("locked")
            || lower.contains("transition")
        {
            return plain(StatusCode::BAD_REQUEST);
        }
        if lower.contains("queue error") || lower.contains("temporarily unavailable") || lower.contains("backpressure") {
            return plain(StatusCode::SERVICE_UNAVAILABLE);
        }
        if lower.contains("query :") || lower.contains("select ") || lower.contains("insert into") || lower.contains("update ") {
            return ApiError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal",
                message: "Internal error; see server log (x-request-id)".into(),
                detail: Some(msg.to_string()),
            };
        }
        plain(StatusCode::INTERNAL_SERVER_ERROR)
    }

    /// Failure of a request to a configured route. "Entity ... not found" means that the route's own configuration is
    /// missing (424); a missing row is reported with its own prefix (404).
    pub fn from_route_error(msg: &str) -> ApiError {
        let mut e = ApiError::from_message(msg);
        if e.status == StatusCode::NOT_FOUND
            && !msg.starts_with(crate::nocode::repositories::data_update_repo::NOT_FOUND_PREFIX)
        {
            e.status = StatusCode::FAILED_DEPENDENCY;
            e.code = "not_configured";
        }
        e
    }

    /// Build the JSON response; logs the server-side detail when there is one.
    pub fn respond(self) -> HttpResponse {
        if let Some(detail) = &self.detail {
            tracing::warn!(status = self.status.as_u16(), detail = %detail, "request failed");
        }
        let mut b = HttpResponse::build(self.status);
        if self.status == StatusCode::SERVICE_UNAVAILABLE {
            b.insert_header(("Retry-After", "1"));
        }
        b.json(error_body(self.code, &self.message, None))
    }

    /// Convenience: message → response.
    pub fn respond_message(msg: &str) -> HttpResponse {
        ApiError::from_message(msg).respond()
    }
}

#[cfg(test)]
mod mapping_tests {
    use super::*;

    #[test]
    fn classifies_driver_messages() {
        assert_eq!(classify_db_error("Error executing query: error returned from database: duplicate key value violates unique constraint \"idx_code\""), DbErrorKind::UniqueViolation);
        assert_eq!(classify_db_error("Error executing query: error returned from database: Duplicate entry 'A' for key 't.idx'"), DbErrorKind::UniqueViolation);
        assert_eq!(classify_db_error("Error executing query: error returned from database: (code: 2067) UNIQUE constraint failed: t.code"), DbErrorKind::UniqueViolation);
        assert_eq!(classify_db_error("Error executing statement: Msg 2627: Violation of UNIQUE KEY constraint. Cannot insert duplicate key"), DbErrorKind::UniqueViolation);
        assert_eq!(classify_db_error("error returned from database: insert or update on table violates foreign key constraint"), DbErrorKind::ForeignKeyViolation);
        assert_eq!(classify_db_error("database query timed out after 35s"), DbErrorKind::Contention);
        assert_eq!(classify_db_error("error returned from database: database is locked"), DbErrorKind::Contention);
        assert_eq!(classify_db_error("Missing required field: name"), DbErrorKind::NotDatabase);
    }

    #[test]
    fn maps_messages_to_status_and_hides_sql() {
        let e = ApiError::from_message("Error executing query: error returned from database: duplicate key value violates unique constraint");
        assert_eq!(e.status, StatusCode::CONFLICT);
        assert!(!e.message.contains("database"));
        let e = ApiError::from_message("Error NCO-GET(AST) route x: boom. Query : SELECT * FROM t");
        assert_eq!(e.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!e.message.contains("SELECT"));
        assert_eq!(ApiError::from_message("Missing required field: code").status, StatusCode::BAD_REQUEST);
        assert_eq!(ApiError::from_message("Invalid token").status, StatusCode::UNAUTHORIZED);
        assert_eq!(ApiError::from_message("Route 'x' not found").status, StatusCode::NOT_FOUND);
        assert_eq!(ApiError::from_message("Unique constraint violation on columns: code").status, StatusCode::CONFLICT);
        assert_eq!(ApiError::from_message("Queue error: backpressure").status, StatusCode::SERVICE_UNAVAILABLE);
    }
}

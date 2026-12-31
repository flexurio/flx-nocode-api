
use actix_web::web::Data;
use anyhow::{anyhow, Result};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::nocode::stream_worker::{self, Gauges, Outcome, Settings};
use crate::log::log_output;
use crate::metrics::METRICS;
use crate::AppState;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WriteOpKind {
    Post,
    Put { id: String },
    Patch { id: String },
    Delete { id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteJob {
    pub route: String,
    pub op: WriteOpKind,
    pub body: Value,
    pub headers: Vec<(String, String)>,
    pub enqueued_at: String,
    pub actor_id: Option<String>,
    /// Validated JWT claims of the caller, so the consumer can run the exact
    /// same service path (rules.json, allowed_fields, audit) as the HTTP request.
    #[serde(default)]
    pub claims: Option<crate::auth::Claims>,
}

impl WriteJob {
    /// Redis Stream carrying write jobs (`XADD` / `XREADGROUP`).
    pub fn stream_key() -> String { "flx:wq:stream".into() }
    pub fn group() -> String { "flx-writers".into() }
    pub fn dlq_key() -> String { "flx:wq:dlq".into() }
    /// Legacy list keys (pre-Streams); drained into the stream once at boot.
    pub fn legacy_queue_key() -> String { "flx:wq:default".into() }
    pub fn legacy_processing_pattern() -> &'static str { "flx:wq:processing:*" }

    pub fn queue() -> crate::nocode::stream_queue::StreamQueue {
        crate::nocode::stream_queue::StreamQueue::new(Self::stream_key(), Self::group(), Self::dlq_key())
    }
}

fn op_name(op: &WriteOpKind) -> &'static str {
    match op {
        WriteOpKind::Post => "POST",
        WriteOpKind::Put { .. } => "PUT",
        WriteOpKind::Patch { .. } => "PATCH",
        WriteOpKind::Delete { .. } => "DELETE",
    }
}

use once_cell::sync::Lazy;

static WRITE_QUEUE_MAX_LEN: Lazy<i64> = Lazy::new(|| {
    std::env::var("WRITE_QUEUE_MAX_LEN")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
});

static WRITE_QUEUE_ENQUEUE_RETRY: Lazy<usize> = Lazy::new(|| {
    std::env::var("WRITE_QUEUE_ENQUEUE_RETRY")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2)
});

/// Repetitions of a job that failed although the database answers.
static WRITE_EXEC_RETRY_MAX: Lazy<usize> = Lazy::new(|| {
    std::env::var("WRITE_EXEC_RETRY_MAX")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5)
});

/// Idle time after which another consumer may claim a pending entry
/// (`WRITE_CLAIM_IDLE_MS`, default 60 000). A worker that is at work says so every third of it.
static WRITE_CLAIM_IDLE_MS: Lazy<u64> = Lazy::new(|| {
    std::env::var("WRITE_CLAIM_IDLE_MS").ok().and_then(|s| s.parse().ok()).unwrap_or(60_000).max(1000)
});

/// Publish a job to the stream (`XADD`) and return the queue length.
/// The HTTP handler replies 202 only after this succeeds.
pub async fn enqueue_job(job: &WriteJob) -> Result<i64> {
    let max_len: i64 = *WRITE_QUEUE_MAX_LEN;
    let retry_count: usize = *WRITE_QUEUE_ENQUEUE_RETRY;
    let payload = serde_json::to_string(job)?;
    // Shared auto-reconnecting connection: no TCP connect + AUTH per request.
    let mut conn = crate::database::redis::get_connection().await?;
    for attempt in 0..=retry_count {
        if max_len > 0 {
            let cur_len: i64 = redis::cmd("XLEN").arg(WriteJob::stream_key()).query_async(&mut conn).await?;
            if cur_len >= max_len {
                return Err(anyhow!(
                    "Queue backpressure: len={} reached max={}",
                    cur_len,
                    max_len
                ));
            }
        }

        let res: redis::RedisResult<String> = redis::cmd("XADD")
            .arg(WriteJob::stream_key())
            .arg("*")
            .arg("payload")
            .arg(&payload)
            .query_async(&mut conn)
            .await;
        match res {
            Ok(_) => {
                let len: i64 = redis::cmd("XLEN").arg(WriteJob::stream_key()).query_async(&mut conn).await.unwrap_or(0);
                METRICS.write_queue_len.store(len.max(0) as u64, std::sync::atomic::Ordering::Relaxed);
                return Ok(len);
            }
            Err(e) => {
                if attempt >= retry_count {
                    return Err(anyhow!(e));
                }
                let jitter_ms: u64 = rand::rng().random_range(0..=60);
                let sleep_ms = ((attempt as u64) + 1) * 120 + jitter_ms;
                tokio::time::sleep(std::time::Duration::from_millis(sleep_ms)).await;
            }
        }
    }
    Err(anyhow!("enqueue failed unexpectedly"))
}

/// Why a job was not applied.
struct Failure {
    error: String,
    /// The same job may work later: the database was busy or away.
    passing: bool,
}

impl Failure {
    fn of(status: actix_web::http::StatusCode, error: String) -> Self {
        Failure { passing: status.is_server_error() || matches!(status.as_u16(), 408 | 429), error }
    }
}

async fn database_answers(state: &AppState) -> bool {
    matches!(tokio::time::timeout(std::time::Duration::from_secs(5), state.db.query("SELECT 1")).await, Ok(Ok(_)))
}

/// Apply one job. A refusal is final at once; a passing failure is tried again, and as long as the
/// database is away the job waits for it.
async fn run_job(state: Data<AppState>, payload: String) -> Outcome {
    let job = match serde_json::from_str::<WriteJob>(&payload) {
        Ok(j) => j,
        Err(e) => return Outcome::Dead { error: format!("invalid job payload: {}", e), record: serde_json::json!({ "raw": payload }) },
    };
    let mut attempt = 0usize;
    let error = loop {
        let failure = match execute_job(state.clone(), job.clone()).await {
            Ok(()) => {
                METRICS.record_queue_processed();
                return Outcome::Done;
            }
            Err(f) => f,
        };
        if !failure.passing {
            break failure.error;
        }
        if attempt == 0 {
            log_output("QUEUE", "EXEC-ERR", job.route.as_str(), format!("{}; trying again", failure.error), false);
        }
        while !database_answers(&state).await {
            if crate::shutdown::is_shutting_down() {
                return Outcome::Later;
            }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        if attempt >= *WRITE_EXEC_RETRY_MAX {
            break format!("{} (tried {} times)", failure.error, attempt + 1);
        }
        attempt += 1;
        let jitter: u64 = rand::rng().random_range(0..=100);
        tokio::time::sleep(std::time::Duration::from_millis((200u64 << attempt.min(8)).min(30_000) + jitter)).await;
        if crate::shutdown::is_shutting_down() {
            return Outcome::Later;
        }
    };
    METRICS.record_queue_failure();
    Outcome::Dead { error, record: serde_json::json!({ "route": job.route, "op": op_name(&job.op), "job": job }) }
}

/// Start the workers that apply queued writes.
pub fn start_consumer(state: Data<AppState>) {
    let number = |name: &str, default: usize| std::env::var(name).ok().and_then(|s| s.parse().ok()).unwrap_or(default);
    let settings = Settings {
        name: "QUEUE",
        queue: WriteJob::queue(),
        workers: number("WRITE_CONCURRENCY", 4),
        batch: number("WRITE_BATCH_SIZE", 32),
        claim_idle_ms: *WRITE_CLAIM_IDLE_MS,
        legacy: (WriteJob::legacy_queue_key(), Some(WriteJob::legacy_processing_pattern())),
    };
    let gauges = Gauges { len: &METRICS.write_queue_len, pending: &METRICS.write_queue_pending, dead: &METRICS.write_queue_dead };
    stream_worker::start(settings, gauges, move |payload| run_job(state.clone(), payload));
}

/// Build the synthetic request the service layer expects: same method/path as
/// the REST call and the caller's validated claims in the extensions (the
/// services' fast path), so rules.json, allowed_fields, formulas, details,
/// triggers, state machine and audit all apply exactly as for a direct call.
fn synthetic_request(method: actix_web::http::Method, path: &str, job: &WriteJob) -> actix_web::HttpRequest {
    use actix_web::HttpMessage;
    let mut builder = actix_web::test::TestRequest::default()
        .method(method)
        .uri(path)
        .insert_header(("content-type", "application/json"));
    // Replay audit headers captured at enqueue time (`X-Change-Reason`,
    // original `x-request-id`) so CPOB audit_trail rows keep reason + correlation.
    let mut has_request_id = false;
    for (k, v) in &job.headers {
        if k.eq_ignore_ascii_case("x-request-id") {
            has_request_id = true;
        }
        builder = builder.insert_header((k.as_str(), v.as_str()));
    }
    if !has_request_id {
        builder = builder.insert_header(("x-request-id", format!("queue-{}", job.enqueued_at)));
    }
    let req = builder.to_http_request();
    match (&job.claims, &job.actor_id) {
        (Some(c), _) => {
            req.extensions_mut().insert(c.clone());
        }
        (None, Some(actor)) => {
            // Legacy job (enqueued before claims were recorded): it was already
            // authorised when accepted, so run it as that actor with full rights.
            req.extensions_mut().insert(crate::auth::Claims { id: actor.clone(), ..crate::auth::Claims::default() });
        }
        (None, None) => {}
    }
    req
}

async fn response_error(resp: actix_web::HttpResponse) -> Failure {
    let status = resp.status();
    let body = actix_web::body::to_bytes(resp.into_body()).await.map(|b| String::from_utf8_lossy(&b).into_owned()).unwrap_or_default();
    Failure::of(status, format!("{} {}", status, body))
}

/// The status a direct request with this error would have got.
fn message_error(message: String) -> Failure {
    Failure::of(crate::error::ApiError::from_route_error(&message).status, message)
}

async fn execute_job(state: Data<AppState>, job: WriteJob) -> Result<(), Failure> {
    // Always resolve against the live registry so a hot reload applies to queued jobs too.
    let registry = crate::registry::snapshot();
    let schema = registry
        .schemas
        .get(&job.route)
        .cloned()
        .ok_or_else(|| Failure { error: format!("Schema not found for {}", job.route), passing: false })?;
    let empty_query = actix_web::web::Query(Value::Object(serde_json::Map::new()));
    let route = job.route.clone();

    match job.op.clone() {
        WriteOpKind::Post => {
            let req = synthetic_request(actix_web::http::Method::POST, &format!("/{}", route), &job);
            crate::nocode::services::data_create_service::process_insert_request(
                &state, &empty_query, &route, &schema, job.body.clone(), &req,
            )
            .await
            .map(|_| ())
            .map_err(|e| message_error(e.message))
        }
        ref op @ (WriteOpKind::Put { ref id } | WriteOpKind::Patch { ref id }) => {
            let id = id.clone();
            let method = match op {
                WriteOpKind::Patch { .. } => actix_web::http::Method::PATCH,
                _ => actix_web::http::Method::PUT,
            };
            let req = synthetic_request(method, &format!("/{}/{}", route, id), &job);
            let resp = crate::nocode::services::data_update_service::process_update_request(
                &state,
                &empty_query,
                &route,
                &schema,
                &registry.ref_foreign_keys,
                job.body.clone(),
                actix_web::web::Path::from(id),
                &req,
            )
            .await;
            if resp.status().is_success() { Ok(()) } else { Err(response_error(resp).await) }
        }
        WriteOpKind::Delete { id } => {
            let req = synthetic_request(actix_web::http::Method::DELETE, &format!("/{}/{}", route, id), &job);
            crate::nocode::services::data_delete_service::process_delete_request(
                state.clone(),
                empty_query,
                route,
                schema,
                registry.ref_foreign_keys.clone(),
                id,
                req,
            )
            .await
            .map(|_| ())
            .map_err(message_error)
        }
    }
}

#[cfg(test)]
mod failure_tests {
    use super::*;

    #[test]
    fn only_passing_failures_are_repeated() {
        for (text, passing) in [
            ("Error executing query: database is locked", true),
            ("Error executing database query: deadlock detected", true),
            ("Error executing query: duplicate entry 'A' for key 'code'", false),
            ("Unauthorized: Rule not defined for endpoint: /x", false),
        ] {
            assert_eq!(message_error(text.into()).passing, passing, "{text}");
        }
    }
}

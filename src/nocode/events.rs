//! `GET /events`: Server-Sent Events that tell a client which records changed, so it can reload
//! them. The records themselves are not sent; the client reads them with its own rights.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use actix_web::{HttpResponse, http::StatusCode, web};
use futures_util::StreamExt;
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::broadcast;

use crate::auth::Claims;
use crate::database::state::AppState;

const CHANNEL: &str = "flx:events";
const PING_SECS: u64 = 25;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Change {
    pub entity: String,
    /// `create`, `update`, `delete`, or `change` for a side effect of another write.
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Envelope {
    from: String,
    change: Change,
}

static BUS: Lazy<broadcast::Sender<Arc<Change>>> = Lazy::new(|| broadcast::channel(1024).0);
static ME: Lazy<String> = Lazy::new(crate::auth::new_jti);
static OPEN: AtomicUsize = AtomicUsize::new(0);
static MAX_OPEN: Lazy<usize> = Lazy::new(|| std::env::var("SSE_MAX_CONNECTIONS").ok().and_then(|v| v.parse().ok()).unwrap_or(1000));

/// `action` that tells the other replicas to read the configuration again.
const CONFIG: &str = "config";

/// The configuration directory changed; replicas that share it reload.
pub fn announce_config(state: &AppState) {
    send(state, "*", CONFIG, None);
}

const KEYS: &str = "api_keys";

/// API keys changed; the other replicas read them again.
pub fn announce_keys(state: &AppState) {
    if state.is_cachedb {
        send(state, "*", KEYS, None);
    }
}

/// Announce a committed change to the streams of every replica.
pub fn publish(state: &AppState, entity: &str, action: &str, id: Option<&str>) {
    if *MAX_OPEN > 0 {
        send(state, entity, action, id);
    }
}

fn send(state: &AppState, entity: &str, action: &str, id: Option<&str>) {
    let change = Change { entity: entity.into(), action: action.into(), id: id.map(str::to_string) };
    if state.is_cachedb {
        let message = serde_json::to_string(&Envelope { from: ME.clone(), change: change.clone() }).unwrap_or_default();
        tokio::spawn(async move {
            let send = async {
                let mut conn = crate::database::redis::get_connection().await?;
                redis::cmd("PUBLISH").arg(CHANNEL).arg(message).query_async::<()>(&mut conn).await?;
                Ok::<(), anyhow::Error>(())
            };
            let _ = tokio::time::timeout(Duration::from_secs(2), send).await;
        });
    }
    if action != KEYS {
        let _ = BUS.send(Arc::new(change));
    }
}

/// Receive the changes made on other replicas.
pub fn start_relay(state: web::Data<AppState>) {
    crate::workers::spawn("events", Duration::from_secs(120), move || {
        let state = state.clone();
        async move {
            loop {
                let state = &state;
                let listen = async move {
                    let client = crate::database::redis::get_manager().await?;
                    let mut pubsub = client.get_async_pubsub().await?;
                    pubsub.subscribe(CHANNEL).await?;
                    let mut messages = pubsub.on_message();
                    loop {
                        crate::workers::beat("events");
                        let message = match tokio::time::timeout(Duration::from_secs(30), messages.next()).await {
                            Ok(Some(message)) => message,
                            Ok(None) => break,
                            Err(_) => continue,
                        };
                        let Ok(text) = message.get_payload::<String>() else { continue };
                        if let Ok(envelope) = serde_json::from_str::<Envelope>(&text)
                            && envelope.from != *ME
                        {
                            if envelope.change.action == CONFIG
                                && let Err(e) = crate::registry::reload(state).await
                            {
                                crate::log::log_output("ERROR", "CONFIG-RELOAD", "relay", e, true);
                            }
                            if envelope.change.action == KEYS {
                                if let Err(e) = crate::api_keys::sync(state).await {
                                    crate::log::log_output("ERROR", "API-KEYS", "relay", e.to_string(), true);
                                }
                                continue;
                            }
                            let _ = BUS.send(Arc::new(envelope.change));
                        }
                    }
                    Ok::<(), anyhow::Error>(())
                };
                if let Err(e) = listen.await {
                    crate::log::log_output("WARN", "EVENTS", "relay", format!("{}", e), true);
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    });
}

/// May the caller follow `route`? `Some(false)`: yes, but not which record changed, because a row
/// filter applies to them.
fn sees(state: &AppState, claims: Option<&Claims>, route: &str) -> Option<bool> {
    let schema = crate::registry::schema(route).filter(|s| s.get.enable_method)?;
    let claims = if state.is_anonymous(route, "GET") {
        None
    } else {
        crate::auth::check_read_access(claims?, route).ok()?;
        claims
    };
    let path = format!("/{}", route);
    Some(crate::nocode::row_scope::Scope::of(&schema, claims, &[(&path, "GET")]).is_none())
}

/// Counts one open stream.
struct Slot;

impl Slot {
    fn take() -> Option<Slot> {
        OPEN.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| (n < *MAX_OPEN).then_some(n + 1)).ok().map(|_| Slot)
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        OPEN.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Stream {
    state: web::Data<AppState>,
    claims: Option<Claims>,
    /// Empty = every route the caller may read.
    wanted: BTreeSet<String>,
    changes: broadcast::Receiver<Arc<Change>>,
    ticks: u64,
    _slot: Slot,
}

fn frame(event: &str, data: &serde_json::Value) -> web::Bytes {
    web::Bytes::from(format!("event: {}\ndata: {}\n\n", event, data))
}

impl Stream {
    fn is_over(&self) -> bool {
        crate::shutdown::is_shutting_down()
            || self.claims.as_ref().is_some_and(|c| crate::auth::is_revoked(c) || (c.exp > 0 && (c.exp as i64) <= chrono::Utc::now().timestamp()))
    }

    async fn next(&mut self) -> Option<web::Bytes> {
        loop {
            if self.is_over() {
                return None;
            }
            match tokio::time::timeout(Duration::from_secs(1), self.changes.recv()).await {
                Ok(Ok(change)) => {
                    if !self.wanted.is_empty() && !self.wanted.contains(&change.entity) {
                        continue;
                    }
                    let Some(with_id) = sees(&self.state, self.claims.as_ref(), &change.entity) else { continue };
                    let mut data = json!({ "entity": change.entity, "action": change.action });
                    if let Some(id) = change.id.as_ref().filter(|_| with_id) {
                        data["id"] = json!(id);
                    }
                    return Some(frame("change", &data));
                }
                Ok(Err(broadcast::error::RecvError::Lagged(missed))) => return Some(frame("reset", &json!({ "missed": missed }))),
                Ok(Err(broadcast::error::RecvError::Closed)) => return None,
                Err(_) => {
                    self.ticks += 1;
                    if self.ticks.is_multiple_of(PING_SECS) {
                        return Some(web::Bytes::from_static(b": ping\n\n"));
                    }
                }
            }
        }
    }
}

/// `entities` is the comma-separated `?entity=`; empty = every route the caller may read.
pub fn open(state: web::Data<AppState>, claims: Option<Claims>, entities: &str) -> HttpResponse {
    let refuse = |status: StatusCode, message: String| {
        crate::error::ApiError { status, code: crate::error::code_for(status, &message), message, detail: None }.respond()
    };
    let wanted: BTreeSet<String> = entities.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();
    if let Some(hidden) = wanted.iter().find(|r| sees(&state, claims.as_ref(), r).is_none()) {
        return refuse(StatusCode::FORBIDDEN, format!("'{}' is not an entity you can read", hidden));
    }
    let Some(slot) = Slot::take() else {
        return refuse(StatusCode::SERVICE_UNAVAILABLE, "Too many open event streams".into());
    };
    let stream = Stream { state, claims, wanted, changes: BUS.subscribe(), ticks: 0, _slot: slot };
    let hello = web::Bytes::from_static(b"retry: 3000\nevent: ready\ndata: {}\n\n");
    let changes = futures_util::stream::unfold(stream, |mut s| async move { s.next().await.map(|bytes| (bytes, s)) });
    let body = futures_util::stream::once(async move { hello }).chain(changes).map(Ok::<_, actix_web::Error>);
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .insert_header(("cache-control", "no-cache"))
        .insert_header(("x-accel-buffering", "no"))
        .insert_header(actix_web::http::header::ContentEncoding::Identity)
        .streaming(body)
}

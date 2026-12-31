//! Transactional outbox for webhooks and e-mails.
//!
//! A write that matches an entity's `webhooks[]`, or an action of type `webhook` or `email`,
//! inserts one row into
//! `flx_outbox` **inside the same database transaction** as the business
//! change, so the event exists if and only if the change was committed. A
//! background worker then delivers pending rows over HTTP or SMTP with exponential
//! backoff. The request that caused the change never waits for a third party.
//!
//! Claiming is done with a conditional `UPDATE … WHERE status = 'pending'`
//! (rows affected == 1), which is correct on every supported dialect and with
//! several API replicas polling the same table.

use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::database::state::AppState;
use crate::log::log_output;
use crate::metrics::METRICS;
use crate::model::{Column, PrimaryKey, TableSchema, Webhook};
use crate::nocode::email_queue::EmailJob;
use crate::storage::ast::{Filter as QF, Query as QQ, Val as QV};
use crate::storage::traits::TxStore;

pub const TABLE: &str = "flx_outbox";

/// Schema of the outbox table (string timestamps keep it dialect-neutral; ISO-8601
/// UTC strings compare correctly as text).
pub fn table_schema() -> TableSchema {
    let col = |name: &str, type_data: &str, nullable: bool| Column {
        name: name.into(),
        type_data: type_data.into(),
        nullable,
        ..Default::default()
    };
    let mut t = TableSchema { table: TABLE.into(), ..Default::default() };
    t.primary_key = PrimaryKey { columns: vec!["id".into()] };
    t.columns = vec![
        Column { name: "id".into(), type_data: "bigint".into(), auto_increment: true, nullable: false, ..Default::default() },
        col("kind", "varchar(30)", false),
        col("entity", "varchar(120)", false),
        col("event", "varchar(30)", false),
        col("target", "varchar(2048)", false),
        col("headers", "text", true),
        col("payload", "text", false),
        col("status", "varchar(20)", false),
        col("attempts", "int", false),
        col("next_attempt_at", "varchar(40)", false),
        col("last_error", "text", true),
        col("sent_at", "varchar(40)", true),
    ];
    t.indexes = vec![crate::model::Index {
        name: "idx_outbox_status_next".into(),
        columns: vec!["status".into(), "next_attempt_at".into()],
        unique: false,
    }];
    t.auto_generate = true;
    t
}

fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Webhooks of `schema` that fire for `event` (`on_create` / `on_update` / `on_delete`).
pub fn matching<'a>(schema: &'a TableSchema, event: &str) -> Vec<&'a Webhook> {
    schema
        .webhooks
        .iter()
        .filter(|w| !w.url.trim().is_empty() && (w.event == "*" || w.event.eq_ignore_ascii_case(event)))
        .collect()
}

/// Reserved key in `headers`: the environment variable that holds the signing secret.
const SECRET_KEY: &str = "$secret_env";

/// What happened, as the receiver of a webhook sees it.
#[derive(Clone, Copy)]
pub struct Event<'a> {
    pub route: &'a str,
    pub table: &'a str,
    pub event: &'a str,
    pub id: &'a str,
    pub actor_id: Option<&'a str>,
    pub record: &'a Map<String, Value>,
    pub old_record: Option<&'a Map<String, Value>>,
}

impl Event<'_> {
    fn payload(&self) -> Value {
        let shown = |m: &Map<String, Value>| {
            let mut m = m.clone();
            if self.table == "flx_users" {
                m.remove("password");
            }
            Value::Object(m)
        };
        json!({
            "event": self.event,
            "entity": self.route,
            "table": self.table,
            "id": self.id,
            "actor_id": self.actor_id,
            "at": now_iso(),
            "record": shown(self.record),
            "old_record": self.old_record.map(shown),
        })
    }
}

/// Where a webhook goes.
pub struct Target<'a> {
    pub url: &'a str,
    pub headers: &'a std::collections::BTreeMap<String, String>,
    pub secret_env: Option<&'a str>,
}

async fn put(tx: &mut (dyn TxStore + '_), kind: &str, entity: &str, event: &str, target: &str, headers: Value, payload: String) -> anyhow::Result<()> {
    let doc = json!({
        "kind": kind,
        "entity": entity,
        "event": event.chars().take(30).collect::<String>(),
        "target": target,
        "headers": headers.to_string(),
        "payload": payload,
        "status": "pending",
        "attempts": 0,
        "next_attempt_at": now_iso(),
    });
    tx.insert(TABLE, doc).await?;
    Ok(())
}

/// Insert one outbox row per matching webhook, inside `tx`.
#[allow(clippy::too_many_arguments)]
pub async fn enqueue_in_tx(
    tx: &mut (dyn TxStore + '_),
    schema: &TableSchema,
    route: &str,
    event: &str,
    id: &str,
    actor_id: Option<&str>,
    record: &Map<String, Value>,
    old_record: Option<&Map<String, Value>>,
) -> anyhow::Result<usize> {
    let hooks = matching(schema, event);
    let event = Event { route, table: &schema.table, event, id, actor_id, record, old_record };
    for hook in &hooks {
        let target = Target { url: &hook.url, headers: &hook.headers, secret_env: hook.secret_env.as_deref() };
        enqueue_direct_in_tx(&mut *tx, &event, &target, None).await?;
    }
    Ok(hooks.len())
}

/// Insert a single outbox row for an explicit URL inside `tx` (actions that declare `url`).
/// `body` replaces the standard payload.
pub async fn enqueue_direct_in_tx(tx: &mut (dyn TxStore + '_), event: &Event<'_>, target: &Target<'_>, body: Option<Value>) -> anyhow::Result<()> {
    let mut headers = json!(target.headers);
    if let Some(name) = target.secret_env.map(str::trim).filter(|n| !n.is_empty()) {
        headers[SECRET_KEY] = name.into();
    }
    let payload = body.unwrap_or_else(|| event.payload()).to_string();
    put(tx, "webhook", event.route, event.event, target.url.trim(), headers, payload).await
}

/// Insert an e-mail into the outbox inside `tx`; the worker hands it to the SMTP server.
pub async fn enqueue_email_in_tx(tx: &mut (dyn TxStore + '_), entity: &str, event: &str, job: &EmailJob) -> anyhow::Result<()> {
    let target: String = job.to.join(", ").chars().take(500).collect();
    put(tx, "email", entity, event, &target, json!({}), serde_json::to_string(job)?).await
}

fn backoff_secs(attempt: i64) -> i64 {
    (2i64.pow(attempt.clamp(0, 12) as u32) * 5).min(3600)
}

/// `t=<unix time>,v1=<hex HMAC-SHA256 of "<t>.<body>">`. The time lets the receiver refuse a
/// recorded request that is sent again.
pub fn signature(secret: &str, at: i64, payload: &str) -> String {
    use hmac::{Hmac, KeyInit, Mac};
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes keys of any length");
    mac.update(format!("{}.{}", at, payload).as_bytes());
    let hex: String = mac.finalize().into_bytes().iter().map(|b| format!("{:02x}", b)).collect();
    format!("t={},v1={}", at, hex)
}

async fn deliver(client: &reqwest::Client, id: i64, row: &Value) -> Result<(), String> {
    let text = |name: &str| row.get(name).and_then(Value::as_str).unwrap_or("");
    let payload = text("payload");
    if text("kind") == "email" {
        let job: EmailJob = serde_json::from_str(payload).map_err(|e| format!("invalid e-mail: {}", e))?;
        return crate::nocode::email_queue::deliver(&job).await.map_err(|e| e.to_string());
    }
    let mut req = client
        .post(text("target"))
        .header("Content-Type", "application/json")
        .header("User-Agent", "flexurio-webhook")
        .header("X-Flx-Event", text("event"))
        .header("X-Flx-Delivery", id.to_string());
    let mut secret_env = None;
    if let Ok(Value::Object(h)) = serde_json::from_str::<Value>(text("headers")) {
        for (k, v) in h {
            match v {
                Value::String(name) if k == SECRET_KEY => secret_env = Some(name),
                Value::String(v) => req = req.header(k, v),
                _ => {}
            }
        }
    }
    let secret = match &secret_env {
        Some(name) => Some(std::env::var(name).ok().filter(|s| !s.is_empty()).ok_or_else(|| format!("environment variable {} is not set", name))?),
        None => std::env::var("WEBHOOK_SECRET").ok().filter(|s| !s.is_empty()),
    };
    if let Some(secret) = secret {
        req = req.header("X-Flx-Signature", signature(&secret, chrono::Utc::now().timestamp(), payload));
    }
    let res = req.body(payload.to_string()).send().await.map_err(|e| e.to_string())?;
    if res.status().is_success() {
        Ok(())
    } else {
        Err(format!("HTTP {}", res.status()))
    }
}

/// Rows to deliver now: pending ones, and `sending` ones whose lease ran out because the
/// worker that claimed them died.
fn due_filter(now: &str) -> QF {
    QF::And(vec![
        QF::Or(vec![
            QF::Eq("status".into(), QV::Str("pending".into())),
            QF::Eq("status".into(), QV::Str("sending".into())),
        ]),
        QF::Lte("next_attempt_at".into(), QV::Str(now.into())),
    ])
}

/// Deliver one row, if this worker wins the claim, and record the result. The claim holds
/// for `lease_secs`; after that another worker may take the row over.
///
/// `false` when the receiver did not take it.
async fn process_row(state: &AppState, client: &reqwest::Client, row: &Value, max_attempts: i64, lease_secs: i64) -> bool {
    let id = row.get("id").and_then(|v| v.as_i64()).unwrap_or(0);
    let attempts = row.get("attempts").and_then(|v| v.as_i64()).unwrap_or(0);
    let target = row.get("target").and_then(|v| v.as_str()).unwrap_or("");

    // Claim: only one worker/replica wins the conditional update.
    let claimed = match state.store.begin_tx().await {
        Ok(mut tx) => {
            let lease_end = chrono::Utc::now() + chrono::Duration::seconds(lease_secs);
            let n = tx
                .update(
                    TABLE,
                    Some(QF::And(vec![QF::Eq("id".into(), QV::I64(id)), QF::Eq("attempts".into(), QV::I64(attempts)), due_filter(&now_iso())])),
                    json!({
                        "status": "sending",
                        "attempts": attempts + 1,
                        "next_attempt_at": lease_end.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    }),
                )
                .await
                .unwrap_or(0);
            tx.commit().await.is_ok() && n == 1
        }
        Err(_) => false,
    };
    if !claimed {
        return true;
    }

    let result = deliver(client, id, row).await;
    let patch = match &result {
        Ok(()) => {
            METRICS.record_outbox_sent();
            json!({ "status": "sent", "sent_at": now_iso(), "last_error": Value::Null })
        }
        Err(e) if attempts + 1 >= max_attempts => {
            METRICS.record_outbox_failed();
            log_output("ERROR", "OUTBOX", "FAILED", format!("id={} target={} giving up after {} attempts: {}", id, target, attempts + 1, e), true);
            json!({ "status": "failed", "last_error": e })
        }
        Err(e) => {
            let next = chrono::Utc::now() + chrono::Duration::seconds(backoff_secs(attempts + 1));
            json!({ "status": "pending", "last_error": e, "next_attempt_at": next.to_rfc3339_opts(chrono::SecondsFormat::Millis, true) })
        }
    };
    // `attempts` is unchanged only while the claim is still ours.
    let mine = QF::And(vec![QF::Eq("id".into(), QV::I64(id)), QF::Eq("attempts".into(), QV::I64(attempts + 1))]);
    if let Err(e) = state.store.update(TABLE, Some(mine), patch).await {
        log_output("WARN", "OUTBOX", "RESULT", format!("id={}: {}", id, e), true);
    }
    result.is_ok()
}

/// Deliver `rows`: several receivers at a time, and what one receiver gets in order. One that does
/// not answer is left alone until the next round, so that it does not hold up the others.
async fn process_rows(state: &AppState, client: &reqwest::Client, rows: Vec<Value>, limits: &Limits) {
    use futures_util::StreamExt;
    let mut by_target: Vec<(String, Vec<Value>)> = Vec::new();
    for row in rows {
        // E-mails all go to the same server.
        let target = if row["kind"] == "email" { "email" } else { row["target"].as_str().unwrap_or("") };
        match by_target.iter_mut().find(|(t, _)| t == target) {
            Some((_, list)) => list.push(row),
            None => by_target.push((target.to_string(), vec![row])),
        }
    }
    futures_util::stream::iter(by_target)
        .for_each_concurrent(limits.receivers, |(_, rows)| async move {
            let mut refused = 0;
            for row in &rows {
                if crate::shutdown::is_shutting_down() || refused == 3 {
                    return;
                }
                let taken = process_row(state, client, row, limits.max_attempts, limits.lease_secs).await;
                refused = if taken { 0 } else { refused + 1 };
                crate::workers::beat("outbox");
            }
        })
        .await;
}

#[derive(Clone, Copy)]
struct Limits {
    receivers: usize,
    max_attempts: i64,
    lease_secs: i64,
}

/// Remove deliveries that arrived long ago. Failed ones stay.
async fn prune(state: &AppState, days: i64) {
    let before = (chrono::Utc::now() - chrono::Duration::days(days)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let old = QF::And(vec![QF::Eq("status".into(), QV::Str("sent".into())), QF::Lt("sent_at".into(), QV::Str(before))]);
    if let Err(e) = state.store.delete(TABLE, Some(old)).await {
        log_output("WARN", "OUTBOX", "prune", e.to_string(), true);
    }
}

/// Poll `flx_outbox` and deliver due rows. One task per process; replicas
/// coordinate through the conditional claim.
pub fn start_worker(state: Arc<AppState>) {
    let poll_ms: u64 = std::env::var("OUTBOX_POLL_MS").ok().and_then(|s| s.parse().ok()).unwrap_or(1000).max(100);
    let batch: u32 = std::env::var("OUTBOX_BATCH").ok().and_then(|s| s.parse().ok()).unwrap_or(50).max(1);
    let max_attempts: i64 = std::env::var("OUTBOX_MAX_ATTEMPTS").ok().and_then(|s| s.parse().ok()).unwrap_or(20).max(1);
    let timeout_secs: u64 = std::env::var("OUTBOX_HTTP_TIMEOUT_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(10).max(1);
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(timeout_secs))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_default();
    let number = |name: &str, default: i64| std::env::var(name).ok().and_then(|s| s.parse().ok()).unwrap_or(default);
    let limits = Limits { receivers: number("OUTBOX_CONCURRENCY", 8).max(1) as usize, max_attempts, lease_secs: timeout_secs as i64 + 60 };
    let keep_days = number("OUTBOX_KEEP_DAYS", 30);
    log_output("OUTBOX", "START", "worker", format!("poll={}ms batch={} max_attempts={}", poll_ms, batch, max_attempts), true);

    crate::workers::spawn("outbox", std::time::Duration::from_secs(300), move || {
        let (state, client) = (state.clone(), client.clone());
        async move {
            let mut tick: u64 = 0;
            let mut pruned: Option<std::time::Instant> = None;
            loop {
                crate::workers::beat("outbox");
                if keep_days > 0 && pruned.is_none_or(|t| t.elapsed().as_secs() >= 3600) {
                    pruned = Some(std::time::Instant::now());
                    prune(&state, keep_days).await;
                }
                tokio::time::sleep(std::time::Duration::from_millis(poll_ms)).await;
                if crate::shutdown::is_shutting_down() {
                    break;
                }
                let _inflight = crate::shutdown::InflightGuard::new();
                tick += 1;
                let due = QQ::from(TABLE)
                    .select(["id", "kind", "event", "attempts", "target", "headers", "payload"])
                    .r#where(due_filter(&now_iso()))
                    .order_by("id", true)
                    .limit(batch);
                match state.store.query(&due).await {
                    Ok(rows) => process_rows(&state, &client, rows, &limits).await,
                    Err(e) => {
                        if tick % 60 == 1 {
                            log_output("WARN", "OUTBOX", "poll", format!("{}", e), true);
                        }
                    }
                }
                // Pending gauge every ~10 ticks.
                if tick.is_multiple_of(10) {
                    let q = QQ::from(TABLE).r#where(QF::Eq("status".into(), QV::Str("pending".into()))).agg_count_all("cnt");
                    if let Ok(rows) = state.store.query(&q).await {
                        let n = rows.first().and_then(|r| r.get("cnt")).and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))).unwrap_or(0);
                        METRICS.outbox_pending.store(n.max(0) as u64, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            }
        }
    });
}

// ── Administration ────────────────────────────────────────────────────────────

/// `GET /admin/outbox?status=&kind=&entity=&after=&limit=`, newest first. Headers are left out:
/// they may hold credentials. Returns the rows and the `after` of the next page.
pub async fn list(state: &AppState, params: &std::collections::HashMap<String, String>) -> anyhow::Result<(Vec<Value>, Option<i64>)> {
    let number = |name: &str| params.get(name).and_then(|v| v.parse::<i64>().ok());
    let limit = number("limit").unwrap_or(50).clamp(1, 500);
    let mut filter = selection(params, &["status", "kind", "entity", "event"]);
    if let Some(after) = number("after") {
        filter.push(QF::Lt("id".into(), QV::I64(after)));
    }
    let mut q = QQ::from(TABLE)
        .select(["id", "kind", "entity", "event", "target", "status", "attempts", "next_attempt_at", "last_error", "sent_at"])
        .order_by("id", false)
        .limit(limit as u32);
    if !filter.is_empty() {
        q = q.r#where(QF::And(filter));
    }
    let rows = state.store.query(&q).await?;
    let next = (rows.len() as i64 == limit).then(|| rows.last().and_then(|r| r["id"].as_i64())).flatten();
    Ok((rows, next))
}

pub async fn get(state: &AppState, id: i64) -> anyhow::Result<Option<Value>> {
    let q = QQ::from(TABLE).select(["*"]).r#where(QF::Eq("id".into(), QV::I64(id))).limit(1);
    let Some(mut row) = state.store.query(&q).await?.into_iter().next() else { return Ok(None) };
    if let Some(m) = row.as_object_mut() {
        m.remove("headers");
        if let Some(payload) = m.get("payload").and_then(Value::as_str).and_then(|p| serde_json::from_str::<Value>(p).ok()) {
            m.insert("payload".into(), payload);
        }
    }
    Ok(Some(row))
}

/// Send again: one delivery, or every failed one that matches `kind`, `entity` and `event`.
/// Returns how many were queued.
pub async fn replay(state: &AppState, id: Option<i64>, params: &std::collections::HashMap<String, String>) -> anyhow::Result<u64> {
    let status = |s: &str| QF::Eq("status".into(), QV::Str(s.into()));
    let filter = match id {
        Some(id) => vec![QF::Eq("id".into(), QV::I64(id)), QF::Or(vec![status("failed"), status("sent")])],
        None => [vec![status("failed")], selection(params, &["kind", "entity", "event"])].concat(),
    };
    let again = json!({ "status": "pending", "attempts": 0, "next_attempt_at": now_iso(), "last_error": Value::Null, "sent_at": Value::Null });
    state.store.update(TABLE, Some(QF::And(filter)), again).await
}

fn selection(params: &std::collections::HashMap<String, String>, keys: &[&str]) -> Vec<QF> {
    keys.iter()
        .filter_map(|k| params.get(*k).filter(|v| !v.is_empty()).map(|v| QF::Eq(k.to_string(), QV::Str(v.clone()))))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_and_caps() {
        assert_eq!(backoff_secs(1), 10);
        assert_eq!(backoff_secs(2), 20);
        assert_eq!(backoff_secs(12), 3600);
        assert_eq!(backoff_secs(50), 3600);
    }

    #[test]
    fn signature_is_hmac_sha256() {
        // echo -n '1700000000.{"a":1}' | openssl dgst -sha256 -hmac secret
        assert_eq!(signature("secret", 1_700_000_000, "{\"a\":1}"), "t=1700000000,v1=49f24e537407743fa4a0242bb63b94b9a47ee99cbbe071ccd8a22550ae411686");
    }

    #[test]
    #[allow(clippy::field_reassign_with_default)]
    fn matching_filters_by_event() {
        let mut t = TableSchema::default();
        t.webhooks = vec![
            Webhook { event: "on_create".into(), url: "https://a".into(), ..Default::default() },
            Webhook { event: "*".into(), url: "https://b".into(), ..Default::default() },
            Webhook { event: "on_delete".into(), url: "".into(), ..Default::default() },
        ];
        assert_eq!(matching(&t, "on_create").len(), 2);
        assert_eq!(matching(&t, "on_update").len(), 1);
        assert_eq!(matching(&t, "on_delete").len(), 1, "blank url is skipped, wildcard stays");
    }

    #[test]
    fn outbox_schema_is_consistent() {
        let t = table_schema();
        assert_eq!(t.table, TABLE);
        assert!(t.columns.iter().any(|c| c.name == "next_attempt_at"));
        assert!(t.auto_generate);
    }
}

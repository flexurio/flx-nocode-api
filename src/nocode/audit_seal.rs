//! Seals of the audit trail (`flx_audit_seals`).
//!
//! A worker takes the rows of `flx_audit_trail` in blocks and writes an HMAC over their content and
//! the seal before. Whoever changes, removes or slips in a row in the database, without the key,
//! breaks the chain, which `GET /admin/audit/verify` finds. Writes do not wait for each other.
//!
//! Each seal also goes to the log and to `LOC_AUDIT`: compare the last one there with the answer of
//! the check to see that nothing was cut off at the end.
//!
//! With `AUDIT_KEEP_DAYS` whole blocks are removed when they are that old. Their seals stay.

use std::sync::Arc;
use std::time::Duration;

use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::AppState;
use crate::model::{Column, PrimaryKey, TableSchema};
use crate::nocode::audit_trail::{self, value_to_audit_text};
use crate::storage::ast::{Filter, Query, Val};

pub const TABLE: &str = "flx_audit_seals";
const BLOCK: u32 = 1000;
const FIELDS: [&str; 13] = [
    "id", "entity", "table_name", "record_id", "action", "column_name", "old_value", "new_value", "actor_id",
    "actor_custom", "reason", "request_id", "at",
];

pub fn table_schema() -> TableSchema {
    let col = |name: &str, type_data: &str, nullable: bool| Column { name: name.into(), type_data: type_data.into(), nullable, ..Default::default() };
    TableSchema {
        table: TABLE.into(),
        primary_key: PrimaryKey { columns: vec!["id".into()] },
        columns: vec![
            col("id", "bigint", false),
            col("last_row", "bigint", false),
            col("row_count", "int", false),
            col("digest", "varchar(64)", false),
            col("seal", "varchar(64)", false),
            col("sealed_at", "varchar(40)", false),
            col("purged_at", "varchar(40)", true),
            col("purge_seal", "varchar(64)", true),
        ],
        auto_generate: true,
        ..Default::default()
    }
}

/// `AUDIT_SEAL_KEY`, or else `ENCRYPT_KEY`; then the keys that were in use before.
fn keys() -> Vec<Vec<u8>> {
    let list = |name: &str| -> Vec<Vec<u8>> {
        let value = std::env::var(name).unwrap_or_default();
        value.split(',').map(str::trim).filter(|k| !k.is_empty()).map(|k| k.as_bytes().to_vec()).collect()
    };
    let own = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty()).map(String::into_bytes);
    let Some(current) = own("AUDIT_SEAL_KEY").or_else(|| own("ENCRYPT_KEY")) else { return Vec::new() };
    let mut keys = vec![current];
    keys.extend(own("ENCRYPT_KEY"));
    keys.extend(["AUDIT_SEAL_KEY_PREVIOUS", "ENCRYPT_KEY_PREVIOUS"].into_iter().flat_map(list));
    keys
}

fn env_secs(name: &str, default: i64) -> i64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default).max(0)
}

fn stamp(at: chrono::DateTime<chrono::Utc>) -> String {
    at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

fn mac(key: &[u8], parts: &[&str]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes keys of any length");
    mac.update(json!(parts).to_string().as_bytes());
    hex(&mac.finalize().into_bytes())
}

fn digest(rows: &[Value]) -> String {
    let mut hash = Sha256::new();
    for row in rows {
        let fields: Vec<Option<String>> = FIELDS.iter().map(|f| value_to_audit_text(row.get(*f))).collect();
        hash.update(json!(fields).to_string().as_bytes());
        hash.update(b"\n");
    }
    hex(&hash.finalize())
}

fn int(row: &Value, field: &str) -> i64 {
    match row.get(field) {
        Some(Value::String(s)) => s.parse().unwrap_or(0),
        Some(v) => v.as_i64().unwrap_or(0),
        None => 0,
    }
}

fn text<'a>(row: &'a Value, field: &str) -> &'a str {
    row.get(field).and_then(Value::as_str).unwrap_or("")
}

struct Seal {
    id: i64,
    last_row: i64,
    count: i64,
    digest: String,
    at: String,
}

impl Seal {
    fn compute(&self, key: &[u8], before: &str) -> String {
        mac(key, &["seal", before, &self.id.to_string(), &self.last_row.to_string(), &self.count.to_string(), &self.digest, &self.at])
    }
}

/// Rows after `after`, up to and including `last` when given.
async fn rows(state: &AppState, after: i64, last: Option<i64>, limit: u32) -> anyhow::Result<Vec<Value>> {
    let mut filter = vec![Filter::Gt("id".into(), Val::I64(after))];
    filter.extend(last.map(|last| Filter::Lte("id".into(), Val::I64(last))));
    state.store.query(&Query::from(audit_trail::TABLE).r#where(Filter::And(filter)).order_by("id", true).limit(limit)).await
}

async fn last_seal(state: &AppState) -> anyhow::Result<Option<Value>> {
    Ok(state.store.query(&Query::from(TABLE).order_by("id", false).limit(1)).await?.into_iter().next())
}

/// Seal one block. `false`: there is nothing (more) to seal.
async fn seal_block(state: &AppState, key: &[u8]) -> anyhow::Result<bool> {
    let before = last_seal(state).await?.unwrap_or(Value::Null);
    let mut block = rows(state, int(&before, "last_row"), None, BLOCK).await?;
    // Younger rows wait: a transaction with a lower id may not have committed yet.
    let limit = stamp(chrono::Utc::now() - chrono::Duration::seconds(env_secs("AUDIT_SEAL_DELAY_SECS", 3600)));
    if let Some(young) = block.iter().position(|r| text(r, "at") > limit.as_str()) {
        block.truncate(young);
    }
    let Some(last) = block.last() else { return Ok(false) };
    let seal = Seal {
        id: int(&before, "id") + 1,
        last_row: int(last, "id"),
        count: block.len() as i64,
        digest: digest(&block),
        at: stamp(chrono::Utc::now()),
    };
    let value = seal.compute(key, text(&before, "seal"));
    let row = json!({
        "id": seal.id, "last_row": seal.last_row, "row_count": seal.count, "digest": seal.digest, "seal": value, "sealed_at": seal.at,
    });
    state.store.insert(TABLE, row).await?;
    tracing::info!(target: "flx::audit", seal = seal.id, last_row = seal.last_row, value = %value, "audit trail sealed");
    note("AUDIT_SEAL", &format!("{}:{}", seal.id, value));
    Ok(true)
}

fn note(action: &str, what: &str) {
    crate::audit::write_audit(&crate::audit::AuditEntry {
        at: chrono::Local::now().to_rfc3339(),
        actor_id: "system".to_string(),
        action,
        route: TABLE,
        id: Some(what),
        ip: None,
    });
}

/// Remove the rows of the oldest block when it is older than `AUDIT_KEEP_DAYS`.
async fn purge_block(state: &AppState, key: &[u8], days: i64) -> anyhow::Result<bool> {
    let oldest = Query::from(TABLE).r#where(Filter::IsNull("purged_at".into())).order_by("id", true).limit(1);
    let Some(seal) = state.store.query(&oldest).await?.into_iter().next() else { return Ok(false) };
    if text(&seal, "sealed_at") > stamp(chrono::Utc::now() - chrono::Duration::days(days)).as_str() {
        return Ok(false);
    }
    let (id, at) = (int(&seal, "id"), stamp(chrono::Utc::now()));
    let mark = mac(key, &["purge", &id.to_string(), &at]);
    let mut tx = state.store.begin_tx().await?;
    let work = async {
        tx.update(TABLE, Some(Filter::Eq("id".into(), Val::I64(id))), json!({ "purged_at": at, "purge_seal": mark })).await?;
        tx.delete(audit_trail::TABLE, Some(Filter::Lte("id".into(), Val::I64(int(&seal, "last_row"))))).await
    }
    .await;
    if let Err(e) = work {
        let _ = tx.rollback().await;
        return Err(e);
    }
    tx.commit().await?;
    note("AUDIT_PURGE", &format!("{}:{} rows", id, int(&seal, "row_count")));
    Ok(true)
}

async fn work(state: &Arc<AppState>, key: &[u8]) -> anyhow::Result<()> {
    let Some(lease) = crate::nocode::sequences::Lease::acquire(&state.store, "audit-seal", 120).await? else { return Ok(()) };
    let days = env_secs("AUDIT_KEEP_DAYS", 0);
    let result = async {
        while !crate::shutdown::is_shutting_down() && seal_block(state, key).await? {
            crate::workers::beat("audit_seal");
        }
        while days > 0 && !crate::shutdown::is_shutting_down() && purge_block(state, key, days).await? {
            crate::workers::beat("audit_seal");
        }
        Ok(())
    }
    .await;
    lease.release().await;
    result
}

pub fn start(state: Arc<AppState>) {
    let Some(key) = keys().into_iter().next() else {
        crate::log::log_output("WARN", "AUDIT", "seal", "neither AUDIT_SEAL_KEY nor ENCRYPT_KEY is set: the audit trail is not sealed".into(), true);
        return;
    };
    let pause = Duration::from_secs(env_secs("AUDIT_SEAL_EVERY_SECS", 60).max(1) as u64);
    crate::workers::spawn("audit_seal", pause + Duration::from_secs(600), move || {
        let (state, key) = (state.clone(), key.clone());
        async move {
            while !crate::shutdown::is_shutting_down() {
                crate::workers::beat("audit_seal");
                if let Err(e) = work(&state, &key).await {
                    crate::log::log_output("WARN", "AUDIT", "seal", e.to_string(), true);
                }
                tokio::time::sleep(pause).await;
            }
        }
    });
}

/// Compare the audit trail with its seals, starting after seal `from`.
pub async fn verify(state: &AppState, from: i64) -> anyhow::Result<Value> {
    let keys = keys();
    anyhow::ensure!(!keys.is_empty(), "AUDIT_SEAL_KEY is not set");
    let mut problems: Vec<Value> = Vec::new();
    let (mut checked, mut checked_rows, mut purged) = (0i64, 0i64, 0i64);
    let mut before = Value::Null;
    if from > 0 {
        before = state.store.query(&Query::from(TABLE).r#where(Filter::Eq("id".into(), Val::I64(from)))).await?.into_iter().next()
            .ok_or_else(|| anyhow::anyhow!("there is no seal {}", from))?;
    }
    loop {
        let next = Query::from(TABLE).r#where(Filter::Gt("id".into(), Val::I64(int(&before, "id")))).order_by("id", true).limit(200);
        let seals = state.store.query(&next).await?;
        if seals.is_empty() {
            break;
        }
        for row in seals {
            let seal = Seal {
                id: int(&row, "id"),
                last_row: int(&row, "last_row"),
                count: int(&row, "row_count"),
                digest: text(&row, "digest").into(),
                at: text(&row, "sealed_at").into(),
            };
            let mut wrong = |what: &str| problems.push(json!({ "seal": seal.id, "after_row": int(&before, "last_row"), "last_row": seal.last_row, "problem": what }));
            if seal.id != int(&before, "id") + 1 {
                wrong("seals before this one are missing");
            }
            if !keys.iter().any(|key| seal.compute(key, text(&before, "seal")) == text(&row, "seal")) {
                wrong("the seal does not match: it was changed, or made with another key");
            }
            let at = text(&row, "purged_at");
            if !at.is_empty() {
                purged += 1;
                if !keys.iter().any(|key| mac(key, &["purge", &seal.id.to_string(), at]) == text(&row, "purge_seal")) {
                    wrong("the rows were not removed by the server");
                }
            } else {
                let found = rows(state, int(&before, "last_row"), Some(seal.last_row), BLOCK + 1).await?;
                if found.len() as i64 != seal.count {
                    wrong(&format!("{} rows were sealed, {} are there", seal.count, found.len()));
                } else if digest(&found) != seal.digest {
                    wrong("the content of a row was changed");
                }
                checked_rows += found.len() as i64;
            }
            checked += 1;
            before = row;
        }
        if problems.len() >= 20 {
            break;
        }
    }
    let open = rows(state, int(&before, "last_row"), None, BLOCK).await?;
    Ok(json!({
        "valid": problems.is_empty(),
        "problems": problems,
        "seals": checked, "purged_seals": purged, "rows": checked_rows,
        "last_seal": (!before.is_null()).then(|| json!({ "id": int(&before, "id"), "last_row": int(&before, "last_row"), "seal": text(&before, "seal"), "sealed_at": text(&before, "sealed_at") })),
        "unsealed": !open.is_empty(),
    }))
}

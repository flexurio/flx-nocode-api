use once_cell::sync::Lazy;
use serde::Serialize;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use tokio::sync::mpsc::{channel, Sender};
use tokio::sync::oneshot;

#[derive(Serialize)]
pub struct AuditEntry<'a> {
    pub at: String,
    pub actor_id: String,
    pub action: &'a str,
    pub route: &'a str,
    pub id: Option<&'a str>,
    pub ip: Option<&'a str>,
}

enum AuditMsg {
    Line(String),
    /// Flush buffered lines to disk and reply when done (used at shutdown).
    Flush(oneshot::Sender<()>),
}

static AUDIT_CHANNEL: Lazy<Sender<AuditMsg>> = Lazy::new(|| {
    let (tx, mut rx) = channel::<AuditMsg>(65536);

    // Spawn background dedicated writer task
    tokio::spawn(async move {
        let loc = std::env::var("LOC_AUDIT").unwrap_or_else(|_| "audit".to_string());
        let path = std::path::Path::new(&loc);
        if let Some(parent) = path.parent().filter(|p| !p.exists()) {
            let _ = std::fs::create_dir_all(parent);
        }
        let file_path = if path.is_dir() {
            path.join("events.log")
        } else {
            path.to_path_buf()
        };

        let file = match OpenOptions::new()
            .create(true)
            .append(true)
            .open(&file_path)
        {
            Ok(f) => f,
            Err(e) => {
                tracing::error!("LOC_AUDIT {}: {}; audit lines go to the log instead", file_path.display(), e);
                while let Some(msg) = rx.recv().await {
                    match msg {
                        AuditMsg::Line(line) => tracing::warn!(target: "flx::audit", "{}", line),
                        AuditMsg::Flush(done) => {
                            let _ = done.send(());
                        }
                    }
                }
                return;
            }
        };

        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        let mut count = 0;

        while let Some(msg) = rx.recv().await {
            match msg {
                AuditMsg::Line(line) => {
                    if let Err(e) = writeln!(writer, "{}", line) {
                        lost(&line, &e.to_string());
                    }
                    count += 1;
                    // Flush after every 100 messages or if channel is currently empty
                    if count >= 100 || rx.is_empty() {
                        let _ = writer.flush();
                        count = 0;
                    }
                }
                AuditMsg::Flush(done) => {
                    let _ = writer.flush();
                    count = 0;
                    let _ = done.send(());
                }
            }
        }
        let _ = writer.flush();
    });

    tx
});

static LOST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Lines that did not reach the audit file (`flx_audit_file_lost`). They are in the log.
pub fn lost_lines() -> u64 {
    LOST.load(std::sync::atomic::Ordering::Relaxed)
}

fn lost(line: &str, why: &str) {
    LOST.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    tracing::error!(target: "flx::audit", reason = %why, "not written to LOC_AUDIT: {}", line);
}

fn send(line: String) {
    use tokio::sync::mpsc::error::TrySendError;
    match AUDIT_CHANNEL.try_send(AuditMsg::Line(line)) {
        Ok(()) => {}
        Err(TrySendError::Full(AuditMsg::Line(line))) => lost(&line, "the writer is too slow"),
        Err(TrySendError::Closed(AuditMsg::Line(line))) => lost(&line, "the writer has stopped"),
        Err(_) => {}
    }
}

pub fn write_audit(entry: &AuditEntry<'_>) {
    if let Ok(json) = serde_json::to_string(entry) {
        send(json);
    }
}

/// Like [`write_audit`] but merges the keys of `extra` (a JSON object) into
/// the audit line, e.g. `{"schedule": "capa_overdue", "trigger": "cron",
/// "error": "..."}`. Keys already present in `entry` are not overwritten.
pub fn write_audit_with(entry: &AuditEntry<'_>, extra: serde_json::Value) {
    let Ok(serde_json::Value::Object(mut base)) = serde_json::to_value(entry) else { return };
    if let serde_json::Value::Object(map) = extra {
        for (k, v) in map {
            base.entry(k).or_insert(v);
        }
    }
    if let Ok(json) = serde_json::to_string(&base) {
        send(json);
    }
}

/// Flush every buffered audit line to disk. Resolves once the writer confirms
/// (or immediately if the writer task is gone).
pub async fn flush() {
    let (tx, rx) = oneshot::channel();
    if AUDIT_CHANNEL.send(AuditMsg::Flush(tx)).await.is_ok() {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), rx).await;
    }
}

//! Threads that take jobs from a [`StreamQueue`] and see each one through: done, or set aside with
//! the reason. A job is only taken off the stream once one of the two is certain.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use redis::aio::MultiplexedConnection;
use serde_json::{Value, json};

use crate::log::log_output;
use crate::nocode::stream_queue::{Entry, StreamQueue};
use crate::shutdown::is_shutting_down;

/// What became of a job.
pub enum Outcome {
    Done,
    /// It will never work, or was tried often enough. `record` says what it was.
    Dead { error: String, record: Value },
    /// The process is stopping: another worker takes it.
    Later,
}

/// A job that was handed out this often without an answer probably brings the process down.
const MAX_DELIVERIES: i64 = 5;

#[derive(Clone)]
pub struct Settings {
    /// First word of the log lines and of the worker names.
    pub name: &'static str,
    pub queue: StreamQueue,
    pub workers: usize,
    pub batch: usize,
    /// After this long without a sign of life, another worker takes over.
    pub claim_idle_ms: u64,
    /// List of the versions before Redis Streams, and the pattern of its processing lists.
    pub legacy: (String, Option<&'static str>),
}

/// Length, pending entries and dead jobs, for `/metrics`.
pub struct Gauges {
    pub len: &'static AtomicU64,
    pub pending: &'static AtomicU64,
    pub dead: &'static AtomicU64,
}

/// `None` once the process is stopping.
async fn connect(s: &Settings, worker: &str) -> Option<MultiplexedConnection> {
    let mut failures = 0u32;
    while !is_shutting_down() {
        let open = async { Ok::<_, anyhow::Error>(crate::database::redis::get_manager().await?.get_multiplexed_async_connection().await?) };
        match open.await {
            Ok(conn) => return Some(conn),
            Err(e) if failures.is_multiple_of(15) => log_output(s.name, "REDIS-ERR", worker, e.to_string(), false),
            Err(_) => {}
        }
        failures += 1;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    None
}

/// Start the workers. Each has a thread of its own: the services take an actix request, which
/// cannot move between threads.
pub fn start<F, Fut>(s: Settings, gauges: Gauges, handle: F)
where
    F: Fn(String) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Outcome>,
{
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| format!("pid{}", std::process::id()));
    log_output(s.name, "START", "consumer", format!("workers={} batch={} stream={} group={}", s.workers, s.batch, s.queue.key, s.queue.group), true);
    for i in 0..s.workers.max(1) {
        // The consumer name is the same after a restart, the metrics label on every host.
        let label = format!("{}-{}", s.name.to_ascii_lowercase(), i);
        let consumer = format!("{}-{}", host, label);
        let (name, s, handle) = (s.name, s.clone(), handle.clone());
        crate::workers::register(&label, Duration::from_secs(60).max(Duration::from_millis(s.claim_idle_ms)));
        let thread = std::thread::Builder::new().name(format!("flx-{}", label));
        let started = thread.spawn(move || {
            while !is_shutting_down() {
                let run = || {
                    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
                    tokio::task::LocalSet::new().block_on(&rt, work(&s, &label, &consumer, i == 0, &handle));
                };
                let end = std::panic::catch_unwind(AssertUnwindSafe(run));
                if is_shutting_down() {
                    break;
                }
                let why = end.err().map_or_else(|| "it returned".to_string(), |p| crate::workers::panic_text(p.as_ref()));
                std::thread::sleep(crate::workers::restarted(&label, &why));
            }
        });
        if let Err(e) = started {
            log_output("ERROR", name, "worker", format!("cannot start a thread: {}", e), true);
        }
    }

    tokio::spawn(async move {
        while let Some(mut conn) = connect(&s, "metrics").await {
            loop {
                let (len, pending, dead) = (s.queue.len(&mut conn).await, s.queue.pending(&mut conn).await, s.queue.dead_len(&mut conn).await);
                let (Ok(len), Ok(pending), Ok(dead)) = (len, pending, dead) else { break };
                for (gauge, n) in [(gauges.len, len), (gauges.pending, pending), (gauges.dead, dead)] {
                    gauge.store(n.max(0) as u64, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
}

/// Take jobs until the process stops.
async fn work<F, Fut>(s: &Settings, label: &str, consumer: &str, first: bool, handle: &F)
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Outcome>,
{
    let q = &s.queue;
    let Some(mut conn) = connect(s, consumer).await else { return };
    let mut prepared = false;
    let mut failures = 0u32;
    let mut claimed: Option<Instant> = None;
    while !is_shutting_down() {
        let round = async {
            if !prepared {
                q.ensure_group(&mut conn).await?;
                if first {
                    let moved = q.migrate_legacy_lists(&mut conn, &s.legacy.0, s.legacy.1).await?;
                    if moved > 0 {
                        log_output(s.name, "MIGRATE", consumer, format!("moved {} job(s) from the old lists into the stream", moved), true);
                    }
                    q.trim_done(&mut conn).await?;
                }
                prepared = true;
            }
            // First what this consumer left behind before a restart, and from then on, now and then,
            // what others did.
            if claimed.is_none_or(|t| t.elapsed() >= Duration::from_millis((s.claim_idle_ms / 2).clamp(500, 30_000))) {
                claimed = Some(Instant::now());
                let stale = q.claim_stale(&mut conn, consumer, s.claim_idle_ms, s.batch).await?;
                if !stale.is_empty() {
                    log_output(s.name, "RECLAIM", consumer, format!("taking over {} job(s)", stale.len()), true);
                    return Ok((stale, true));
                }
            }
            q.read_batch(&mut conn, consumer, s.batch, 2_000).await.map(|jobs| (jobs, false))
        };
        match round.await {
            Ok((entries, again)) => {
                failures = 0;
                crate::workers::beat(label);
                if !entries.is_empty() {
                    let _inflight = crate::shutdown::InflightGuard::new();
                    batch(s, label, consumer, &mut conn, entries, again, handle).await;
                }
            }
            Err(e) => {
                if failures.is_multiple_of(10) {
                    log_output(s.name, "DEQUEUE-ERR", consumer, format!("{} (failure {})", e, failures + 1), false);
                }
                tokio::time::sleep(Duration::from_millis((250u64 << failures.min(6)).min(10_000))).await;
                failures += 1;
                // The stream may be gone too, with its group.
                prepared = false;
                match connect(s, consumer).await {
                    Some(c) => conn = c,
                    None => return,
                }
            }
        }
    }
}

/// See `entries` through, in order. While one is worked on, all that are left are kept from being
/// taken over by somebody else.
async fn batch<F, Fut>(s: &Settings, label: &str, consumer: &str, conn: &mut MultiplexedConnection, entries: Vec<Entry>, again: bool, handle: &F)
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Outcome>,
{
    let q = &s.queue;
    let ids: Vec<String> = entries.iter().map(|e| e.id.clone()).collect();
    for (i, entry) in entries.into_iter().enumerate() {
        if is_shutting_down() {
            return;
        }
        let tries = if again { q.deliveries(conn, &entry.id).await.unwrap_or(0) } else { 0 };
        let outcome = if tries > MAX_DELIVERIES {
            Outcome::Dead { error: format!("handed out {} times without an answer", tries), record: raw(&entry.payload) }
        } else {
            let job = AssertUnwindSafe(handle(entry.payload.clone())).catch_unwind();
            tokio::pin!(job);
            loop {
                tokio::select! {
                    done = &mut job => break done.unwrap_or_else(|p| Outcome::Dead { error: crate::workers::panic_text(p.as_ref()), record: raw(&entry.payload) }),
                    _ = tokio::time::sleep(Duration::from_millis((s.claim_idle_ms / 3).max(50))) => {
                        crate::workers::beat(label);
                        let _ = q.keep(conn, consumer, &ids[i..]).await;
                    }
                }
            }
        };
        let dead = match outcome {
            Outcome::Later => return,
            Outcome::Done => None,
            Outcome::Dead { error, record } => {
                log_output(s.name, "DLQ-PUSH", consumer, format!("{}: {}", entry.id, error), false);
                let mut dead = json!({ "failed_at": chrono::Utc::now().to_rfc3339(), "worker": consumer, "error": error });
                if let (Some(dead), Value::Object(record)) = (dead.as_object_mut(), record) {
                    dead.extend(record);
                }
                Some(dead.to_string())
            }
        };
        // The work is done: not to say so means that it is done again.
        for attempt in 1.. {
            match q.finish(conn, &entry.id, dead.as_deref()).await {
                Ok(()) => break,
                Err(e) => log_output(s.name, "ACK-ERR", consumer, format!("{}: {}", entry.id, e), false),
            }
            if attempt == 5 {
                return;
            }
            match connect(s, consumer).await {
                Some(c) => *conn = c,
                None => return,
            }
        }
    }
}

/// The payload as a job that can be replayed, if it is one.
fn raw(payload: &str) -> Value {
    match serde_json::from_str::<Value>(payload) {
        Ok(job @ Value::Object(_)) => json!({ "job": job }),
        _ => json!({ "raw": payload }),
    }
}

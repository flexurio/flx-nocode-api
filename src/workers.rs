//! Background workers: a worker that panics or returns is started again, and `/readyz` and
//! `/metrics` show the ones that have stopped answering.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use once_cell::sync::Lazy;

use crate::log::log_output;

struct Worker {
    /// Last sign of life, unix seconds.
    beat: AtomicI64,
    restarts: AtomicU64,
    /// A worker that is quiet for longer is reported.
    silence: i64,
}

static WORKERS: Lazy<dashmap::DashMap<String, Arc<Worker>>> = Lazy::new(dashmap::DashMap::new);

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub fn register(name: &str, silence: Duration) {
    let worker = Worker { beat: AtomicI64::new(now()), restarts: AtomicU64::new(0), silence: silence.as_secs() as i64 };
    WORKERS.insert(name.to_string(), Arc::new(worker));
}

/// `name` is alive.
pub fn beat(name: &str) {
    if let Some(w) = WORKERS.get(name) {
        w.beat.store(now(), Ordering::Relaxed);
    }
}

/// Note that `name` has stopped; how long to wait before it is started again.
pub fn restarted(name: &str, why: &str) -> Duration {
    let count = WORKERS.get(name).map_or(1, |w| w.restarts.fetch_add(1, Ordering::Relaxed) + 1);
    log_output("ERROR", "WORKER", name, format!("stopped ({}); starting it again, for the {}. time", why, count), true);
    Duration::from_secs(1 << count.min(6))
}

/// What a panic said.
pub fn panic_text(panic: &(dyn std::any::Any + Send)) -> String {
    let text = panic.downcast_ref::<&str>().map(|s| s.to_string()).or_else(|| panic.downcast_ref::<String>().cloned());
    format!("panic: {}", text.unwrap_or_else(|| "no message".into()))
}

/// Run `work` until the process shuts down. It has to call [`beat`] more often than every `silence`.
pub fn spawn<F, Fut>(name: &'static str, silence: Duration, work: F)
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    register(name, silence);
    tokio::spawn(async move {
        loop {
            let end = AssertUnwindSafe(async { work().await }).catch_unwind().await;
            if crate::shutdown::is_shutting_down() {
                return;
            }
            let why = end.err().map_or_else(|| "it returned".to_string(), |p| panic_text(p.as_ref()));
            tokio::time::sleep(restarted(name, &why)).await;
        }
    });
}

/// Names of the workers that have stopped answering.
pub fn silent() -> Vec<String> {
    let now = now();
    let mut names: Vec<String> =
        WORKERS.iter().filter(|w| now - w.beat.load(Ordering::Relaxed) > w.silence).map(|w| w.key().clone()).collect();
    names.sort();
    names
}

/// `flx_worker_up` and `flx_worker_restarts`.
pub fn render(out: &mut String) {
    use std::fmt::Write;
    let now = now();
    let mut rows: Vec<(String, u8, u64)> = WORKERS
        .iter()
        .map(|w| (w.key().clone(), (now - w.beat.load(Ordering::Relaxed) <= w.silence) as u8, w.restarts.load(Ordering::Relaxed)))
        .collect();
    rows.sort();
    let _ = writeln!(out, "# HELP flx_worker_up 1 while the background worker shows signs of life\n# TYPE flx_worker_up gauge");
    for (name, up, _) in &rows {
        let _ = writeln!(out, "flx_worker_up{{worker=\"{}\"}} {}", name, up);
    }
    let _ = writeln!(out, "\n# HELP flx_worker_restarts Times the worker had to be started again\n# TYPE flx_worker_restarts counter");
    for (name, _, restarts) in &rows {
        let _ = writeln!(out, "flx_worker_restarts{{worker=\"{}\"}} {}", name, restarts);
    }
    out.push('\n');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_worker_that_panics_comes_back() {
        static RUNS: AtomicU64 = AtomicU64::new(0);
        spawn("unit-worker", Duration::from_secs(60), || async {
            if RUNS.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("first run");
            }
            std::future::pending::<()>().await
        });
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(RUNS.load(Ordering::SeqCst), 2);
        let mut text = String::new();
        render(&mut text);
        assert!(text.contains("flx_worker_restarts{worker=\"unit-worker\"} 1"), "{text}");
        assert!(!silent().contains(&"unit-worker".to_string()));
    }
}

//! Coordinated shutdown: once the HTTP server has stopped accepting requests,
//! background workers finish the entry they are on, stop pulling new work,
//! and the audit log is flushed before the process exits.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

static SHUTTING_DOWN: AtomicBool = AtomicBool::new(false);
static LEAVING: AtomicBool = AtomicBool::new(false);
static INFLIGHT: AtomicUsize = AtomicUsize::new(0);

/// `/readyz` answers 503 from now on, so that no new requests are sent here.
pub fn leave() {
    LEAVING.store(true, Ordering::SeqCst);
}

pub fn is_leaving() -> bool {
    LEAVING.load(Ordering::Relaxed)
}

/// Stop the server when the process is asked to. After `SIGTERM` it goes on serving for
/// `SHUTDOWN_DELAY_SECS` while load balancers notice; a second signal stops it at once.
pub fn on_signal(server: actix_web::dev::ServerHandle) {
    tokio::spawn(async move {
        if signal().await {
            leave();
            let secs = std::env::var("SHUTDOWN_DELAY_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(5);
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(secs)) => {}
                _ = signal() => {}
            }
        }
        leave();
        // Event streams and workers end now; requests get their answer.
        begin();
        tokio::select! {
            _ = server.stop(true) => {}
            _ = signal() => server.stop(false).await,
        }
    });
}

/// Wait for a signal to stop. `true` = `SIGTERM`.
async fn signal() -> bool {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        return tokio::select! {
            _ = term.recv() => true,
            _ = tokio::signal::ctrl_c() => false,
        };
    }
    let _ = tokio::signal::ctrl_c().await;
    false
}

pub fn begin() {
    SHUTTING_DOWN.store(true, Ordering::SeqCst);
}

pub fn is_shutting_down() -> bool {
    SHUTTING_DOWN.load(Ordering::Relaxed)
}

/// Marks one unit of background work as in flight for its lifetime.
pub struct InflightGuard;

impl InflightGuard {
    pub fn new() -> Self {
        INFLIGHT.fetch_add(1, Ordering::SeqCst);
        InflightGuard
    }
}

impl Default for InflightGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        INFLIGHT.fetch_sub(1, Ordering::SeqCst);
    }
}

pub fn inflight() -> usize {
    INFLIGHT.load(Ordering::SeqCst)
}

/// Wait until no background work is in flight, or `timeout` elapses.
/// Returns `true` when everything drained.
pub async fn drain(timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while inflight() > 0 {
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn guard_counts_and_drain_waits() {
        let g = InflightGuard::new();
        assert!(inflight() >= 1);
        assert!(!drain(Duration::from_millis(60)).await);
        drop(g);
        assert!(drain(Duration::from_millis(60)).await);
    }
}

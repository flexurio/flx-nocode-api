// Request path: a panic here would abort an in-flight request. Flagged as
// warnings now; promoted to `deny` once the remaining sites are cleaned up.
#![cfg_attr(not(test), warn(clippy::unwrap_used, clippy::expect_used))]
pub mod data_read_repo;
pub mod data_update_repo;
pub mod data_create_repo;
pub mod data_delete_repo;
pub mod data_trace_repo;
pub mod data_patch_repo;
pub mod data_export_repo;
pub mod lines;

/// Whole-transaction failures that are safe to repeat: the database picked this transaction as the
/// victim of a deadlock or a serialization conflict and rolled it back, or a `{seq:}` counter was
/// created by a transaction that then rolled back.
pub fn is_retryable_tx_failure(e: &str) -> bool {
    let m = e.to_ascii_lowercase();
    ["deadlock", "could not serialize", "40001", "40p01", "could not be initialised"].iter().any(|n| m.contains(n))
        // MySQL ER_LOCK_DEADLOCK, as a number of its own: `1213` may be part of a document number.
        || m.contains("1213 (")
}

/// Attempts of [`retry_tx`].
const TX_ATTEMPTS: u32 = 5;

/// Run a transaction again when the database made it the victim of a deadlock. `run` begins and
/// ends its own transaction, so nothing of a failed attempt is left.
pub async fn retry_tx<T>(run: impl AsyncFn() -> Result<T, String>) -> Result<T, String> {
    let mut attempt = 1;
    loop {
        match run().await {
            Err(e) if attempt < TX_ATTEMPTS && is_retryable_tx_failure(&e) => {
                let jitter = rand::random::<u64>() % 20;
                tokio::time::sleep(std::time::Duration::from_millis(u64::from(attempt) * 20 + jitter)).await;
                attempt += 1;
            }
            other => return other,
        }
    }
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[actix_web::test]
    async fn only_deadlocks_are_repeated() {
        let calls = AtomicU32::new(0);
        let done = retry_tx(async || match calls.fetch_add(1, Ordering::SeqCst) {
            0 | 1 => Err("Failed to update 'lot': deadlock detected".to_string()),
            n => Ok(n),
        })
        .await;
        assert_eq!(done, Ok(2));

        let calls = AtomicU32::new(0);
        let refused: Result<(), _> = retry_tx(async || {
            calls.fetch_add(1, Ordering::SeqCst);
            Err("Bad request: record INV-1213 is locked".to_string())
        })
        .await;
        assert!(refused.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(is_retryable_tx_failure("error returned from database: 1213 (40001): Deadlock found"));
        assert!(is_retryable_tx_failure("Transaction was deadlocked on lock resources"));
    }
}

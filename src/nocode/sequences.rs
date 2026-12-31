//! Atomic running numbers (`flx_sequences`).
//!
//! Custom document ids (`function: "INV/%Y/000ID"`) and trigger `{seq:…}`
//! tokens used to be derived from `SELECT MAX(id) … LIKE 'prefix%'` inside the
//! transaction: a full scan on every insert and, because a plain SELECT takes
//! no lock, two concurrent inserts could compute the same number.
//!
//! Now every `(scope)` has one row here and the increment is a single
//! `UPDATE … SET seq_value = seq_value + 1 WHERE scope = ?`. The row lock the
//! database takes for that UPDATE serialises concurrent transactions on the
//! same scope (PostgreSQL, MySQL/InnoDB, MSSQL; SQLite has one writer), so the
//! numbers are gap-free per committed transaction and never duplicated.
//! The first use of a scope seeds the row from the legacy maximum so existing
//! numbering continues seamlessly.

use anyhow::{anyhow, Result};
use serde_json::json;

use crate::database::state::DbParam;
use crate::model::{Column, PrimaryKey, TableSchema};
use crate::storage::ast::{Filter as QF, Query as QQ, Val as QV};
use crate::storage::traits::TxStore;

pub const TABLE: &str = "flx_sequences";
/// Counter column. Not `last_value`: that is a reserved word in MySQL 8
/// (window function), so `CREATE TABLE` failed there and every custom-id
/// insert errored. Older installs are renamed by [`migrate_legacy_column`].
pub const VALUE_COL: &str = "seq_value";
const LEGACY_VALUE_COL: &str = "last_value";

pub fn table_schema() -> TableSchema {
    let mut t = TableSchema { table: TABLE.into(), ..Default::default() };
    t.primary_key = PrimaryKey { columns: vec!["scope".into()] };
    t.columns = vec![
        Column { name: "scope".into(), type_data: "varchar(255)".into(), nullable: false, ..Default::default() },
        Column { name: VALUE_COL.into(), type_data: "bigint".into(), nullable: false, ..Default::default() },
        Column { name: "updated_at".into(), type_data: "varchar(40)".into(), nullable: true, ..Default::default() },
    ];
    t.auto_generate = true;
    t
}

/// Scope key for a custom-id prefix of a table.
pub fn id_scope(table: &str, prefix: &str) -> String {
    format!("{}:id:{}", table, prefix)
}

/// Scope key for a trigger `{seq:}` pattern on `table.col`.
pub fn seq_scope(table: &str, col: &str, prefix: &str) -> String {
    format!("{}:{}:{}", table, col, prefix)
}

/// Increment an existing scope and return the new value; `None` if the scope
/// has never been used (caller seeds it with [`seed_and_take`]).
pub async fn try_increment(tx: &mut (dyn TxStore + '_), scope: &str) -> Result<Option<i64>> {
    let affected = tx
        .raw_execute(
            &format!("UPDATE {t} SET {c} = {c} + 1 WHERE scope = ?", t = TABLE, c = VALUE_COL),
            vec![DbParam::Str(scope.to_string())],
        )
        .await?;
    if affected == 0 {
        return Ok(None);
    }
    let rows = tx
        .query(&QQ::from(TABLE).select([VALUE_COL]).r#where(QF::Eq("scope".into(), QV::Str(scope.to_string()))).limit(1))
        .await?;
    let v = rows
        .first()
        .and_then(|r| r.get(VALUE_COL))
        .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
        .ok_or_else(|| anyhow!("sequence {} vanished after increment", scope))?;
    Ok(Some(v))
}

/// Move an existing counter up to `value`, so that a number given by hand (import) is not handed
/// out again. Never lowers it. An unused scope needs nothing: its first use reads the table.
pub async fn raise_to(tx: &mut (dyn TxStore + '_), scope: &str, value: i64) -> Result<()> {
    tx.raw_execute(
        &format!("UPDATE {t} SET {c} = ? WHERE scope = ? AND {c} < ?", t = TABLE, c = VALUE_COL),
        vec![DbParam::I64(value), DbParam::Str(scope.to_string()), DbParam::I64(value)],
    )
    .await
    .map(|_| ())
}

/// Rename the pre-0.5.1 `last_value` column to [`VALUE_COL`] on databases
/// where the table could be created (PostgreSQL/SQLite/MSSQL). Best effort:
/// fails harmlessly when the table does not exist or is already migrated.
pub async fn migrate_legacy_column(store: &dyn crate::storage::traits::DataStore, dialect: &str) {
    let sql = match dialect {
        "mssql" => format!("EXEC sp_rename '{t}.{o}', '{n}', 'COLUMN'", t = TABLE, o = LEGACY_VALUE_COL, n = VALUE_COL),
        "mysql" => return, // the table never got created there
        _ => format!("ALTER TABLE {t} RENAME COLUMN {o} TO {n}", t = TABLE, o = LEGACY_VALUE_COL, n = VALUE_COL),
    };
    let Ok(mut tx) = store.begin_tx().await else { return };
    match tx.raw_execute(&sql, vec![]).await {
        Ok(_) => {
            let _ = tx.commit().await;
        }
        Err(_) => {
            let _ = tx.rollback().await;
        }
    }
}

fn savepoint_sql(dialect: &str) -> (&'static str, &'static str) {
    match dialect {
        "mssql" => ("SAVE TRANSACTION flx_seq", "ROLLBACK TRANSACTION flx_seq"),
        _ => ("SAVEPOINT flx_seq", "ROLLBACK TO SAVEPOINT flx_seq"),
    }
}

/// First use of a scope: create the row at `seed_last + 1` and return that
/// value. If another transaction created the row first, the INSERT fails on
/// the primary key; the failure is isolated in a savepoint (an error would
/// otherwise abort the whole PostgreSQL transaction) and we fall back to a
/// normal increment.
pub async fn seed_and_take(tx: &mut (dyn TxStore + '_), dialect: &str, scope: &str, seed_last: i64) -> Result<i64> {
    let (save, rollback) = savepoint_sql(dialect);
    let _ = tx.raw_execute(save, vec![]).await;
    let doc = json!({
        "scope": scope,
        VALUE_COL: seed_last + 1,
        "updated_at": chrono::Utc::now().to_rfc3339(),
    });
    match tx.insert(TABLE, doc).await {
        Ok(_) => Ok(seed_last + 1),
        // Anything else (deadlock, timeout) may have ended the whole transaction:
        // going on would run the rest of it outside one.
        Err(e) if !is_duplicate_key_error(&e) => Err(e),
        Err(_) => {
            let _ = tx.raw_execute(rollback, vec![]).await;
            try_increment(tx, scope).await?.ok_or_else(|| anyhow!("sequence {} could not be initialised", scope))
        }
    }
}

/// True when `e` is a unique / primary-key violation on any supported dialect.
pub fn is_duplicate_key_error(e: &anyhow::Error) -> bool {
    let msg = e.to_string().to_ascii_lowercase();
    ["unique", "duplicate", "primary key", "23505", "1062", "2627", "2601", "1555", "2067"]
        .iter()
        .any(|needle| msg.contains(needle))
}

/// Atomic compare-and-set on one `flx_sequences` row, used by the cron
/// scheduler for cross-replica coordination (one row per scope, never grows):
///
/// `UPDATE flx_sequences SET seq_value = new_value WHERE scope = ? AND seq_value < below`
///
/// The row is created on first use (value 0; a concurrent creator losing the
/// primary-key race is ignored). Returns `Ok(true)` when this caller's UPDATE
/// changed the row — i.e. it won — and `Ok(false)` when another replica got
/// there first. The UPDATE takes a row lock, so exactly one concurrent caller
/// can win for the same `(scope, below)` on PostgreSQL / MySQL / MSSQL / SQLite.
pub async fn compare_and_set_below(
    store: &dyn crate::storage::traits::DataStore,
    scope: &str,
    new_value: i64,
    below: i64,
) -> Result<bool> {
    let now = chrono::Utc::now().to_rfc3339();
    if let Err(e) = store
        .insert(TABLE, json!({ "scope": scope, VALUE_COL: 0, "updated_at": now }))
        .await
        && !is_duplicate_key_error(&e)
    {
        return Err(e);
    }
    let mut tx = store.begin_tx().await?;
    let affected = tx
        .raw_execute(
            &format!(
                "UPDATE {t} SET {c} = ?, updated_at = ? WHERE scope = ? AND {c} < ?",
                t = TABLE,
                c = VALUE_COL
            ),
            vec![
                DbParam::I64(new_value),
                DbParam::Str(now),
                DbParam::Str(scope.to_string()),
                DbParam::I64(below),
            ],
        )
        .await;
    match affected {
        Ok(n) => {
            tx.commit().await?;
            Ok(n > 0)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

/// Set `scope` to `new_value` only if it currently equals `expected`
/// (used to release a scheduler lease that this process still owns).
pub async fn compare_and_set_eq(
    store: &dyn crate::storage::traits::DataStore,
    scope: &str,
    new_value: i64,
    expected: i64,
) -> Result<bool> {
    let mut tx = store.begin_tx().await?;
    let affected = tx
        .raw_execute(
            &format!("UPDATE {t} SET {c} = ? WHERE scope = ? AND {c} = ?", t = TABLE, c = VALUE_COL),
            vec![DbParam::I64(new_value), DbParam::Str(scope.to_string()), DbParam::I64(expected)],
        )
        .await;
    match affected {
        Ok(n) => {
            tx.commit().await?;
            Ok(n > 0)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

/// Value of `scope`; `None` if it was never used.
pub async fn value(store: &dyn crate::storage::traits::DataStore, scope: &str) -> Result<Option<i64>> {
    let q = QQ::from(TABLE).select([VALUE_COL]).r#where(QF::Eq("scope".into(), QV::Str(scope.to_string()))).limit(1);
    let rows = store.query(&q).await?;
    Ok(rows.first().and_then(|r| r.get(VALUE_COL)).and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))))
}

/// Count `scope` up in a transaction of its own.
pub async fn bump(store: &dyn crate::storage::traits::DataStore, dialect: &str, scope: &str) -> Result<i64> {
    let mut tx = store.begin_tx().await?;
    let next = match try_increment(tx.as_mut(), scope).await? {
        Some(v) => v,
        None => seed_and_take(tx.as_mut(), dialect, scope, 0).await?,
    };
    tx.commit().await?;
    Ok(next)
}

/// Exclusive right to do something, among all replicas. It is renewed for as long as it is held;
/// when its process dies it ends after `ttl` seconds.
pub struct Lease {
    store: std::sync::Arc<dyn crate::storage::traits::DataStore>,
    scope: String,
    expiry: std::sync::Arc<tokio::sync::Mutex<i64>>,
    renewal: tokio::task::JoinHandle<()>,
}

impl Lease {
    /// `Ok(None)` = somebody else holds it.
    pub async fn acquire(store: &std::sync::Arc<dyn crate::storage::traits::DataStore>, scope: &str, ttl: u64) -> Result<Option<Lease>> {
        let now = chrono::Utc::now().timestamp();
        let first = now + ttl as i64;
        if !compare_and_set_below(store.as_ref(), scope, first, now).await? {
            return Ok(None);
        }
        let expiry = std::sync::Arc::new(tokio::sync::Mutex::new(first));
        let renewal = tokio::spawn({
            let (store, scope, expiry) = (store.clone(), scope.to_string(), expiry.clone());
            async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs((ttl / 3).max(1))).await;
                    let mut held = expiry.lock().await;
                    // At least one more: some databases count a row set to the same value as unchanged.
                    let next = (chrono::Utc::now().timestamp() + ttl as i64).max(*held + 1);
                    match compare_and_set_eq(store.as_ref(), &scope, next, *held).await {
                        Ok(true) => *held = next,
                        Ok(false) => {
                            crate::log::log_output("ERROR", "LEASE", &scope, "taken over by another replica".into(), true);
                            return;
                        }
                        Err(e) => crate::log::log_output("WARN", "LEASE", &scope, format!("not renewed: {}", e), true),
                    }
                }
            }
        });
        Ok(Some(Lease { store: store.clone(), scope: scope.to_string(), expiry, renewal }))
    }

    /// [`Self::acquire`], asking again every second for up to `patience`.
    pub async fn wait(
        store: &std::sync::Arc<dyn crate::storage::traits::DataStore>,
        scope: &str,
        ttl: u64,
        patience: std::time::Duration,
    ) -> Result<Option<Lease>> {
        let start = std::time::Instant::now();
        loop {
            match Self::acquire(store, scope, ttl).await? {
                None if start.elapsed() < patience => tokio::time::sleep(std::time::Duration::from_secs(1)).await,
                result => return Ok(result),
            }
        }
    }

    pub async fn release(self) {
        let held = self.expiry.lock().await;
        self.renewal.abort();
        if let Err(e) = compare_and_set_eq(self.store.as_ref(), &self.scope, 0, *held).await {
            crate::log::log_output("WARN", "LEASE", &self.scope, format!("not released, it ends on its own: {}", e), true);
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.renewal.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scopes_and_schema() {
        assert_eq!(id_scope("sales_order", "SO/2026"), "sales_order:id:SO/2026");
        assert_eq!(seq_scope("gl", "voucher_no", "GL/"), "gl:voucher_no:GL/");
        let t = table_schema();
        assert_eq!(t.primary_key.columns, vec!["scope".to_string()]);
        assert!(!t.columns[0].auto_increment);
        assert_eq!(savepoint_sql("mssql").0, "SAVE TRANSACTION flx_seq");
        assert_eq!(savepoint_sql("postgres").1, "ROLLBACK TO SAVEPOINT flx_seq");
    }
}

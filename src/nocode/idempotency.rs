//! Once-only markers (`flx_idempotency`): `Idempotency-Key` on creates and single-use
//! electronic-signature tokens. A marker is written in the same transaction as the change it
//! protects, so both are kept or neither is, on every replica.

use anyhow::Result;
use serde_json::{Map, Value, json};

use crate::database::state::DbParam;
use crate::model::{Column, PrimaryKey, TableSchema};
use crate::storage::ast::{Filter as QF, Query as QQ, Val as QV};
use crate::storage::traits::TxStore;

pub const TABLE: &str = "flx_idempotency";
pub const HEADER: &str = "Idempotency-Key";
/// Start of every client error of this module; [`crate::error::ApiError`] maps it to 422.
pub const ERROR_PREFIX: &str = "Idempotency-Key ";
const MAX_CLIENT_KEY: usize = 200;

pub fn table_schema() -> TableSchema {
    let col = |name: &str, type_data: &str, nullable: bool| Column {
        name: name.into(),
        type_data: type_data.into(),
        nullable,
        ..Default::default()
    };
    TableSchema {
        table: TABLE.into(),
        primary_key: PrimaryKey { columns: vec!["idem_key".into()] },
        columns: vec![
            col("idem_key", "varchar(120)", false),
            col("request_hash", "varchar(64)", false),
            col("response", "text", true),
            col("expires_at", "bigint", false),
        ],
        indexes: vec![crate::model::Index {
            name: "idx_idempotency_expires".into(),
            columns: vec!["expires_at".into()],
            unique: false,
        }],
        auto_generate: true,
        ..Default::default()
    }
}

pub(crate) fn sha256_hex(parts: &[&str]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    for p in parts {
        h.update((p.len() as u64).to_le_bytes());
        h.update(p.as_bytes());
    }
    h.finalize().iter().map(|b| format!("{:02x}", b)).collect()
}

/// A client's `Idempotency-Key`, scoped to its route and user.
#[derive(Debug, Clone)]
pub struct IdemKey {
    key: String,
    request_hash: String,
    expires_at: i64,
}

impl IdemKey {
    /// `Ok(None)` when the request carries no key.
    pub fn from_request(
        req: &actix_web::HttpRequest,
        route: &str,
        actor_id: Option<&str>,
        body: &Value,
    ) -> Result<Option<Self>, String> {
        let Some(raw) = req.headers().get(HEADER) else { return Ok(None) };
        let raw = raw.to_str().map(str::trim).unwrap_or("");
        if raw.is_empty() || raw.len() > MAX_CLIENT_KEY {
            return Err(format!("{}must be 1 to {} printable characters", ERROR_PREFIX, MAX_CLIENT_KEY));
        }
        let hours: i64 =
            std::env::var("IDEMPOTENCY_TTL_HOURS").ok().and_then(|s| s.parse().ok()).unwrap_or(24).max(1);
        Ok(Some(Self {
            key: format!("post:{}", sha256_hex(&[route, actor_id.unwrap_or(""), raw])),
            request_hash: sha256_hex(&[&body.to_string()]),
            expires_at: chrono::Utc::now().timestamp() + hours * 3600,
        }))
    }

    /// Take the key inside `tx`. `Ok(false)`: an earlier request already completed with it.
    pub async fn claim(&self, tx: &mut (dyn TxStore + '_), dialect: &str) -> Result<bool> {
        claim(tx, dialect, &self.key, &self.request_hash, self.expires_at).await
    }

    /// Store the response a repetition will receive.
    pub async fn save_response(&self, tx: &mut (dyn TxStore + '_), data: &Map<String, Value>) -> Result<()> {
        let filter = QF::Eq("idem_key".into(), QV::Str(self.key.clone()));
        tx.update(TABLE, Some(filter), json!({ "response": Value::Object(data.clone()).to_string() })).await?;
        Ok(())
    }

    /// Has a request completed with this key?
    pub async fn is_used(&self, state: &crate::AppState) -> Result<bool, String> {
        let q = QQ::from(TABLE).select(["request_hash"]).r#where(QF::Eq("idem_key".into(), QV::Str(self.key.clone()))).limit(1);
        state.store.query(&q).await.map(|rows| !rows.is_empty()).map_err(|e| format!("Error executing database query: {}", e))
    }

    /// Response of the request that completed with this key.
    pub async fn replay(&self, state: &crate::AppState) -> Result<Map<String, Value>, String> {
        let q = QQ::from(TABLE)
            .select(["request_hash", "response"])
            .r#where(QF::Eq("idem_key".into(), QV::Str(self.key.clone())))
            .limit(1);
        let rows = state.store.query(&q).await.map_err(|e| format!("Error executing database query: {}", e))?;
        let text = |name: &str| rows.first().and_then(|r| r.get(name)).and_then(Value::as_str).unwrap_or("");
        if text("request_hash") != self.request_hash {
            return Err(format!("{}was already used for a different request", ERROR_PREFIX));
        }
        Ok(serde_json::from_str(text("response")).unwrap_or_default())
    }
}

/// Insert marker `key`; `Ok(false)` when it exists. A concurrent holder makes this wait for its
/// commit (or rollback). The failed insert is isolated in a savepoint so `tx` stays usable.
pub async fn claim(tx: &mut (dyn TxStore + '_), dialect: &str, key: &str, hash: &str, expires_at: i64) -> Result<bool> {
    let savepoint = match dialect {
        "mssql" => Some(("SAVE TRANSACTION flx_idem", "ROLLBACK TRANSACTION flx_idem")),
        // A failed statement does not end an InnoDB transaction (and SAVEPOINT cannot be prepared).
        "mysql" => None,
        _ => Some(("SAVEPOINT flx_idem", "ROLLBACK TO SAVEPOINT flx_idem")),
    };
    if let Some((save, _)) = savepoint {
        tx.raw_execute(save, vec![]).await?;
    }
    let doc = json!({ "idem_key": key, "request_hash": hash, "expires_at": expires_at });
    match tx.insert(TABLE, doc).await {
        Ok(_) => Ok(true),
        Err(e) if crate::nocode::sequences::is_duplicate_key_error(&e) => {
            if let Some((_, rollback)) = savepoint {
                tx.raw_execute(rollback, vec![]).await?;
            }
            Ok(false)
        }
        Err(e) => Err(e),
    }
}

/// Delete expired markers every ten minutes.
pub fn start_cleanup(state: std::sync::Arc<crate::AppState>) {
    crate::workers::spawn("idempotency", std::time::Duration::from_secs(1800), move || {
        let state = state.clone();
        async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(600)).await;
                crate::workers::beat("idempotency");
                if crate::shutdown::is_shutting_down() {
                    break;
                }
                let sql = crate::database::state::rehydrate_placeholders(
                    &format!("DELETE FROM {} WHERE expires_at < ?", TABLE),
                    state.db_type.as_str(),
                );
                let now = vec![DbParam::I64(chrono::Utc::now().timestamp())];
                if let Err(e) = state.db.query_with_params(&sql, now).await {
                    crate::log::log_output("WARN", "IDEMPOTENCY", "cleanup", e.to_string(), true);
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::test::TestRequest;

    #[test]
    fn keys_are_scoped_to_route_and_user() {
        let body = json!({ "a": 1 });
        let key = |route: &str, actor: &str| {
            let req = TestRequest::post().insert_header((HEADER, "k1")).to_http_request();
            IdemKey::from_request(&req, route, Some(actor), &body).unwrap().unwrap().key
        };
        assert_eq!(key("orders", "1"), key("orders", "1"));
        assert_ne!(key("orders", "1"), key("orders", "2"));
        assert_ne!(key("orders", "1"), key("order", "s1"));
        assert!(key("orders", "1").len() <= 120);
        assert!(IdemKey::from_request(&TestRequest::post().to_http_request(), "r", None, &body).unwrap().is_none());
        let long = TestRequest::post().insert_header((HEADER, "x".repeat(201))).to_http_request();
        assert!(IdemKey::from_request(&long, "r", None, &body).is_err());
    }
}

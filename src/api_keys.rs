//! API keys: `Authorization: Bearer flxk_...` or `X-API-Key`, for programs that call the API.
//!
//! A key carries its own roles, so `rules.json` and `row_scope` apply to it as to a person. Only
//! the hash of the secret is stored. Each process keeps the active keys in memory and reads them
//! again every `API_KEY_SYNC_SECS`, and at once when a replica reports a change through Redis.

use std::collections::HashMap;
use std::sync::Arc;

use actix_web::http::StatusCode;
use arc_swap::ArcSwap;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use once_cell::sync::Lazy;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::auth::Claims;
use crate::database::state::AppState;
use crate::error::ApiError;
use crate::model::{Column, PrimaryKey, TableSchema};
use crate::storage::ast::{Filter, Query, Val};

pub const TABLE: &str = "flx_api_keys";
const MARK: &str = "flxk_";

pub fn table_schema() -> TableSchema {
    let col = |name: &str, type_data: &str, nullable: bool| Column { name: name.into(), type_data: type_data.into(), nullable, ..Default::default() };
    TableSchema {
        table: TABLE.into(),
        primary_key: PrimaryKey { columns: vec!["id".into()] },
        columns: vec![
            Column { auto_increment: true, ..col("id", "bigint", false) },
            col("name", "varchar(190)", false),
            // first part of the key: finds it, and names it in lists
            col("prefix", "varchar(20)", false),
            // SHA-256 of the whole key, which is random and long enough not to need a slow hash
            col("hash", "varchar(64)", false),
            // whom `created_by_id` and `{user.id}` name
            col("user_id", "varchar(100)", false),
            col("roles", "text", false),
            // JSON: further claims, for `{user.<claim>}`
            col("claims", "text", true),
            // comma-separated addresses and CIDR ranges; NULL = any
            col("allowed_ips", "text", true),
            col("expires_at", "varchar(40)", true),
            col("last_used_at", "varchar(40)", true),
            col("created_by_id", "varchar(100)", true),
            col("created_at", "varchar(40)", false),
            col("revoked_at", "varchar(40)", true),
        ],
        indexes: vec![crate::model::Index { name: "uq_flx_api_keys_prefix".into(), columns: vec!["prefix".into()], unique: true }],
        auto_generate: true,
        ..Default::default()
    }
}

struct Key {
    hash: String,
    claims: Claims,
    allowed_ips: Vec<String>,
    /// Unix seconds.
    expires: Option<i64>,
}

static ACTIVE: Lazy<ArcSwap<HashMap<String, Key>>> = Lazy::new(|| ArcSwap::from_pointee(HashMap::new()));
/// Uses since the last synchronisation, by prefix.
static USED: Lazy<dashmap::DashMap<String, String>> = Lazy::new(dashmap::DashMap::new);

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn hash(key: &str) -> String {
    Sha256::digest(key.as_bytes()).iter().map(|b| format!("{:02x}", b)).collect()
}

/// The key a request presents.
fn presented(req: &actix_web::HttpRequest) -> Option<&str> {
    let header = |name: &str| req.headers().get(name).and_then(|v| v.to_str().ok()).map(str::trim);
    let bearer = header("Authorization").and_then(|v| v.strip_prefix("Bearer "));
    header("X-API-Key").or(bearer).filter(|k| k.starts_with(MARK))
}

/// `None` when the request has no API key, otherwise its claims or a refusal.
pub fn authenticate(req: &actix_web::HttpRequest) -> Option<Result<Claims, &'static str>> {
    let given = presented(req)?;
    Some(check(given, &crate::helpers::get_client_ip(req)))
}

fn check(given: &str, ip: &str) -> Result<Claims, &'static str> {
    const REFUSED: &str = "Invalid or expired API key";
    let prefix = given.strip_prefix(MARK).and_then(|k| k.split_once('_')).map(|(p, _)| p).ok_or(REFUSED)?;
    let active = ACTIVE.load();
    let key = active.get(prefix).ok_or(REFUSED)?;
    // Every byte is compared, so the time tells nothing.
    let same = hash(given).bytes().zip(key.hash.bytes()).fold(0, |diff, (a, b)| diff | (a ^ b)) == 0;
    if !same || key.hash.len() != 64 {
        return Err(REFUSED);
    }
    let now_secs = chrono::Utc::now().timestamp();
    if key.expires.is_some_and(|at| at <= now_secs) {
        return Err(REFUSED);
    }
    if !key.allowed_ips.is_empty() && !key.allowed_ips.iter().any(|rule| crate::helpers::ip_matches(ip, rule)) {
        return Err("This API key cannot be used from this address");
    }
    USED.insert(prefix.to_string(), now());
    let mut claims = key.claims.clone();
    claims.at = now_secs as usize;
    Ok(claims)
}

fn split(list: &str) -> Vec<String> {
    list.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect()
}

fn key_of(row: &Value) -> Option<(String, Key)> {
    let text = |name: &str| row[name].as_str().unwrap_or_default().to_string();
    let expires = match text("expires_at") {
        at if at.is_empty() => None,
        // A date nobody can read must not mean "never".
        at => Some(chrono::DateTime::parse_from_rfc3339(&at).map_or(0, |d| d.timestamp())),
    };
    let ext: Map<String, Value> = serde_json::from_str(&text("claims")).unwrap_or_default();
    let claims = Claims {
        id: text("user_id"),
        nm: text("name"),
        exp: expires.and_then(|e| usize::try_from(e).ok()).unwrap_or(usize::MAX),
        at: 0,
        rl: text("roles"),
        cs: ext.get("cs").and_then(Value::as_str).filter(|c| *c != "converter_token").unwrap_or_default().to_string(),
        jti: Some(format!("key:{}", text("prefix"))),
        typ: Some("api_key".into()),
        ext,
    };
    Some((text("prefix"), Key { hash: text("hash"), claims, allowed_ips: split(&text("allowed_ips")), expires })).filter(|(p, _)| !p.is_empty())
}

/// Read the active keys again.
pub async fn sync(state: &AppState) -> anyhow::Result<()> {
    let rows = state.store.query(&Query::from(TABLE).select(["*"]).r#where(Filter::IsNull("revoked_at".into()))).await?;
    ACTIVE.store(Arc::new(rows.iter().filter_map(key_of).collect()));
    Ok(())
}

/// Read the keys, then keep them current.
pub async fn start(state: actix_web::web::Data<AppState>) {
    if let Err(e) = sync(&state).await {
        crate::log::log_output("ERROR", "API-KEYS", "sync", e.to_string(), true);
    }
    let every = std::env::var("API_KEY_SYNC_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(30u64).max(1);
    crate::workers::spawn("api-keys", std::time::Duration::from_secs(every * 3 + 60), move || {
        let state = state.clone();
        async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(every)).await;
                crate::workers::beat("api-keys");
                if let Err(e) = sync(&state).await {
                    crate::log::log_output("ERROR", "API-KEYS", "sync", e.to_string(), true);
                }
                let used: Vec<String> = USED.iter().map(|e| e.key().clone()).collect();
                for prefix in used {
                    if let Some((prefix, at)) = USED.remove(&prefix) {
                        let _ = state.store.update(TABLE, Some(Filter::Eq("prefix".into(), Val::Str(prefix))), json!({ "last_used_at": at })).await;
                    }
                }
            }
        }
    });
}

// ── Administration ────────────────────────────────────────────────────────────

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewKey {
    pub name: String,
    /// Roles as in `rules.json`, optionally with a bitmask (`sales/7`).
    pub roles: Vec<String>,
    /// Whom the writes of the key name; the administrator who creates it by default.
    #[serde(default)]
    pub user_id: Option<Value>,
    #[serde(default)]
    pub claims: Option<Map<String, Value>>,
    #[serde(default)]
    pub allowed_ips: Vec<String>,
    /// RFC 3339, or a number of days.
    #[serde(default)]
    pub expires: Option<Value>,
}

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError { status: StatusCode::BAD_REQUEST, code: "validation_failed", message: message.into(), detail: None }
}

fn failed(e: impl std::fmt::Display) -> ApiError {
    ApiError { status: StatusCode::INTERNAL_SERVER_ERROR, code: "internal", message: "Error reading or writing the API keys".into(), detail: Some(e.to_string()) }
}

fn is_ip_or_range(text: &str) -> bool {
    let (ip, bits) = text.split_once('/').map_or((text, None), |(ip, bits)| (ip, Some(bits)));
    let Ok(ip) = ip.parse::<std::net::IpAddr>() else { return false };
    let longest = if ip.is_ipv4() { 32 } else { 128 };
    bits.is_none_or(|b| b.parse::<u8>().is_ok_and(|b| b <= longest))
}

fn expiry(value: &Value) -> Result<chrono::DateTime<chrono::Utc>, ApiError> {
    let at = match value {
        Value::Number(days) => days.as_i64().filter(|d| (1..=36500).contains(d)).map(|d| chrono::Utc::now() + chrono::Duration::days(d)),
        Value::String(at) => chrono::DateTime::parse_from_rfc3339(at).ok().map(|d| d.with_timezone(&chrono::Utc)),
        _ => None,
    };
    at.filter(|a| *a > chrono::Utc::now()).ok_or_else(|| invalid("'expires' must be a future time (RFC 3339) or a number of days"))
}

/// Create a key. The answer is the only place that ever shows it.
pub async fn create(state: &AppState, new: NewKey, creator: &str) -> Result<Value, ApiError> {
    let name = new.name.trim();
    if name.is_empty() || name.len() > 190 {
        return Err(invalid("'name' is required (at most 190 characters)"));
    }
    let roles: Vec<&str> = new.roles.iter().map(|r| r.trim()).filter(|r| !r.is_empty()).collect();
    if roles.is_empty() || roles.iter().any(|r| r.contains(',')) {
        return Err(invalid("'roles' needs at least one role"));
    }
    if let Some(bad) = new.allowed_ips.iter().find(|ip| !is_ip_or_range(ip.trim())) {
        return Err(invalid(format!("'{}' is not an address or a CIDR range", bad)));
    }
    let user_id = match &new.user_id {
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Null) | None => creator.to_string(),
        _ => return Err(invalid("'user_id' must be a text or a number")),
    };
    let expires = new.expires.as_ref().filter(|v| !v.is_null()).map(expiry).transpose()?;
    let claims = new.claims.unwrap_or_default();
    if claims.get("cs").is_some_and(|c| c == "converter_token") {
        return Err(invalid("'converter_token' is a reserved value"));
    }

    let random = |bytes: usize| {
        use rand::Rng;
        let mut buf = vec![0u8; bytes];
        rand::rng().fill_bytes(&mut buf);
        buf
    };
    let prefix: String = random(6).iter().map(|b| format!("{:02x}", b)).collect();
    let key = format!("{}{}_{}", MARK, prefix, URL_SAFE_NO_PAD.encode(random(32)));
    let row = json!({
        "name": name,
        "prefix": prefix,
        "hash": hash(&key),
        "user_id": user_id,
        "roles": roles.join(","),
        "claims": if claims.is_empty() { Value::Null } else { Value::Object(claims).to_string().into() },
        "allowed_ips": if new.allowed_ips.is_empty() { Value::Null } else { new.allowed_ips.join(",").into() },
        "expires_at": expires.map(|e| e.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
        "created_by_id": creator,
        "created_at": now(),
    });
    state.store.insert(TABLE, row).await.map_err(failed)?;
    changed(state).await?;
    let rows = state.store.query(&Query::from(TABLE).select(["*"]).r#where(Filter::Eq("prefix".into(), Val::Str(prefix)))).await.map_err(failed)?;
    let mut shown = rows.first().map(public).unwrap_or_default();
    shown["key"] = key.into();
    Ok(shown)
}

/// A key as lists show it.
fn public(row: &Value) -> Value {
    let list = |name: &str| split(row[name].as_str().unwrap_or_default());
    json!({
        "id": row["id"], "name": row["name"], "prefix": format!("{}{}", MARK, row["prefix"].as_str().unwrap_or_default()),
        "user_id": row["user_id"], "roles": list("roles"), "allowed_ips": list("allowed_ips"),
        "claims": row["claims"].as_str().and_then(|c| serde_json::from_str::<Value>(c).ok()).unwrap_or(Value::Null),
        "expires_at": row["expires_at"], "last_used_at": row["last_used_at"], "created_by_id": row["created_by_id"],
        "created_at": row["created_at"], "revoked_at": row["revoked_at"],
    })
}

pub async fn list(state: &AppState) -> Result<Vec<Value>, ApiError> {
    let rows = state.store.query(&Query::from(TABLE).select(["*"]).order_by("id", false).limit(1000)).await.map_err(failed)?;
    Ok(rows.iter().map(public).collect())
}

pub async fn revoke(state: &AppState, id: i64) -> Result<(), ApiError> {
    let active = Filter::And(vec![Filter::Eq("id".into(), Val::I64(id)), Filter::IsNull("revoked_at".into())]);
    match state.store.update(TABLE, Some(active), json!({ "revoked_at": now() })).await.map_err(failed)? {
        0 => Err(ApiError { status: StatusCode::NOT_FOUND, code: "not_found", message: "No such active API key".into(), detail: None }),
        _ => changed(state).await,
    }
}

async fn changed(state: &AppState) -> Result<(), ApiError> {
    crate::nocode::events::announce_keys(state);
    sync(state).await.map_err(failed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_checked_as_a_whole() {
        let given = "flxk_abc123_secret";
        let row = json!({ "prefix": "abc123", "hash": hash(given), "user_id": "7", "name": "Shop", "roles": "sales/7", "claims": "{\"branch_id\":3}", "allowed_ips": "10.0.0.0/8, 192.168.1.5" });
        let mut expired = row.clone();
        expired["prefix"] = json!("old");
        expired["hash"] = json!(hash("flxk_old_x"));
        expired["expires_at"] = json!("2020-01-01T00:00:00Z");
        let mut unreadable = row.clone();
        unreadable["prefix"] = json!("odd");
        unreadable["hash"] = json!(hash("flxk_odd_x"));
        unreadable["expires_at"] = json!("tomorrow");
        ACTIVE.store(Arc::new([row, expired, unreadable].iter().filter_map(key_of).collect()));
        let claims = check(given, "10.1.2.3").unwrap();
        assert_eq!((claims.id.as_str(), claims.rl.as_str(), claims.extra("branch_id")), ("7", "sales/7", Some(&json!(3))));
        assert!(check(given, "192.168.1.5").is_ok());
        assert!(check(given, "8.8.8.8").unwrap_err().contains("address"));
        for bad in ["flxk_abc123_secreT", "flxk_abc123_", "flxk_abc123", "flxk_none_secret", "flxk_old_x", "flxk_odd_x"] {
            assert!(check(bad, "10.1.2.3").is_err(), "{bad}");
        }
    }
}

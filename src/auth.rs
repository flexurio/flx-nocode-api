use std::env;
use std::sync::atomic::{AtomicBool, Ordering};

use actix_web::{web, HttpResponse};
use chrono::{Duration, Utc};
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde_json::{Map, Value};

use crate::{database::state::DbParam, helpers::get_client_ip, AppState};

// The app's own JWT signing secret (SECRET_KEY) is read once from the environment
// at process start (main.rs) and never changes for the process lifetime, so the
// derived encoding/decoding keys and validation config are cached here instead of
// being rebuilt on every login / every authenticated request.
static JWT_SECRET_BYTES: Lazy<Vec<u8>> =
    Lazy::new(|| env::var("SECRET_KEY").unwrap_or_default().into_bytes());
static JWT_ENCODING_KEY: Lazy<EncodingKey> =
    Lazy::new(|| EncodingKey::from_secret(&JWT_SECRET_BYTES));
static JWT_DECODING_KEY: Lazy<DecodingKey> =
    Lazy::new(|| DecodingKey::from_secret(&JWT_SECRET_BYTES));
static JWT_VALIDATION: Lazy<Validation> = Lazy::new(|| {
    let mut v = Validation::new(Algorithm::HS256);
    v.validate_exp = true;
    v.leeway = 30; // Allow 30 seconds clock skew
    v
});

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Claims {
    pub id: String,
    pub nm: String,
    pub exp: usize,
    pub at: usize,
    pub rl: String,
    pub cs: String,
    /// Token id (random); lets `/logout` revoke exactly this token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jti: Option<String>,
    /// `"refresh"` for refresh tokens; absent/other for access tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub typ: Option<String>,
    /// Further claims, read with `{user.<claim>}`: every column of `CUSTOM_JWT_QUERY`,
    /// or the whole payload of an external (`converter_token`) token.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub ext: Map<String, Value>,
}
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct ClaimsConverter {
    pub id: String,
    pub nm: String,
    pub exp: String,
    pub at: String,
    pub rl: String,
    pub cs: String,
}

impl Claims {
    pub fn get_roles(&self) -> Vec<String> {
        self.rl.split(",").map(|s| s.to_string()).collect()
    }

    /// Role names from `self.rl` with any `/bitmask` suffix and whitespace removed,
    /// joined by `,` (e.g. `"plant_qa_manager/127, auditor"` -> `"plant_qa_manager,auditor"`).
    pub fn role_names_csv(&self) -> String {
        self.rl
            .split(',')
            .map(|raw| raw.trim())
            .filter(|e| !e.is_empty())
            .map(|e| e.split('/').next().unwrap_or(e).trim())
            .filter(|e| !e.is_empty())
            .collect::<Vec<_>>()
            .join(",")
    }

    /// A claim of `ext` by name, or by dotted path (`org.id`). NULL and "" count as absent.
    pub fn extra(&self, key: &str) -> Option<&Value> {
        self.ext
            .get(key)
            .or_else(|| {
                let (first, rest) = key.split_once('.')?;
                crate::database::state::get_by_path_value(self.ext.get(first)?, rest)
            })
            .filter(|v| !v.is_null() && v.as_str().is_none_or(|s| !s.trim().is_empty()))
    }

    /// True when the caller holds `target` in `self.rl` (comma-separated list of
    /// roles, each optionally suffixed with `/bitmask`, matched case-insensitively).
    pub fn has_role(&self, target: &str) -> bool {
        let target = target.trim();
        if target.is_empty() {
            return false;
        }
        self.rl.split(',').any(|raw| {
            let entry = raw.trim();
            if entry.is_empty() {
                return false;
            }
            let base = entry.split('/').next().unwrap_or(entry).trim();
            entry.eq_ignore_ascii_case(target) || base.eq_ignore_ascii_case(target)
        })
    }
}

// set default Claims
impl Default for Claims {
    fn default() -> Self {
        Claims {
            id: "".to_string(),
            nm: "route_publics".to_string(),
            exp: 0,
            at: 0,
            rl: "*/127".to_string(),
            cs: "".to_string(),
            jti: None,
            typ: None,
            ext: Default::default(),
        }
    }
}


// set default ClaimsConverter
impl Default for ClaimsConverter {
    fn default() -> Self {
        ClaimsConverter {
            id:"id".to_string(),
            nm:"nm".to_string(),
            exp:"exp".to_string(),
            at:"at".to_string(),
            rl:"rl".to_string(),
            cs:"cs".to_string(),
        }
    }
}

// Middleware untuk verifikasi token dengan optimized validation
pub fn validate_token(
    req: &actix_web::HttpRequest,
    state: &web::Data<AppState>,
) -> Result<Claims, Box<HttpResponse>> {
    // Before everything else: a key says who calls, an address or a disabled login does not.
    if let Some(answer) = crate::api_keys::authenticate(req) {
        return answer.map_err(|e| Box::new(HttpResponse::Unauthorized().json(e)));
    }

    // Fast path: whitelisted machine-to-machine callers
    if is_ip_whitelisted(req, &state.whitelist_ips) {
        return Ok(Claims::default());
    }

    if !state.require_auth {
        return Ok(Claims::default());
    }

    // Extract Authorization header once
    let auth_header = match req.headers().get("Authorization") {
        Some(header) => match header.to_str() {
            Ok(auth_str) if auth_str.starts_with("Bearer ") => auth_str,
            _ => {
                return Err(Box::new(HttpResponse::Unauthorized().json("Invalid Authorization header format")))
            }
        },
        None => return Err(Box::new(HttpResponse::Unauthorized().json("Missing Authorization header"))),
    };

    // When converter_token is set, the token is issued by an external/third-party
    // identity provider. We cryptographically verify it using an operator-provided
    // key (CONVERTER_JWT_SECRET or CONVERTER_JWT_PUBLIC_KEY). Verification is
    // mandatory: if no key is configured the request is rejected (fail closed),
    // unless the operator explicitly opts out via CONVERTER_JWT_INSECURE_SKIP_VERIFY.
    if state.converter_token != ClaimsConverter::default() {
        validate_converter_token(auth_header, &state.converter_token.exp)?;
        return extract_token_claims_no_validation(auth_header, (*state).clone())
            .ok_or_else(|| Box::new(HttpResponse::Unauthorized().json("Failed to extract converter token claims")));
    }

    match decode::<Claims>(
        auth_header.trim_start_matches("Bearer "),
        &JWT_DECODING_KEY,
        &JWT_VALIDATION,
    ) {
        Ok(token_data) => {
            let claims = token_data.claims;
            if claims.typ.as_deref() == Some("refresh") {
                return Err(Box::new(HttpResponse::Unauthorized().json("Refresh token cannot be used for API access")));
            }
            if claims.typ.as_deref() == Some(SIGNATURE_TOKEN_TYPE) {
                return Err(Box::new(HttpResponse::Unauthorized().json("Signature token cannot be used for API access")));
            }
            if is_revoked(&claims) {
                return Err(Box::new(HttpResponse::Unauthorized().json("Token has been revoked")));
            }
            Ok(claims)
        }
        Err(e) => {
            tracing::debug!(error = %e, "token validation failed");
            Err(Box::new(HttpResponse::Unauthorized().json("Invalid or expired token")))
        }
    }
}

// ---------------- Token lifetimes, ids and revocation ----------------

/// Access-token lifetime in seconds (`JWT_ACCESS_TTL_SECS`, default 900 = 15 min). Clients renew
/// it with the refresh token.
pub static JWT_ACCESS_TTL_SECS: Lazy<i64> = Lazy::new(|| {
    env::var("JWT_ACCESS_TTL_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(900)
});
/// Refresh-token lifetime in seconds (`JWT_REFRESH_TTL_SECS`, default 7 days).
pub static JWT_REFRESH_TTL_SECS: Lazy<i64> = Lazy::new(|| {
    env::var("JWT_REFRESH_TTL_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(7 * 86_400)
});
/// Electronic-signature token lifetime in seconds (`JWT_SIGNATURE_TTL_SECS`,
/// default 120 = 2 minutes) issued by `POST /auth/verify-password`.
pub static JWT_SIGNATURE_TTL_SECS: Lazy<i64> = Lazy::new(|| {
    env::var("JWT_SIGNATURE_TTL_SECS")
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(120)
});

pub const SIGNATURE_TOKEN_TYPE: &str = "signature";

static SIGNATURE_JWT_VALIDATION: Lazy<Validation> = Lazy::new(|| {
    let mut v = Validation::new(Algorithm::HS256);
    v.validate_exp = true;
    v.leeway = 5;
    v
});

/// Short-lived JWT claims issued by `POST /auth/verify-password` for GxP
/// electronic signatures (CPOB / 21 CFR Part 11).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct SignatureClaims {
    pub id: String,
    pub nm: String,
    pub cs: String,
    pub meaning: String,
    pub at: usize,
    pub exp: usize,
    pub jti: String,
    pub typ: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<SignatureScope>,
}

/// The record and target state a signature token is good for.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct SignatureScope {
    pub entity: String,
    pub record_id: String,
    pub to: String,
}

pub fn new_jti() -> String {
    use rand::RngExt;
    let mut rng = rand::rng();
    let bytes: [u8; 16] = rng.random();
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Revoked token ids with their expiry (unix seconds). Process-local; when
/// Redis is enabled every revocation is also written to `flx:jwt:deny:<jti>`
/// and the background sync task pulls other replicas' revocations every few
/// seconds, so a logout propagates cluster-wide within that window.
static DENYLIST: Lazy<dashmap::DashMap<String, i64>> = Lazy::new(dashmap::DashMap::new);
static DENYLIST_REDIS: AtomicBool = AtomicBool::new(false);

pub fn is_jti_revoked(jti: &str) -> bool {
    DENYLIST.contains_key(jti)
}

pub fn is_revoked(claims: &Claims) -> bool {
    match &claims.jti {
        Some(j) => is_jti_revoked(j),
        None => false,
    }
}

/// Revoke a token id (`jti`) until `exp` (unix seconds). Used for logout,
/// refresh-token rotation, and single-use consumption of signature tokens.
pub fn revoke_jti(jti: &str, exp: i64) {
    let now = Utc::now().timestamp();
    if exp <= now || jti.is_empty() {
        return;
    }
    let jti_owned = jti.to_string();
    DENYLIST.insert(jti_owned.clone(), exp);
    if DENYLIST_REDIS.load(Ordering::Relaxed) {
        tokio::spawn(async move {
            if let Ok(mut conn) = crate::database::redis::get_connection().await {
                let ttl = (exp - now).max(1) as u64;
                let _: redis::RedisResult<()> = redis::cmd("SET")
                    .arg(format!("flx:jwt:deny:{}", jti_owned))
                    .arg(exp)
                    .arg("EX")
                    .arg(ttl)
                    .query_async(&mut conn)
                    .await;
            }
        });
    }
}

/// Revoke a token until it expires anyway.
pub fn revoke(claims: &Claims) {
    let Some(jti) = claims.jti.as_deref() else { return };
    revoke_jti(jti, claims.exp as i64);
}

// ---------------- Lasting revocations (flx_idempotency) ----------------
//
// `jwt:<jti>` an access token that was logged out, `rt:<jti>` a refresh token that was used or
// logged out, `rf:<family>` every refresh token that descends from one login.

/// Two uses of one refresh token this close together are a client that sent it twice.
const REFRESH_TWICE_SECS: i64 = 30;

/// Write marker `key`; `false` when it was there.
async fn mark(state: &AppState, key: &str, exp: i64) -> anyhow::Result<bool> {
    let now = Utc::now().timestamp().to_string();
    let doc = serde_json::json!({ "idem_key": key, "request_hash": now, "expires_at": exp });
    match state.store.insert(crate::nocode::idempotency::TABLE, doc).await {
        Ok(_) => Ok(true),
        Err(e) if crate::nocode::sequences::is_duplicate_key_error(&e) => Ok(false),
        Err(e) => Err(e),
    }
}

/// When marker `key` was written (unix seconds).
async fn marked_at(state: &AppState, key: &str) -> anyhow::Result<Option<i64>> {
    use crate::storage::ast::{Filter, Query, Val};
    let q = Query::from(crate::nocode::idempotency::TABLE)
        .select(["request_hash"])
        .r#where(Filter::Eq("idem_key".into(), Val::Str(key.into())))
        .limit(1);
    let rows = state.store.query(&q).await?;
    Ok(rows.first().map(|r| r["request_hash"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0)))
}

/// The login a refresh token descends from.
fn family_of(claims: &Claims) -> &str {
    claims.ext.get("fam").and_then(Value::as_str).or(claims.jti.as_deref()).unwrap_or_default()
}

async fn end_family(state: &AppState, claims: &Claims) -> anyhow::Result<()> {
    mark(state, &format!("rf:{}", family_of(claims)), Utc::now().timestamp() + *JWT_REFRESH_TTL_SECS).await.map(|_| ())
}

/// Use up a refresh token. `Ok(false)`: it was used before, or its login was ended. A copy that
/// turns up later than the original means that somebody else has it, so the whole login ends.
pub async fn use_refresh_token(state: &AppState, claims: &Claims) -> anyhow::Result<bool> {
    let Some(jti) = claims.jti.as_deref() else { return Ok(false) };
    if marked_at(state, &format!("rf:{}", family_of(claims))).await?.is_some() {
        return Ok(false);
    }
    let key = format!("rt:{}", jti);
    if mark(state, &key, claims.exp as i64).await? {
        return Ok(true);
    }
    let used = marked_at(state, &key).await?.unwrap_or(0);
    if Utc::now().timestamp() - used > REFRESH_TWICE_SECS {
        crate::log::log_output("WARN", "AUTH", "refresh", format!("A used refresh token of user {} was presented again; its login is ended", claims.id), true);
        end_family(state, claims).await?;
    }
    Ok(false)
}

/// Log out: the token, and for a refresh token everything that descends from its login.
pub async fn log_out(state: &AppState, claims: &Claims) -> anyhow::Result<()> {
    revoke(claims);
    match (claims.typ.as_deref(), claims.jti.as_deref()) {
        (Some("refresh"), _) => end_family(state, claims).await,
        (_, Some(jti)) if jti.len() <= 100 => mark(state, &format!("jwt:{}", jti), claims.exp as i64).await.map(|_| ()),
        _ => Ok(()),
    }
}

/// Read the logouts of every replica, and those from before a restart.
async fn read_logouts(state: &AppState) -> anyhow::Result<()> {
    let sql = crate::database::state::rehydrate_placeholders(
        // Not a range of keys: most collations do not sort ':' before ';' in front of other text.
        &format!("SELECT idem_key, expires_at FROM {} WHERE idem_key LIKE 'jwt:%' AND expires_at > ?", crate::nocode::idempotency::TABLE),
        state.db_type.as_str(),
    );
    for row in state.db.query_with_params(&sql, vec![DbParam::I64(Utc::now().timestamp())]).await? {
        if let (Some(jti), Some(exp)) = (row["idem_key"].as_str().and_then(|k| k.strip_prefix("jwt:")), row["expires_at"].as_i64()) {
            DENYLIST.insert(jti.to_string(), exp);
        }
    }
    Ok(())
}

/// How long a look at the account of a token is good for (`JWT_USER_CHECK_SECS`, default 30; 0 = never look).
static USER_CHECK_SECS: Lazy<u64> =
    Lazy::new(|| env::var("JWT_USER_CHECK_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(30));
static ACTIVE_USERS: Lazy<moka::future::Cache<String, bool>> = Lazy::new(|| {
    moka::future::Cache::builder().max_capacity(100_000).time_to_live(std::time::Duration::from_secs((*USER_CHECK_SECS).max(1))).build()
});

/// Does the account of a token issued by `/login` have to be looked at?
pub fn has_account(state: &AppState, claims: &Claims) -> bool {
    *USER_CHECK_SECS > 0 && state.require_auth && claims.typ.is_none() && claims.jti.is_some()
}

/// Is the account of `claims` still there and enabled?
pub async fn account_is_active(state: &AppState, claims: &Claims) -> anyhow::Result<bool> {
    use crate::storage::ast::{Filter, Query, Val};
    if let Some(known) = ACTIVE_USERS.get(&claims.id).await {
        return Ok(known);
    }
    let id = claims.id.parse().map_or_else(|_| Val::Str(claims.id.clone()), Val::I64);
    let q = Query::from("flx_users").select(["id"]).r#where(crate::core::active_user(Filter::Eq("id".into(), id))).limit(1);
    let active = !state.store.query(&q).await?.is_empty();
    ACTIVE_USERS.insert(claims.id.clone(), active).await;
    Ok(active)
}

/// Keep the revocations current: from the database, and faster through Redis where there is one.
pub async fn spawn_denylist_sync(state: web::Data<AppState>) {
    let use_redis = state.is_cachedb;
    if let Err(e) = read_logouts(&state).await {
        crate::log::log_output("ERROR", "AUTH", "logouts", e.to_string(), true);
    }
    DENYLIST_REDIS.store(use_redis, Ordering::Relaxed);
    let every = env::var("JWT_DENYLIST_SYNC_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(5u64).max(1);
    crate::workers::spawn("logouts", std::time::Duration::from_secs(every * 3 + 60), move || {
        let state = state.clone();
        async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(every)).await;
                crate::workers::beat("logouts");
                let now = Utc::now().timestamp();
                DENYLIST.retain(|_, exp| *exp > now);
                if let Err(e) = read_logouts(&state).await {
                    crate::log::log_output("ERROR", "AUTH", "logouts", e.to_string(), true);
                }
                if !use_redis {
                    continue;
                }
                let Ok(mut conn) = crate::database::redis::get_connection().await else { continue };
                let mut cursor: u64 = 0;
                loop {
                    let res: redis::RedisResult<(u64, Vec<String>)> = redis::cmd("SCAN")
                        .arg(cursor)
                        .arg("MATCH")
                        .arg("flx:jwt:deny:*")
                        .arg("COUNT")
                        .arg(200)
                        .query_async(&mut conn)
                        .await;
                    let Ok((next, keys)) = res else { break };
                    if !keys.is_empty() {
                        let vals: redis::RedisResult<Vec<Option<i64>>> =
                            redis::cmd("MGET").arg(&keys).query_async(&mut conn).await;
                        if let Ok(vals) = vals {
                            for (k, v) in keys.iter().zip(vals) {
                                if let (Some(jti), Some(exp)) = (k.strip_prefix("flx:jwt:deny:"), v) {
                                    DENYLIST.insert(jti.to_string(), exp);
                                }
                            }
                        }
                    }
                    cursor = next;
                    if cursor == 0 {
                        break;
                    }
                }
            }
        }
    });
}

/// Issue a refresh token (no roles, `typ = "refresh"`) that follows `previous`, or starts a new
/// login. Returns `(token, exp)`.
pub fn create_refresh_token(id_user: &str, name: &str, previous: Option<&Claims>) -> (String, usize) {
    let jti = new_jti();
    let family = previous.map_or(jti.as_str(), family_of).to_string();
    let exp = (Utc::now().timestamp() + *JWT_REFRESH_TTL_SECS) as usize;
    let claims = Claims {
        id: id_user.to_string(),
        nm: name.to_string(),
        exp,
        at: Utc::now().timestamp() as usize,
        rl: String::new(),
        cs: String::new(),
        jti: Some(jti),
        typ: Some("refresh".to_string()),
        ext: Map::from_iter([("fam".to_string(), Value::String(family))]),
    };
    (encode(&Header::default(), &claims, &JWT_ENCODING_KEY).unwrap_or_default(), exp)
}

/// Verify a refresh token presented as `Bearer …` (signature, expiry, type, revocation).
pub fn verify_refresh_token(auth_header: &str) -> Result<Claims, &'static str> {
    let token = auth_header.trim_start_matches("Bearer ").trim();
    let data = decode::<Claims>(token, &JWT_DECODING_KEY, &JWT_VALIDATION).map_err(|_| "Invalid or expired refresh token")?;
    if data.claims.typ.as_deref() != Some("refresh") {
        return Err("Not a refresh token");
    }
    if is_revoked(&data.claims) {
        return Err("Refresh token has been revoked");
    }
    Ok(data.claims)
}

/// Issue a short-lived GxP electronic-signature token (`typ = "signature"`,
/// default TTL 120 s via `JWT_SIGNATURE_TTL_SECS`). Returns `(token, exp, ttl_secs)`.
pub fn create_signature_token(claims: &Claims, meaning: &str, scope: Option<SignatureScope>) -> Result<(String, usize, i64), String> {
    let ttl = *JWT_SIGNATURE_TTL_SECS;
    let now = Utc::now().timestamp();
    let exp = (now + ttl) as usize;
    let sig_claims = SignatureClaims {
        id: claims.id.clone(),
        nm: claims.nm.clone(),
        cs: claims.cs.clone(),
        meaning: meaning.trim().to_string(),
        at: now as usize,
        exp,
        jti: new_jti(),
        typ: SIGNATURE_TOKEN_TYPE.to_string(),
        scope,
    };
    let token = encode(&Header::default(), &sig_claims, &JWT_ENCODING_KEY)
        .map_err(|e| format!("Failed to encode signature token: {}", e))?;
    Ok((token, exp, ttl))
}

/// Verify an `X-Signature-Token` JWT (HS256 signature, expiry, `typ = "signature"`,
/// non-empty `id`/`meaning`, and not yet revoked/consumed).
pub fn verify_signature_token(raw_token: &str) -> Result<SignatureClaims, &'static str> {
    let token = raw_token.trim().trim_start_matches("Bearer ").trim();
    if token.is_empty() {
        return Err("Empty signature token");
    }
    let data = decode::<SignatureClaims>(token, &JWT_DECODING_KEY, &SIGNATURE_JWT_VALIDATION)
        .map_err(|_| "Invalid or expired signature token")?;
    let c = data.claims;
    if c.typ != SIGNATURE_TOKEN_TYPE {
        return Err("Not a signature token");
    }
    if c.id.trim().is_empty() || c.meaning.trim().is_empty() {
        return Err("Malformed signature token");
    }
    if is_jti_revoked(&c.jti) {
        return Err("Signature token has already been used or revoked");
    }
    Ok(c)
}

// ---------------- Converter (external IDP) JWT verification ----------------

/// Verification configuration for externally-issued (converter_token) JWTs,
/// loaded once from environment variables.
struct ConverterVerifyConfig {
    /// Key used to verify the signature; `None` means no key was configured.
    decoding_key: Option<DecodingKey>,
    /// Allowed signing algorithms (non-empty when `decoding_key` is set).
    algorithms: Vec<Algorithm>,
    /// Expected `iss` values, if enforcement is desired.
    issuer: Option<Vec<String>>,
    /// Expected `aud` values, if enforcement is desired.
    audience: Option<Vec<String>>,
    /// Operator explicitly accepts unverified tokens (signature delegated to an
    /// upstream gateway). Only honored when no `decoding_key` is configured.
    insecure_skip_verify: bool,
}

static CONVERTER_VERIFY: Lazy<ConverterVerifyConfig> = Lazy::new(load_converter_verify_config);
static CONVERTER_INSECURE_WARNED: AtomicBool = AtomicBool::new(false);
static CONVERTER_MISCONFIG_WARNED: AtomicBool = AtomicBool::new(false);

fn parse_jwt_alg(s: &str) -> Option<Algorithm> {
    match s.trim().to_ascii_uppercase().as_str() {
        "HS256" => Some(Algorithm::HS256),
        "HS384" => Some(Algorithm::HS384),
        "HS512" => Some(Algorithm::HS512),
        "RS256" => Some(Algorithm::RS256),
        "RS384" => Some(Algorithm::RS384),
        "RS512" => Some(Algorithm::RS512),
        "ES256" => Some(Algorithm::ES256),
        "ES384" => Some(Algorithm::ES384),
        "PS256" => Some(Algorithm::PS256),
        "PS384" => Some(Algorithm::PS384),
        "PS512" => Some(Algorithm::PS512),
        "EDDSA" => Some(Algorithm::EdDSA),
        _ => None,
    }
}

fn split_csv_env(name: &str) -> Option<Vec<String>> {
    let raw = env::var(name).ok()?;
    let items: Vec<String> = raw
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if items.is_empty() { None } else { Some(items) }
}

fn load_converter_verify_config() -> ConverterVerifyConfig {
    let issuer = split_csv_env("CONVERTER_JWT_ISSUER");
    let audience = split_csv_env("CONVERTER_JWT_AUDIENCE");
    let insecure_skip_verify = env::var("CONVERTER_JWT_INSECURE_SKIP_VERIFY")
        .map(|v| matches!(v.to_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);
    let explicit_alg = env::var("CONVERTER_JWT_ALG").ok().and_then(|s| parse_jwt_alg(&s));

    // Symmetric secret (HS*) takes precedence if provided.
    if let Ok(secret) = env::var("CONVERTER_JWT_SECRET")
        && !secret.is_empty() {
            let alg = explicit_alg.unwrap_or(Algorithm::HS256);
            return ConverterVerifyConfig {
                decoding_key: Some(DecodingKey::from_secret(secret.as_bytes())),
                algorithms: vec![alg],
                issuer,
                audience,
                insecure_skip_verify,
            };
        }

    // Asymmetric public key (PEM). Allow `\n`-escaped single-line env values.
    if let Ok(pem_raw) = env::var("CONVERTER_JWT_PUBLIC_KEY")
        && !pem_raw.trim().is_empty() {
            let pem = pem_raw.replace("\\n", "\n");
            let alg = explicit_alg.unwrap_or(Algorithm::RS256);
            let key_res = match alg {
                Algorithm::ES256 | Algorithm::ES384 => DecodingKey::from_ec_pem(pem.as_bytes()),
                Algorithm::EdDSA => DecodingKey::from_ed_pem(pem.as_bytes()),
                _ => DecodingKey::from_rsa_pem(pem.as_bytes()),
            };
            match key_res {
                Ok(key) => {
                    return ConverterVerifyConfig {
                        decoding_key: Some(key),
                        algorithms: vec![alg],
                        issuer,
                        audience,
                        insecure_skip_verify,
                    };
                }
                Err(e) => {
                    // Configured but invalid: fail closed (no usable key).
                    eprintln!("ERROR: CONVERTER_JWT_PUBLIC_KEY could not be parsed as {:?} PEM: {}", alg, e);
                }
            }
        }

    ConverterVerifyConfig {
        decoding_key: None,
        algorithms: vec![],
        issuer,
        audience,
        insecure_skip_verify,
    }
}

/// Verify an externally-issued JWT (converter_token mode).
/// `auth_header` is the raw `Authorization` value (may include the `Bearer ` prefix).
fn validate_converter_token(auth_header: &str, exp_field: &str) -> Result<(), Box<HttpResponse>> {
    let token = auth_header.trim_start_matches("Bearer ").trim();
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return Err(Box::new(HttpResponse::Unauthorized().json("Invalid token structure")));
    }

    let cfg = &*CONVERTER_VERIFY;

    // Preferred path: cryptographically verify the signature.
    if let Some(key) = &cfg.decoding_key {
        let mut validation = Validation::new(cfg.algorithms[0]);
        validation.algorithms = cfg.algorithms.clone();
        validation.validate_exp = true;
        validation.leeway = 30;
        if let Some(iss) = &cfg.issuer {
            validation.set_issuer(iss.as_slice());
        }
        match &cfg.audience {
            Some(aud) => validation.set_audience(aud.as_slice()),
            None => validation.validate_aud = false,
        }
        return match decode::<Value>(token, key, &validation) {
            Ok(_) => Ok(()),
            Err(e) => {
                eprintln!("Converter JWT verification failed: {}", e);
                Err(Box::new(HttpResponse::Unauthorized().json("Invalid or expired token")))
            }
        };
    }

    // Explicit opt-out: operator delegates signature checks to an upstream gateway.
    if cfg.insecure_skip_verify {
        if !CONVERTER_INSECURE_WARNED.swap(true, Ordering::Relaxed) {
            eprintln!(
                "WARNING: converter_token signature verification is DISABLED \
                 (CONVERTER_JWT_INSECURE_SKIP_VERIFY=true). Tokens are accepted without \
                 cryptographic verification — ensure an upstream gateway validates them."
            );
        }
        // Best-effort expiry check from the unverified payload.
        if let Ok(decoded) = URL_SAFE_NO_PAD.decode(parts[1])
            && let Ok(json) = serde_json::from_slice::<Value>(&decoded)
            && let Some(exp) = json.get(exp_field).and_then(|v| v.as_u64())
            && exp > 0
        {
            let now = Utc::now().timestamp() as u64;
            if now > exp + 30 {
                return Err(Box::new(HttpResponse::Unauthorized().json("Token expired")));
            }
        }
        return Ok(());
    }

    // Fail closed: converter mode active but no verification key and no explicit opt-out.
    if !CONVERTER_MISCONFIG_WARNED.swap(true, Ordering::Relaxed) {
        eprintln!(
            "ERROR: converter_token mode is active but no verification key is configured. \
             Set CONVERTER_JWT_SECRET (HS*) or CONVERTER_JWT_PUBLIC_KEY (RS*/ES*/EdDSA PEM), \
             or set CONVERTER_JWT_INSECURE_SKIP_VERIFY=true to accept unverified tokens. \
             Rejecting all converter_token requests until configured."
        );
    }
    Err(Box::new(HttpResponse::Unauthorized().json("Token verification not configured")))
}

/// Value of the `cs` claim from the first row of `CUSTOM_JWT_QUERY`. Rows come back
/// as JSON objects keyed by column: a single column is used as is; with several
/// columns a `cs` column wins, otherwise the first one. Numbers keep their digits
/// (leading zeros only survive when the column is text). NULL gives "".
pub(crate) fn custom_claim_value(row: &Value) -> String {
    fn scalar(v: &Value) -> String {
        match v {
            Value::String(s) => s.clone(),
            Value::Number(n) => n.to_string(),
            Value::Bool(b) => b.to_string(),
            Value::Null => String::new(),
            other => other.to_string(),
        }
    }
    match row {
        Value::Object(map) => map
            .get("cs")
            .or_else(|| map.values().next())
            .map(scalar)
            .unwrap_or_default(),
        Value::Array(items) => items.first().map(scalar).unwrap_or_default(),
        other => scalar(other),
    }
}

#[cfg(test)]
mod custom_claim_tests {
    use super::custom_claim_value;
    use serde_json::json;

    #[test]
    fn reads_row_object() {
        assert_eq!(custom_claim_value(&json!({"nip": "QA-02"})), "QA-02");
        assert_eq!(custom_claim_value(&json!({"nip": "0012"})), "0012");
        assert_eq!(custom_claim_value(&json!({"nip": 12345})), "12345");
        assert_eq!(custom_claim_value(&json!({"name": "x", "cs": "QA-02"})), "QA-02");
        assert_eq!(custom_claim_value(&json!({"nip": null})), "");
        assert_eq!(custom_claim_value(&json!("QA-02")), "QA-02");
        assert_eq!(custom_claim_value(&json!(["QA-02"])), "QA-02");
    }
}

/// Configured `cs` claim query. Prefers the correctly-spelled env var, falls back to
/// the legacy typo for backward compatibility with existing deployments.
fn custom_jwt_query() -> Option<String> {
    ["CUSTOM_JWT_QUERY", "CUSTOME_JWT_QUERY"]
        .iter()
        .filter_map(|key| env::var(key).ok())
        .map(|sql| sql.trim().to_string())
        .find(|sql| !sql.is_empty())
}

/// Run the `cs` claim query for one user. `Ok("")` means no row or a NULL value.
/// The query text is kept as written (lowercasing broke case-sensitive identifiers
/// and string literals); the user id is always bound, never interpolated.
async fn run_custom_jwt_query(state: &AppState, sql: &str, id_user: &str) -> Result<(String, Map<String, Value>), String> {
    let sql = sql.replace("{:?}", "?");
    let as_text = || vec![DbParam::Str(id_user.to_string())];
    let query = async {
        // PostgreSQL has no implicit cast between text and integer parameters:
        // `user_id = $1` on a BIGINT column fails when the id is bound as text. Bind
        // numeric ids as integers there, and retry as text for text id columns.
        let numeric_id = id_user.parse::<i64>().ok().filter(|n| n.to_string() == id_user);
        match numeric_id {
            Some(n) if state.db_type == crate::model::DbType::Postgres => {
                match state.db.query_with_params(&sql, vec![DbParam::I64(n)]).await {
                    Ok(rows) => Ok(rows),
                    Err(int_err) => state
                        .db
                        .query_with_params(&sql, as_text())
                        .await
                        .map_err(|e| format!("{} (retried with a text id: {})", int_err, e)),
                }
            }
            _ => state.db.query_with_params(&sql, as_text()).await.map_err(|e| e.to_string()),
        }
    };
    // Bounded so a slow query cannot hang logins.
    match tokio::time::timeout(std::time::Duration::from_millis(500), query).await {
        Ok(Ok(rows)) => Ok(rows
            .into_iter()
            .next()
            .map(|row| (custom_claim_value(&row), row.as_object().cloned().unwrap_or_default()))
            .unwrap_or_default()),
        Ok(Err(e)) => Err(e),
        Err(_) => Err("timeout after 500ms".to_string()),
    }
}

/// Boot check: a broken `CUSTOM_JWT_QUERY` only shows up as an empty `cs` claim, which
/// makes every `actor_claim: "cs"` guard fail closed. Try it once for the admin user.
pub async fn check_custom_jwt_query(state: &AppState) {
    use crate::storage::ast::{Filter, Query, Val};
    let Some(sql) = custom_jwt_query() else { return };
    let q = Query::from("flx_users")
        .select(["id"])
        .r#where(Filter::Eq("email".into(), Val::Str("admin".into())))
        .limit(1);
    let rows = state.store.query(&q).await.unwrap_or_default();
    let Some(id) = rows.first().and_then(|row| claim_as_string(row, "id")) else { return };
    match run_custom_jwt_query(state, &sql, &id).await {
        Ok((cs, _)) if cs.is_empty() => eprintln!(
            "WARNING: CUSTOM_JWT_QUERY returned no value for the admin user (id {}); its `cs` claim \
             will be empty. Ignore this if admin has no such value, otherwise check the query.",
            id
        ),
        Ok(_) => {}
        Err(e) => eprintln!("WARNING: CUSTOM_JWT_QUERY failed, `cs` claims will be empty: {}", e),
    }
}

/// What `CUSTOM_JWT_QUERY` adds for a user: `cs` and the further claims.
pub(crate) async fn custom_claims(state: &AppState, id_user: &str) -> (String, Map<String, Value>) {
    let Some(sql) = custom_jwt_query() else { return Default::default() };
    match run_custom_jwt_query(state, &sql, id_user).await {
        // This value marks tokens of an external issuer, which `rules.json` does not restrict.
        Ok((cs, _)) if cs == "converter_token" => eprintln!("CUSTOM_JWT_QUERY returned the reserved value 'converter_token'"),
        Ok(row) => return row,
        Err(e) => eprintln!("Error executing custom JWT query: {}", e),
    }
    Default::default()
}

// Handler untuk login dan generate token
pub async fn create_token(
    id_user: String,
    name: String,
    state: web::Data<AppState>,
    roles: String,
) -> String {
    let expiration = Utc::now()
        .checked_add_signed(Duration::seconds(*JWT_ACCESS_TTL_SECS))
        .expect("valid timestamp")
        .timestamp() as usize;

    let custom = custom_claims(&state, &id_user).await;

    let claims = Claims {
        jti: Some(new_jti()),
        typ: None,
        ext: custom.1,
        id: id_user,
        nm: name,
        exp: expiration,
        at: Utc::now().timestamp() as usize,
        rl: roles,
        cs: custom.0,
    };

    match encode(&Header::default(), &claims, &JWT_ENCODING_KEY) {
        Ok(token) => token,
        Err(e) => {
            eprintln!("Failed to create JWT token: {}", e);
            String::new()
        }
    }
}

// Function untuk mengekstrak claims dari token
fn extract_token_claims(token: &str) -> Result<Claims, jsonwebtoken::errors::Error> {
    let token = token.trim_start_matches("Bearer ");

    // Decode token dan ekstrak claims
    let token_data = decode::<Claims>(token, &JWT_DECODING_KEY, &JWT_VALIDATION)?;
    if token_data.claims.typ.as_deref() == Some("refresh")
        || token_data.claims.typ.as_deref() == Some(SIGNATURE_TOKEN_TYPE)
        || is_revoked(&token_data.claims)
    {
        return Err(jsonwebtoken::errors::ErrorKind::InvalidToken.into());
    }

    Ok(token_data.claims)
}

// function JWWT Decoder tanpa validasi key
fn extract_token_claims_no_validation(token: &str, state: web::Data<AppState>) -> Option<Claims> {
    let token = token.trim_start_matches("Bearer ");

    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() < 2 {
        return None;
    }
    let payload_b64 = parts[1];

    let decoded = URL_SAFE_NO_PAD.decode(payload_b64).ok()?;
    let json: Value = serde_json::from_slice(&decoded).ok()?;

    Some(claims_from_converter(&json, &state.converter_token))
}

/// Read a claim as a string. External issuers are inconsistent about types
/// (e.g. `"user_id": 98` vs `"user_id": "98"`), so scalars are stringified
/// instead of being dropped. Missing/null/array/object claims yield `None`.
fn claim_as_string(json: &Value, key: &str) -> Option<String> {
    match json.get(key)? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(match n.as_f64() {
            // 98.0 -> "98" (some encoders emit integers as floats)
            Some(f) if !n.is_i64() && !n.is_u64() && f.fract() == 0.0 && f.abs() < 9e15 => {
                format!("{}", f as i64)
            }
            _ => n.to_string(),
        }),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Read a claim as an unsigned integer, accepting integer, float and
/// numeric-string encodings.
fn claim_as_usize(json: &Value, key: &str) -> Option<usize> {
    match json.get(key)? {
        Value::Number(n) => n
            .as_u64()
            .or_else(|| n.as_f64().filter(|f| *f >= 0.0).map(|f| f as u64))
            .map(|v| v as usize),
        Value::String(s) => s.trim().parse::<usize>().ok(),
        _ => None,
    }
}

/// Map an externally-issued JWT payload to internal `Claims` using the
/// configured `converter_token` field names.
fn claims_from_converter(json: &Value, converter: &ClaimsConverter) -> Claims {
    Claims {
        jti: None,
        typ: None,
        ext: json.as_object().cloned().unwrap_or_default(),
        id: claim_as_string(json, &converter.id).unwrap_or_default(),
        nm: claim_as_string(json, &converter.nm).unwrap_or_default(),
        exp: claim_as_usize(json, &converter.exp).unwrap_or(0),
        at: claim_as_usize(json, &converter.at).unwrap_or(0),
        rl: claim_as_string(json, &converter.rl).unwrap_or_default(),
        cs: claim_as_string(json, &converter.cs).unwrap_or_else(|| "converter_token".to_string()),
    }
}

fn is_ip_whitelisted(req: &actix_web::HttpRequest, whitelist: &[String]) -> bool {
    if whitelist.is_empty() {
        return false;
    }
    let ip = get_client_ip(req);
    if !whitelist.iter().any(|rule| crate::helpers::ip_matches(&ip, rule)) {
        return false;
    }
    // Without TRUST_PROXY_HEADERS the address is that of the connection. A request that came
    // through a proxy then shows the proxy's address, for every client there is.
    let proxied = ["x-forwarded-for", "x-real-ip", "forwarded"].iter().any(|h| req.headers().contains_key(*h));
    if proxied && !*crate::helpers::TRUST_PROXY_HEADERS {
        static WARNED: AtomicBool = AtomicBool::new(false);
        if !WARNED.swap(true, Ordering::Relaxed) {
            crate::log::log_output(
                "WARN", "AUTH", "whitelist",
                format!("{} is in WHITE_LIST_IP but forwards for others; set TRUST_PROXY_HEADERS and TRUSTED_PROXIES. Such requests need a token.", ip),
                true,
            );
        }
        return false;
    }
    true
}

/// Roles that may call `/admin/*`, seed tables and read every audit row
/// (`ADMIN_ROLES`, comma-separated).
static ADMIN_ROLES: Lazy<Vec<String>> = Lazy::new(|| {
    env::var("ADMIN_ROLES")
        .unwrap_or_else(|_| "admin,Super Admin,Administrator".to_string())
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
});

/// Does the caller hold one of `ADMIN_ROLES`? Anonymous and IP-whitelisted
/// callers (role `*`) are not administrators.
pub fn is_admin(claims: &Claims) -> bool {
    ADMIN_ROLES.iter().any(|role| claims.has_role(role))
}

#[cfg(test)]
mod is_admin_tests {
    use super::{is_admin, Claims};

    #[test]
    fn only_named_roles_count() {
        let with = |id: &str, rl: &str| is_admin(&Claims { id: id.into(), rl: rl.into(), ..Claims::default() });
        for rl in ["admin/1", "ADMIN", "user/2,administrator/1", "Super Admin/127"] {
            assert!(with("9", rl), "{rl}");
        }
        // Neither the first user, nor a full bitmask, nor access to `flx_roles` makes an administrator.
        for rl in ["", "127", "*/127", "flx_roles/127", "user/1,viewer/2"] {
            assert!(!with("1", rl), "{rl}");
        }
    }
}

// Contoh penggunaan
pub fn get_user_info_from_token(
    req: &actix_web::HttpRequest,
    state: web::Data<AppState>,
) -> Result<Claims, bool> {
    // 1. Fast path: check if claims were already validated & inserted into request extensions by AuthMiddleware
    use actix_web::HttpMessage;
    if let Some(claims) = req.extensions().get::<Claims>() {
        return Ok(claims.clone());
    }

    if let Some(answer) = crate::api_keys::authenticate(req) {
        return answer.map_err(|_| false);
    }

    if is_ip_whitelisted(req, &state.whitelist_ips) {
        return Ok(Claims::default());
    }

    let auth_str = req
        .headers()
        .get("Authorization")
        .and_then(|h| h.to_str().ok())
        .filter(|s| s.starts_with("Bearer "));

    if let Some(auth) = auth_str {
        if state.converter_token != ClaimsConverter::default() {
            if let Some(claims) = extract_token_claims_no_validation(auth, state.clone()) {
                return Ok(claims);
            } else {
                return Err(false);
            }
        }
        return match extract_token_claims(auth) {
            Ok(claims) => Ok(claims),
            Err(_) => Err(false),
        };
    }

    Err(false)
}

#[derive(Deserialize, Debug, Clone)]
pub struct Rule {
    #[serde(rename = "match")]
    pub endpoint: String,
    pub allows: Vec<AllowDef>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct AllowDef {
    pub method: String,
        #[allow(dead_code)] // parsed for config validation; not consulted at runtime yet
        pub permission_id: String,
    #[serde(rename = "if")]
    pub condition: Option<Conditions>,
    #[serde(default)]
    #[allow(dead_code)] // read by `allowed_fields_in`; flagged until services are wired
    pub allowed_fields: Vec<String>,
    /// Rows this entry grants (same form as `row_scope.filter` of an entity); absent = all.
    #[serde(default)]
    pub row_scope: Option<Value>,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(untagged)]
pub enum Conditions {
    Or { or: Vec<Conditions> },
    And { and: Vec<Conditions> },
    Eq { eq: (String, String) },
}

#[derive(Deserialize)]
struct RulesFile {
    #[serde(default)]
    rule: Vec<Rule>,
}

/// Parse the JSON of `rules.json`. Supports three shapes (most-current first):
///   1) `{ "role": [...], "rule": [Rule, ...] }`  (current schema)
///   2) `[Rule, ...]`                              (legacy flat list)
///   3) `Rule`                                     (legacy single rule)
pub fn parse_rules_value(v: &Value) -> Vec<Rule> {
    if v.is_null() {
        return Vec::new();
    }
    if let Ok(file) = serde_json::from_value::<RulesFile>(v.clone())
        && (!file.rule.is_empty() || v.get("rule").is_some())
    {
        return file.rule;
    }
    if let Ok(rules) = serde_json::from_value::<Vec<Rule>>(v.clone()) {
        return rules;
    }
    if let Ok(rule) = serde_json::from_value::<Rule>(v.clone()) {
        return vec![rule];
    }
    Vec::new()
}

/// Access rules of the configuration currently in service (hot-reloadable).
fn load_rules() -> std::sync::Arc<Vec<Rule>> {
    crate::registry::current().rules.clone()
}

fn evaluate_condition(condition: &Conditions, claims: &Claims) -> bool {
    match condition {
        Conditions::Or { or } => or.iter().any(|c| evaluate_condition(c, claims)),
        Conditions::And { and } => and.iter().all(|c| evaluate_condition(c, claims)),
        Conditions::Eq { eq } => {
            let (field, value) = eq;
            if field == "$user.role" {
                 // Check if any of the user's roles match the value
                 // claims.get_roles() returns Vec<String> like ["admin", "user/1"]
                 // We need to match precise role or basic role
                 return claims.get_roles().iter().any(|r| {
                     let parts: Vec<&str> = r.split('/').collect();
                     parts[0] == value
                 });
            }
            // Add other field checks if needed, e.g., $user.id
            if field == "$user.id" {
                return &claims.id == value;
            }
            false
        }
    }
}

/// Normalise a route pattern or request path into its non-empty segments.
/// Trailing/duplicate slashes are ignored, so `/banks/1/` == `/banks/1`.
fn path_segments(path: &str) -> impl Iterator<Item = &str> {
    path.split('/').filter(|s| !s.is_empty())
}

/// `true` when `pattern` (e.g. `/banks/{id}`) matches `path` (e.g. `/banks/42`).
/// A `{param}` segment matches any single segment; other segments must be equal.
fn route_matches(pattern: &str, path: &str) -> bool {
    let route_parts: Vec<&str> = path_segments(pattern).collect();
    let path_parts: Vec<&str> = path_segments(path).collect();
    if route_parts.len() != path_parts.len() {
        return false;
    }
    route_parts
        .iter()
        .zip(path_parts.iter())
        .all(|(r, p)| (r.starts_with('{') && r.ends_with('}')) || r == p)
}

/// Shared rule-matching core used by both `check_access` and the `allowed_fields` helpers.
/// Takes the first rule whose `match` pattern fits `current_path` (plus any later rule with the
/// same pattern) and returns every `allows[]` entry for `current_method` whose `if` holds, so
/// one method may be granted to several roles in separate entries.
fn match_allows<'a>(
    rules: &'a [Rule],
    claims: &Claims,
    current_path: &str,
    current_method: &str,
) -> Result<Vec<&'a AllowDef>, String> {
    let first = rules
        .iter()
        .find(|r| route_matches(&r.endpoint, current_path))
        .ok_or_else(|| format!("Rule not defined for endpoint: {}", current_path))?;
    let mut entries = rules
        .iter()
        .filter(|r| path_segments(&r.endpoint).eq(path_segments(&first.endpoint)))
        .flat_map(|r| &r.allows)
        .filter(|a| a.method.trim().eq_ignore_ascii_case(current_method.trim()))
        .peekable();
    if entries.peek().is_none() {
        return Err(format!("Method {} not allowed for this rule", current_method));
    }
    let granted: Vec<&AllowDef> =
        entries.filter(|a| a.condition.as_ref().is_none_or(|c| evaluate_condition(c, claims))).collect();
    if granted.is_empty() {
        return Err("Access denied by rule condition".to_string());
    }
    Ok(granted)
}

pub fn evaluate_access(rules: &[Rule], claims: &Claims, current_path: &str, current_method: &str) -> Result<(), String> {
    match_allows(rules, claims, current_path, current_method)?;
    if !may_manage_accounts(claims, current_path, current_method) {
        return Err("Only administrators may change accounts and roles".to_string());
    }
    Ok(())
}

/// Tokens of an external issuer (`converter_token`) follow `rules.json` like any other, unless
/// `CONVERTER_SKIP_RULES=true` leaves the decision to that issuer.
fn rules_are_skipped(claims: &Claims) -> bool {
    static SKIP: Lazy<bool> = Lazy::new(|| env_flag("CONVERTER_SKIP_RULES"));
    claims.cs == "converter_token" && *SKIP
}

fn env_flag(name: &str) -> bool {
    env::var(name).is_ok_and(|v| matches!(v.trim().to_lowercase().as_str(), "1" | "true" | "yes" | "on"))
}

/// Writes to the accounts and their roles decide who is an administrator, so a rule alone does not
/// open them: the caller also needs one of `USER_ADMIN_ROLES` (default: `ADMIN_ROLES`).
fn may_manage_accounts(claims: &Claims, path: &str, method: &str) -> bool {
    static MANAGERS: Lazy<Option<Vec<String>>> = Lazy::new(|| split_csv_env("USER_ADMIN_ROLES"));
    let mut parts = path_segments(path);
    let route = match parts.next() {
        Some("import") => parts.next(),
        first => first,
    };
    if method.eq_ignore_ascii_case("GET") || !matches!(route, Some("flx_users" | "flx_roles")) {
        return true;
    }
    is_admin(claims) || MANAGERS.as_ref().is_some_and(|roles| roles.iter().any(|r| claims.has_role(r)))
}

/// Refusal of a caller who may not do `req` at all. Asked before the body is read, so that nobody
/// else can make the server store uploads.
pub fn refused_early(state: &web::Data<AppState>, route: &str, req: &actix_web::HttpRequest) -> Option<String> {
    if state.is_anonymous(route, req.method().as_str()) {
        return None;
    }
    match get_user_info_from_token(req, state.clone()) {
        Ok(claims) => check_access(&claims, req).err().map(|e| format!("Unauthorized: {}", e)),
        Err(_) => Some("Invalid token".to_string()),
    }
}

pub fn check_access(claims: &Claims, req: &actix_web::HttpRequest) -> Result<(), String> {
    if rules_are_skipped(claims) {
        return Ok(());
    }

    let rules = load_rules();
    let current_path = req.path();
    let current_method = req.method().as_str();

    evaluate_access(&rules, claims, current_path, current_method)
}

// ---------------------------------------------------------------------------
// allowed_fields enforcement
// ---------------------------------------------------------------------------

// NOTE: the `#[allow(dead_code)]` markers below can be dropped once the
// services call `enforce_allowed_fields` / `retain_fields_on`.

/// Keys that are never subject to `allowed_fields` filtering (primary key).
const ALWAYS_ALLOWED_FIELDS: &[&str] = &["id"];

fn is_always_allowed(key: &str) -> bool {
    ALWAYS_ALLOWED_FIELDS.iter().any(|k| k.eq_ignore_ascii_case(key))
}

/// Pure variant of [`allowed_fields_for`] over an explicit rule set, so tests can
/// inject rules without touching the on-disk `rules.json`.
/// `None` = no restriction (no matching rule/allow, or `allowed_fields` empty).
pub fn allowed_fields_in(
    rules: &[Rule],
    claims: &Claims,
    current_path: &str,
    current_method: &str,
) -> Option<Vec<String>> {
    let granted = match_allows(rules, claims, current_path, current_method).ok()?;
    // One entry without a restriction grants every field.
    if granted.iter().any(|a| a.allowed_fields.is_empty()) {
        return None;
    }
    let mut fields: Vec<String> = granted.iter().flat_map(|a| a.allowed_fields.iter().cloned()).collect();
    fields.sort();
    fields.dedup();
    Some(fields)
}

/// Return the `allowed_fields` of the `rules.json` allow entry that matched this
/// request (same matching as [`check_access`]: path pattern with `{param}`
/// segments, trailing slashes ignored, method case-insensitive, `if` condition).
///
/// `None` means **no restriction applies**: converter tokens, no matching rule,
/// access denied (callers must still run `check_access` first), or an empty
/// `allowed_fields` list. `Some(fields)` means only those fields (plus `id`)
/// may be written or returned.
pub fn allowed_fields_for(claims: &Claims, req: &actix_web::HttpRequest) -> Option<Vec<String>> {
    if rules_are_skipped(claims) {
        return None;
    }
    allowed_fields_in(&load_rules(), claims, req.path(), req.method().as_str())
}

/// [`allowed_fields_for`] for another endpoint than the one being called.
pub fn allowed_fields_at(claims: &Claims, path: &str, method: &str) -> Option<Vec<String>> {
    if rules_are_skipped(claims) {
        return None;
    }
    allowed_fields_in(&load_rules(), claims, path, method)
}

/// Strict write-side check over an already-resolved restriction.
/// `body` may be an object or an array of objects (bulk insert).
pub fn enforce_fields_on(allowed: &[String], body: &Value) -> Result<(), String> {
    let check_obj = |map: &serde_json::Map<String, Value>| -> Result<(), String> {
        for key in map.keys() {
            if is_always_allowed(key) || allowed.iter().any(|f| f == key) {
                continue;
            }
            return Err(format!("field '{}' is not permitted for this role", key));
        }
        Ok(())
    };
    match body {
        Value::Object(map) => check_obj(map),
        Value::Array(items) => items
            .iter()
            .filter_map(Value::as_object)
            .try_for_each(check_obj),
        _ => Ok(()),
    }
}

/// Enforce `allowed_fields` on a POST/PUT/PATCH request body (403 semantics).
///
/// If a restriction applies to this request (see [`allowed_fields_for`]), any
/// top-level key of the body object (or of each object in a body array) that is
/// neither in `allowed_fields` nor the primary key `id` yields
/// `Err("field '<k>' is not permitted for this role")`. The body is not
/// modified. Returns `Ok(())` for other methods or when no restriction applies.
/// Call it right after `check_access` and before the service adds audit fields
/// such as `created_by_id`.
pub fn enforce_allowed_fields(
    claims: &Claims,
    req: &actix_web::HttpRequest,
    body: &mut Value,
) -> Result<(), String> {
    let method = req.method().as_str();
    if !(method.eq_ignore_ascii_case("POST")
        || method.eq_ignore_ascii_case("PUT")
        || method.eq_ignore_ascii_case("PATCH"))
    {
        return Ok(());
    }
    match allowed_fields_for(claims, req) {
        Some(allowed) => enforce_fields_on(&allowed, body),
        None => Ok(()),
    }
}

/// Access and `allowed_fields` check for a create on `route` that does not come from
/// `POST /<route>` itself (trigger `create_via_route` with `as_caller`).
pub fn check_create_access(claims: &Claims, route: &str, body: &Value) -> Result<(), String> {
    if rules_are_skipped(claims) {
        return Ok(());
    }
    let rules = load_rules();
    let path = format!("/{}", route);
    evaluate_access(&rules, claims, &path, "POST")?;
    match allowed_fields_in(&rules, claims, &path, "POST") {
        Some(allowed) => enforce_fields_on(&allowed, body),
        None => Ok(()),
    }
}

/// Does `rules.json` say anything about `method` on `/<route>`?
pub fn has_rule(route: &str, method: &str) -> bool {
    let path = format!("/{}", route);
    load_rules()
        .iter()
        .filter(|r| route_matches(&r.endpoint, &path))
        .flat_map(|r| &r.allows)
        .any(|a| a.method.trim().eq_ignore_ascii_case(method))
}

/// May `claims` read `GET /<route>`? `Ok(Some(fields))` when only some fields are allowed.
pub fn check_read_access(claims: &Claims, route: &str) -> Result<Option<Vec<String>>, String> {
    check_path_access(claims, &format!("/{}", route), "GET")
}

/// May `claims` call `method` on `path`? `Ok(Some(fields))` when only some fields are allowed.
pub fn check_path_access(claims: &Claims, path: &str, method: &str) -> Result<Option<Vec<String>>, String> {
    if rules_are_skipped(claims) {
        return Ok(None);
    }
    let rules = load_rules();
    evaluate_access(&rules, claims, path, method)?;
    Ok(allowed_fields_in(&rules, claims, path, method))
}

/// Access and `allowed_fields` check for an update of `route` made by a trigger
/// (`update_via_route` with `as_caller`).
pub fn check_update_access(claims: &Claims, route: &str, id: &str, body: &Value) -> Result<(), String> {
    if rules_are_skipped(claims) {
        return Ok(());
    }
    let rules = load_rules();
    let path = format!("/{}/{}", route, id);
    evaluate_access(&rules, claims, &path, "PUT")?;
    match allowed_fields_in(&rules, claims, &path, "PUT") {
        Some(allowed) => enforce_fields_on(&allowed, body),
        None => Ok(()),
    }
}

/// Access check for a delete of `route` made by a trigger (`delete_via_route` with `as_caller`).
pub fn check_delete_access(claims: &Claims, route: &str, id: &str) -> Result<(), String> {
    if rules_are_skipped(claims) {
        return Ok(());
    }
    evaluate_access(&load_rules(), claims, &format!("/{}/{}", route, id), "DELETE")
}

/// Row filters of the entries that grant `method` on `path`; a row needs to match one of them.
/// `None` = no restriction (one entry without a filter grants every row).
pub fn row_scopes_at(claims: &Claims, path: &str, method: &str) -> Option<Vec<Value>> {
    if rules_are_skipped(claims) {
        return None;
    }
    let rules = load_rules();
    let granted = match_allows(&rules, claims, path, method).ok()?;
    granted.iter().map(|a| a.row_scope.clone()).collect()
}

/// Fields two restrictions leave over; `None` is "no restriction".
pub fn intersect_fields(a: Option<Vec<String>>, b: Option<Vec<String>>) -> Option<Vec<String>> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.into_iter().filter(|f| b.contains(f)).collect()),
        (a, b) => a.or(b),
    }
}

/// Read-side projection over an already-resolved restriction.
pub fn retain_fields_on(allowed: &[String], data: &mut Value) {
    let keep = |key: &str| is_always_allowed(key) || allowed.iter().any(|f| f == key);
    match data {
        Value::Object(map) => map.retain(|k, _| keep(k)),
        Value::Array(items) => {
            for item in items.iter_mut() {
                if let Value::Object(map) = item {
                    map.retain(|k, _| keep(k));
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refresh_token_roundtrip_and_revocation() {
        // SECRET_KEY may be unset in tests: keys derive from an empty secret, still consistent.
        let (rt, exp) = create_refresh_token("42", "Alice", None);
        assert!(exp > Utc::now().timestamp() as usize);
        let claims = verify_refresh_token(&format!("Bearer {}", rt)).expect("valid refresh token");
        assert_eq!(claims.id, "42");
        assert_eq!(claims.typ.as_deref(), Some("refresh"));
        assert!(claims.jti.is_some());
        // A refresh token is never accepted as an access token.
        assert!(extract_token_claims(&rt).is_err());
        // Revocation is immediate and idempotent.
        assert!(!is_revoked(&claims));
        revoke(&claims);
        assert!(is_revoked(&claims));
        assert!(verify_refresh_token(&rt).is_err());
        revoke(&claims);
    }

    fn create_test_rules() -> Vec<Rule> {
        vec![
            Rule {
                endpoint: "/api/test".to_string(),
                allows: vec![
                    AllowDef {
                        method: "GET".to_string(),
                        permission_id: "perm1".to_string(),
                        condition: None,
                        allowed_fields: vec![],
                        row_scope: None,
                    },
                    AllowDef {
                        method: "POST".to_string(),
                         permission_id: "perm2".to_string(),
                        condition: Some(Conditions::Eq { eq: ("$user.role".to_string(), "admin".to_string()) }),
                        allowed_fields: vec![],
                        row_scope: None,
                    }
                ],
            },
            Rule {
                endpoint: "/api/items/{id}".to_string(),
                allows: vec![
                    AllowDef {
                        method: "DELETE".to_string(),
                         permission_id: "perm3".to_string(),
                        condition: Some(Conditions::Or { or: vec![
                            Conditions::Eq { eq: ("$user.role".to_string(), "admin".to_string()) },
                            Conditions::Eq { eq: ("$user.id".to_string(), "123".to_string()) }
                        ]}),
                        allowed_fields: vec![],
                        row_scope: None,
                    }
                ]
            }
        ]
    }

    fn create_claims(role: &str, id: &str) -> Claims {
        let mut claims = Claims {
            jti: None,
            typ: None,
            ext: Default::default(),
            id: id.to_string(),
            ..Claims::default()
        };
        // Assuming format "role/permission"
        // If role doesn't contain '/', append dummy permission
        if role.contains('/') {
            claims.rl = role.to_string();
        } else {
            claims.rl = format!("{}/1", role);
        }
        claims
    }

    #[test]
    fn every_matching_allow_entry_counts() {
        let rules = parse_rules_value(&serde_json::json!([
            { "match": "/t", "allows": [
                { "method": "GET", "permission_id": "1", "if": { "eq": ["$user.role", "a"] }, "allowed_fields": ["x"] },
                { "method": "GET", "permission_id": "2", "if": { "eq": ["$user.role", "b"] }, "allowed_fields": ["y"] }
            ] },
            { "match": "/t/", "allows": [
                { "method": "GET", "permission_id": "3", "if": { "eq": ["$user.role", "c"] } }
            ] }
        ]));
        let fields = |rl: &str| {
            let claims = Claims { rl: rl.into(), ..Claims::default() };
            evaluate_access(&rules, &claims, "/t", "GET").map(|_| allowed_fields_in(&rules, &claims, "/t", "GET"))
        };
        let v = |x: &[&str]| Some(x.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert_eq!(fields("b/1").unwrap(), v(&["y"]));
        assert_eq!(fields("a/1,b/1").unwrap(), v(&["x", "y"]));
        assert_eq!(fields("a/1,c/1").unwrap(), None);
        assert!(fields("d/1").is_err());
    }

    #[test]
    fn test_access_allowed_no_condition() {
        let rules = create_test_rules();
        let claims = create_claims("user", "1");
        
        let result = evaluate_access(&rules, &claims, "/api/test", "GET");
        assert!(result.is_ok());
    }

    #[test]
    fn test_access_denied_condition_fail() {
        let rules = create_test_rules();
        let claims = create_claims("user", "1");
        
        let result = evaluate_access(&rules, &claims, "/api/test", "POST");
        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "Access denied by rule condition");
    }

    #[test]
    fn test_access_allowed_condition_pass() {
        let rules = create_test_rules();
        let claims = create_claims("admin", "1");
        
        let result = evaluate_access(&rules, &claims, "/api/test", "POST");
        assert!(result.is_ok());
    }

    #[test]
    fn test_access_undefined_endpoint() {
        let rules = create_test_rules();
        let claims = create_claims("admin", "1");
        
        let result = evaluate_access(&rules, &claims, "/api/undefined", "GET");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Rule not defined"));
    }

    #[test]
    fn test_access_method_not_allowed() {
        let rules = create_test_rules();
        let claims = create_claims("admin", "1");
        
        let result = evaluate_access(&rules, &claims, "/api/test", "DELETE");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Method DELETE not allowed"));
    }

    #[test]
    fn test_access_parameter_matching() {
        let rules = create_test_rules();
        let claims = create_claims("admin", "1");
        
        let result = evaluate_access(&rules, &claims, "/api/items/999", "DELETE");
        assert!(result.is_ok(), "Admin should be able to delete item 999");
    }

    #[test]
    fn test_access_complex_condition() {
        let rules = create_test_rules();
        let claims = create_claims("user", "123");
        
        let result = evaluate_access(&rules, &claims, "/api/items/888", "DELETE");
        assert!(result.is_ok(), "User 123 should be able to delete via OR condition");

        let claims_fail = create_claims("user", "999");
        let result_fail = evaluate_access(&rules, &claims_fail, "/api/items/888", "DELETE");
        assert!(result_fail.is_err());
    }

    // --- allowed_fields ---

    fn field_rules() -> Vec<Rule> {
        let json = serde_json::json!({
            "role": ["admin"],
            "rule": [
                {
                    "match": "/banks/{id}",
                    "allows": [
                        {
                            "method": "put",
                            "permission_id": "banks_edit",
                            "allowed_fields": ["name", "bank_type_id", "foto"],
                            "if": { "or": [
                                { "eq": ["$user.role", "admin"] },
                                { "eq": ["$user.role", "manager"] }
                            ] }
                        },
                        {
                            "method": "GET",
                            "permission_id": "banks_get_one",
                            "allowed_fields": []
                        }
                    ]
                },
                {
                    "match": "/banks",
                    "allows": [
                        {
                            "method": "GET",
                            "permission_id": "banks_get",
                            "allowed_fields": ["name", "foto"]
                        },
                        {
                            "method": "POST",
                            "permission_id": "banks_add",
                            "allowed_fields": ["name"]
                        }
                    ]
                }
            ]
        });
        serde_json::from_value::<RulesFile>(json).unwrap().rule
    }

    #[test]
    fn test_allowed_fields_in_matched_rule() {
        let rules = field_rules();
        let claims = create_claims("admin", "1");
        assert_eq!(
            allowed_fields_in(&rules, &claims, "/banks/7", "PUT"),
            Some(vec!["bank_type_id".to_string(), "foto".to_string(), "name".to_string()])
        );
    }

    #[test]
    fn test_allowed_fields_in_method_case_insensitive_and_trailing_slash() {
        let rules = field_rules();
        let claims = create_claims("manager", "1");
        // rule method is lowercase "put"; request method uppercase; trailing slash on path
        assert!(allowed_fields_in(&rules, &claims, "/banks/7/", "PUT").is_some());
        assert!(allowed_fields_in(&rules, &claims, "/banks//7", "Put").is_some());
        assert!(allowed_fields_in(&rules, &claims, "/banks/", "get").is_some());
    }

    #[test]
    fn test_allowed_fields_in_param_matches_single_segment_only() {
        let rules = field_rules();
        let claims = create_claims("admin", "1");
        // `{id}` must not swallow two segments
        assert_eq!(allowed_fields_in(&rules, &claims, "/banks/7/extra", "PUT"), None);
        assert!(evaluate_access(&rules, &claims, "/banks/7/extra", "PUT").is_err());
    }

    #[test]
    fn test_allowed_fields_in_none_when_empty_list_or_no_rule_or_denied() {
        let rules = field_rules();
        let claims = create_claims("admin", "1");
        // empty allowed_fields → no restriction
        assert_eq!(allowed_fields_in(&rules, &claims, "/banks/7", "GET"), None);
        // no rule for endpoint → no restriction
        assert_eq!(allowed_fields_in(&rules, &claims, "/accounts", "GET"), None);
        // method not in allows → no restriction
        assert_eq!(allowed_fields_in(&rules, &claims, "/banks/7", "DELETE"), None);
        // condition fails → None (check_access is the one that denies)
        let user = create_claims("user", "1");
        assert_eq!(allowed_fields_in(&rules, &user, "/banks/7", "PUT"), None);
        assert!(evaluate_access(&rules, &user, "/banks/7", "PUT").is_err());
    }

    #[test]
    fn test_enforce_fields_rejects_unlisted_key() {
        let allowed = vec!["name".to_string(), "foto".to_string()];
        let body = serde_json::json!({ "id": 3, "name": "BCA", "balance": 100 });
        let err = enforce_fields_on(&allowed, &body).unwrap_err();
        assert_eq!(err, "field 'balance' is not permitted for this role");
    }

    #[test]
    fn test_enforce_fields_accepts_listed_keys_and_id() {
        let allowed = vec!["name".to_string(), "foto".to_string()];
        let body = serde_json::json!({ "id": 3, "name": "BCA", "foto": null });
        assert!(enforce_fields_on(&allowed, &body).is_ok());
        // bulk array body: each object checked
        let bulk = serde_json::json!([{ "name": "a" }, { "name": "b", "secret": 1 }]);
        assert_eq!(
            enforce_fields_on(&allowed, &bulk).unwrap_err(),
            "field 'secret' is not permitted for this role"
        );
        // non-object body: nothing to enforce
        assert!(enforce_fields_on(&allowed, &Value::String("x".into())).is_ok());
    }

    #[test]
    fn test_retain_fields_filters_array_and_object() {
        let allowed = vec!["name".to_string()];
        let mut arr = serde_json::json!([
            { "id": 1, "name": "BCA", "balance": 5 },
            { "id": 2, "name": "BNI", "balance": 9, "owner": "x" }
        ]);
        retain_fields_on(&allowed, &mut arr);
        assert_eq!(arr, serde_json::json!([{ "id": 1, "name": "BCA" }, { "id": 2, "name": "BNI" }]));

        let mut obj = serde_json::json!({ "id": 1, "name": "BCA", "balance": 5 });
        retain_fields_on(&allowed, &mut obj);
        assert_eq!(obj, serde_json::json!({ "id": 1, "name": "BCA" }));

        let mut scalar = Value::Null;
        retain_fields_on(&allowed, &mut scalar);
        assert_eq!(scalar, Value::Null);
    }

    #[test]
    fn test_enforce_allowed_fields_skips_non_write_methods() {
        // Even with a body full of unknown keys, GET/DELETE are never field-enforced.
        let req = actix_web::test::TestRequest::get().uri("/banks").to_http_request();
        let claims = create_claims("admin", "1");
        let mut body = serde_json::json!({ "anything": 1 });
        assert!(enforce_allowed_fields(&claims, &req, &mut body).is_ok());
        assert_eq!(body, serde_json::json!({ "anything": 1 }));
    }

    #[test]
    fn test_converter_token_has_no_field_restriction() {
        let req = actix_web::test::TestRequest::put().uri("/banks/1").to_http_request();
        let claims = Claims { cs: "converter_token".to_string(), ..Claims::default() };
        assert_eq!(allowed_fields_for(&claims, &req), None);
        let mut body = serde_json::json!({ "secret": 1 });
        assert!(enforce_allowed_fields(&claims, &req, &mut body).is_ok());
        let mut data = serde_json::json!([{ "id": 1, "secret": 1 }]);
        if let Some(allowed) = allowed_fields_for(&claims, &req) {
            retain_fields_on(&allowed, &mut data);
        }
        assert_eq!(data, serde_json::json!([{ "id": 1, "secret": 1 }]));
    }

    fn voltune_converter() -> ClaimsConverter {
        ClaimsConverter {
            id: "user_id".to_string(),
            nm: "name".to_string(),
            exp: "exp".to_string(),
            at: "".to_string(),
            rl: "role".to_string(),
            cs: "".to_string(),
        }
    }

    #[test]
    fn test_converter_token_numeric_id_becomes_string() {
        let payload = serde_json::json!({
            "company_id": 1,
            "exp": 1800971007u64,
            "id": "VLTN-621",
            "name": "Yohanes Wijaya",
            "role": "customer-service",
            "user_id": 98
        });
        let claims = claims_from_converter(&payload, &voltune_converter());
        assert_eq!(claims.id, "98");
        assert_eq!(claims.nm, "Yohanes Wijaya");
        assert_eq!(claims.rl, "customer-service");
        assert_eq!(claims.exp, 1800971007);
        assert_eq!(claims.at, 0);
        assert_eq!(claims.cs, "converter_token");
    }

    #[test]
    fn test_converter_token_string_id_unchanged() {
        let payload = serde_json::json!({ "user_id": "98", "name": "A", "role": "r", "exp": "1800971007" });
        let claims = claims_from_converter(&payload, &voltune_converter());
        assert_eq!(claims.id, "98");
        assert_eq!(claims.exp, 1800971007);
    }

    #[test]
    fn test_converter_token_other_scalar_encodings() {
        let c = voltune_converter();
        let float_id = claims_from_converter(&serde_json::json!({ "user_id": 98.0, "exp": 1800971007.0 }), &c);
        assert_eq!(float_id.id, "98");
        assert_eq!(float_id.exp, 1800971007);
        let negative = claims_from_converter(&serde_json::json!({ "user_id": -5 }), &c);
        assert_eq!(negative.id, "-5");
        let missing = claims_from_converter(&serde_json::json!({ "user_id": null, "role": ["a"] }), &c);
        assert_eq!(missing.id, "");
        assert_eq!(missing.rl, "");
    }

    // --- Claims ---

    #[test]
    fn test_claims_get_roles_single() {
        let claims = Claims {
            jti: None,
            typ: None,
            ext: Default::default(),
            rl: "admin/1".to_string(),
            ..Claims::default()
        };
        let roles = claims.get_roles();
        assert_eq!(roles, vec!["admin/1"]);
    }

    #[test]
    fn test_claims_get_roles_multiple() {
        let claims = Claims {
            jti: None,
            typ: None,
            ext: Default::default(),
            rl: "admin/1,editor/2,viewer/3".to_string(),
            ..Claims::default()
        };
        let roles = claims.get_roles();
        assert_eq!(roles, vec!["admin/1", "editor/2", "viewer/3"]);
    }

    #[test]
    fn test_claims_get_roles_empty() {
        let claims = Claims {
            jti: None,
            typ: None,
            ext: Default::default(),
            rl: "".to_string(),
            ..Claims::default()
        };
        let roles = claims.get_roles();
        assert_eq!(roles, vec![""], "Empty string should produce one empty role");
    }

    #[test]
    fn test_claims_default_values() {
        let claims = Claims::default();
        assert_eq!(claims.id, "");
        assert_eq!(claims.nm, "route_publics");
        assert_eq!(claims.exp, 0);
        assert_eq!(claims.at, 0);
        assert_eq!(claims.rl, "*/127");
        assert_eq!(claims.cs, "");
    }

    #[test]
    fn test_claims_converter_default_values() {
        let conv = ClaimsConverter::default();
        assert_eq!(conv.id, "id");
        assert_eq!(conv.nm, "nm");
        assert_eq!(conv.exp, "exp");
        assert_eq!(conv.at, "at");
        assert_eq!(conv.rl, "rl");
        assert_eq!(conv.cs, "cs");
    }

    #[test]
    fn test_claims_converter_equality() {
        let c1 = ClaimsConverter::default();
        let c2 = ClaimsConverter::default();
        assert_eq!(c1, c2);
    }

    #[test]
    fn test_claims_converter_inequality_when_different() {
        let c = ClaimsConverter {
            id: "user_id".to_string(),
            ..Default::default()
        };
        assert_ne!(c, ClaimsConverter::default());
    }

    // --- evaluate_condition ---

    #[test]
    fn test_condition_eq_user_role_matches() {
        let claims = create_claims("admin", "1");
        let cond = Conditions::Eq {
            eq: ("$user.role".to_string(), "admin".to_string()),
        };
        assert!(evaluate_condition(&cond, &claims));
    }

    #[test]
    fn test_condition_eq_user_role_no_match() {
        let claims = create_claims("user", "1");
        let cond = Conditions::Eq {
            eq: ("$user.role".to_string(), "admin".to_string()),
        };
        assert!(!evaluate_condition(&cond, &claims));
    }

    #[test]
    fn test_condition_eq_user_id_matches() {
        let claims = create_claims("user", "42");
        let cond = Conditions::Eq {
            eq: ("$user.id".to_string(), "42".to_string()),
        };
        assert!(evaluate_condition(&cond, &claims));
    }

    #[test]
    fn test_condition_and_all_true() {
        let claims = create_claims("admin", "42");
        let cond = Conditions::And {
            and: vec![
                Conditions::Eq { eq: ("$user.role".to_string(), "admin".to_string()) },
                Conditions::Eq { eq: ("$user.id".to_string(), "42".to_string()) },
            ],
        };
        assert!(evaluate_condition(&cond, &claims));
    }

    #[test]
    fn test_condition_and_one_false() {
        let claims = create_claims("user", "42");
        let cond = Conditions::And {
            and: vec![
                Conditions::Eq { eq: ("$user.role".to_string(), "admin".to_string()) },
                Conditions::Eq { eq: ("$user.id".to_string(), "42".to_string()) },
            ],
        };
        assert!(!evaluate_condition(&cond, &claims));
    }

    #[test]
    fn test_condition_or_one_true() {
        let claims = create_claims("user", "42");
        let cond = Conditions::Or {
            or: vec![
                Conditions::Eq { eq: ("$user.role".to_string(), "admin".to_string()) },
                Conditions::Eq { eq: ("$user.id".to_string(), "42".to_string()) },
            ],
        };
        assert!(evaluate_condition(&cond, &claims));
    }

    #[test]
    fn test_condition_or_all_false() {
        let claims = create_claims("user", "99");
        let cond = Conditions::Or {
            or: vec![
                Conditions::Eq { eq: ("$user.role".to_string(), "admin".to_string()) },
                Conditions::Eq { eq: ("$user.id".to_string(), "42".to_string()) },
            ],
        };
        assert!(!evaluate_condition(&cond, &claims));
    }

    #[test]
    fn test_claims_has_role_matches_plain_bitmask_and_case() {
        let claims = Claims {
            id: "7".to_string(),
            nm: "Budi".to_string(),
            exp: 9999999999,
            at: 0,
            rl: "operator/1, plant_qa_manager/127, Reviewer".to_string(),
            cs: "0012345".to_string(),
            jti: None,
            typ: None,
            ext: Default::default(),
        };
        assert!(claims.has_role("plant_qa_manager"));
        assert!(claims.has_role("PLANT_QA_MANAGER"));
        assert!(claims.has_role("plant_qa_manager/127"));
        assert!(claims.has_role("operator"));
        assert!(claims.has_role("reviewer"));
        assert!(!claims.has_role("plant_qa"));
        assert!(!claims.has_role("admin"));
        assert!(!claims.has_role(""));
        assert!(!claims.has_role("   "));
        assert_eq!(claims.role_names_csv(), "operator,plant_qa_manager,Reviewer");
    }

    #[test]
    fn test_signature_token_roundtrip_revocation_and_isolation() {
        let claims = Claims {
            id: "42".to_string(),
            nm: "QA Manager".to_string(),
            exp: (Utc::now().timestamp() + 3600) as usize,
            at: Utc::now().timestamp() as usize,
            rl: "plant_qa_manager".to_string(),
            cs: "0012345".to_string(),
            jti: Some(new_jti()),
            typ: None,
            ext: Default::default(),
        };

        let (tok, exp, ttl) = create_signature_token(&claims, "  APPROVED  ", None).unwrap();
        assert_eq!(ttl, *JWT_SIGNATURE_TTL_SECS);
        assert!(exp > Utc::now().timestamp() as usize);

        // Valid signature token decodes with trimmed meaning and user identity
        let decoded = verify_signature_token(&tok).unwrap();
        assert_eq!(decoded.id, "42");
        assert_eq!(decoded.cs, "0012345");
        assert_eq!(decoded.meaning, "APPROVED");
        assert_eq!(decoded.typ, SIGNATURE_TOKEN_TYPE);

        // Signature token cannot be used as a Bearer access token or refresh token
        assert!(extract_token_claims(&tok).is_err());
        assert!(verify_refresh_token(&tok).is_err());

        // Single-use revocation blocks replay
        revoke_jti(&decoded.jti, decoded.exp as i64);
        assert!(verify_signature_token(&tok).is_err());
    }
}

//! Sign-in through OpenID Connect providers: `oidc[]` in `routes.json`.
//!
//! A bearer token whose `iss` is one of the providers is checked against the keys the provider
//! publishes (JWKS). Its claims then become the caller: by default the `flx_users` account with the
//! same e-mail, with the roles of that account and those the token brings.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use jsonwebtoken::jwk::Jwk;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::auth::Claims;
use crate::database::state::AppState;
use crate::storage::ast::{Filter, Query, Val};

fn email() -> String {
    "email".into()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Provider {
    /// Exactly the `iss` of the tokens.
    pub issuer: String,
    /// The `aud` values that are meant for this API.
    #[serde(default)]
    pub audience: crate::nocode::message::OneOrMany,
    /// Default: `jwks_uri` of `<issuer>/.well-known/openid-configuration`.
    #[serde(default)]
    pub jwks_url: Option<String>,
    /// `email`: the caller is the `flx_users` account with the token's e-mail. `none`: the caller is
    /// known only by the token.
    #[serde(default = "email")]
    pub link: String,
    /// `link: "email"` for providers that never say `email_verified` (Microsoft Entra) and whose
    /// addresses are given out by your organisation.
    #[serde(default)]
    pub trust_email: bool,
    /// Claims to read, as dotted paths.
    #[serde(default)]
    pub claims: ClaimNames,
    /// Role of the provider → role here. Roles that are not listed are ignored.
    #[serde(default)]
    pub roles: std::collections::BTreeMap<String, String>,
    /// Roles of everyone who signs in through this provider.
    #[serde(default)]
    pub default_roles: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct ClaimNames {
    pub id: String,
    pub name: String,
    pub email: String,
    pub roles: String,
    pub custom: String,
}

impl Default for ClaimNames {
    fn default() -> Self {
        ClaimNames { id: "sub".into(), name: "name".into(), email: "email".into(), roles: "roles".into(), custom: String::new() }
    }
}

const ALGORITHMS: [Algorithm; 9] = [
    Algorithm::RS256, Algorithm::RS384, Algorithm::RS512, Algorithm::PS256, Algorithm::PS384, Algorithm::PS512,
    Algorithm::ES256, Algorithm::ES384, Algorithm::EdDSA,
];

/// How long keys are used before they are read again, and how soon after a failure.
const KEYS_FRESH: Duration = Duration::from_secs(3600);
const RETRY_AFTER: Duration = Duration::from_secs(10);

#[derive(Default)]
struct Keys {
    known: arc_swap::ArcSwap<Known>,
    /// Held while the keys are read: when that was last tried. Requests with known keys never wait.
    tried: tokio::sync::Mutex<Option<Instant>>,
}

#[derive(Default)]
struct Known {
    read: Option<Instant>,
    by_id: HashMap<String, DecodingKey>,
}

/// Issuer and `jwks_url`.
type Place = (String, Option<String>);
static KEYS: Lazy<dashmap::DashMap<Place, Arc<Keys>>> = Lazy::new(dashmap::DashMap::new);

/// What an account adds to a token, for a minute.
static ACCOUNTS: Lazy<moka::future::Cache<String, Option<Arc<Account>>>> =
    Lazy::new(|| moka::future::Cache::builder().max_capacity(100_000).time_to_live(Duration::from_secs(60)).build());

struct Account {
    id: String,
    name: String,
    roles: String,
    cs: String,
    ext: Map<String, Value>,
}

/// The token of a request and the provider that seems to have issued it.
pub struct Presented {
    token: String,
    provider: Provider,
}

/// `None` unless the request brings a token of a configured provider. Nothing is verified yet.
pub fn presented(req: &actix_web::HttpRequest) -> Option<Presented> {
    let registry = crate::registry::current();
    // An API key says who is calling, whatever else the request carries.
    if registry.oidc.is_empty() || req.headers().contains_key("X-API-Key") {
        return None;
    }
    let token = req.headers().get("Authorization")?.to_str().ok()?.strip_prefix("Bearer ")?.trim();
    let payload = URL_SAFE_NO_PAD.decode(token.split('.').nth(1)?).ok()?;
    let payload: Value = serde_json::from_slice(&payload).ok()?;
    let issuer = payload.get("iss")?.as_str()?;
    let provider = registry.oidc.iter().find(|p| p.issuer == issuer)?.clone();
    Some(Presented { token: token.to_string(), provider })
}

fn at<'a>(payload: &'a Value, path: &str) -> Option<&'a Value> {
    if path.is_empty() {
        return None;
    }
    // Names like "https://example.com/roles" contain dots themselves.
    payload.get(path).or_else(|| path.split('.').try_fold(payload, |v, part| v.get(part)))
}

fn text(payload: &Value, path: &str) -> String {
    match at(payload, path) {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

async fn read_keys(provider: &Provider) -> anyhow::Result<HashMap<String, DecodingKey>> {
    let http = &*crate::helpers::OUTBOUND_HTTP;
    let url = match &provider.jwks_url {
        Some(url) => url.clone(),
        None => {
            let discovery = format!("{}/.well-known/openid-configuration", provider.issuer.trim_end_matches('/'));
            let found: Value = http.get(discovery).send().await?.error_for_status()?.json().await?;
            anyhow::ensure!(found["issuer"] == provider.issuer.as_str(), "the provider calls itself {}", found["issuer"]);
            found["jwks_uri"].as_str().ok_or_else(|| anyhow::anyhow!("no jwks_uri"))?.to_string()
        }
    };
    let set: Value = http.get(url).send().await?.error_for_status()?.json().await?;
    let mut keys = HashMap::new();
    // Key types nobody here knows, and shared secrets, are skipped.
    for raw in set["keys"].as_array().into_iter().flatten().filter(|k| k["kty"] != "oct" && k["use"] != "enc") {
        if let Ok(jwk) = serde_json::from_value::<Jwk>(raw.clone())
            && let Ok(key) = DecodingKey::from_jwk(&jwk)
        {
            keys.insert(jwk.common.key_id.unwrap_or_default(), key);
        }
    }
    anyhow::ensure!(!keys.is_empty(), "no usable keys");
    Ok(keys)
}

fn pick(keys: &HashMap<String, DecodingKey>, id: Option<&str>) -> Option<DecodingKey> {
    match id {
        Some(id) => keys.get(id).cloned(),
        None if keys.len() == 1 => keys.values().next().cloned(),
        None => None,
    }
}

async fn refresh(provider: &Provider, keys: &Keys) {
    let mut tried = keys.tried.lock().await;
    // An unknown id means new keys, or somebody trying: not more than one look per interval.
    if tried.is_some_and(|t| t.elapsed() < RETRY_AFTER) {
        return;
    }
    *tried = Some(Instant::now());
    match read_keys(provider).await {
        Ok(by_id) => keys.known.store(Arc::new(Known { read: Some(Instant::now()), by_id })),
        Err(e) => crate::log::log_output("ERROR", "OIDC", "keys", format!("{}: {}", provider.issuer, e), true),
    }
}

async fn key_for(provider: &Provider, id: Option<&str>) -> Option<DecodingKey> {
    let keys = KEYS.entry((provider.issuer.clone(), provider.jwks_url.clone())).or_default().clone();
    let known = keys.known.load_full();
    if let Some(key) = pick(&known.by_id, id) {
        if known.read.is_none_or(|t| t.elapsed() >= KEYS_FRESH) {
            let provider = provider.clone();
            tokio::spawn(async move { refresh(&provider, &keys).await });
        }
        return Some(key);
    }
    refresh(provider, &keys).await;
    pick(&keys.known.load().by_id, id)
}

async fn account(state: &AppState, email: &str) -> Result<Option<Arc<Account>>, String> {
    if let Some(known) = ACCOUNTS.get(email).await {
        return Ok(known);
    }
    let q = Query::from("flx_users")
        .select(["id", "name"])
        .r#where(crate::core::active_user(Filter::Eq("email".into(), Val::Str(email.into()))))
        .limit(1);
    let rows = state.store.query(&q).await.map_err(|e| {
        crate::log::log_output("ERROR", "OIDC", "account", e.to_string(), true);
        "The account could not be read".to_string()
    })?;
    let found = match rows.first() {
        None => None,
        Some(row) => {
            let id = text(row, "id");
            let (cs, ext) = crate::auth::custom_claims(state, &id).await;
            Some(Arc::new(Account { roles: crate::core::roles_for_user(state, &id).await, name: text(row, "name"), id, cs, ext }))
        }
    };
    ACCOUNTS.insert(email.to_string(), found.clone()).await;
    Ok(found)
}

/// Verify the token and say who is calling.
pub async fn authenticate(state: &AppState, presented: Presented) -> Result<Claims, String> {
    const REFUSED: &str = "Invalid or expired token";
    let Presented { token, provider } = presented;
    let header = jsonwebtoken::decode_header(&token).map_err(|_| REFUSED)?;
    if !ALGORITHMS.contains(&header.alg) {
        return Err(REFUSED.into());
    }
    let key = key_for(&provider, header.kid.as_deref()).await.ok_or("The token is signed with an unknown key")?;
    let mut rules = Validation::new(header.alg);
    rules.set_issuer(&[&provider.issuer]);
    rules.set_audience(provider.audience.as_slice());
    rules.set_required_spec_claims(&["exp", "iss", "aud"]);
    rules.validate_nbf = true;
    let payload = jsonwebtoken::decode::<Value>(&token, &key, &rules).map_err(|e| {
        tracing::debug!(error = %e, issuer = %provider.issuer, "token validation failed");
        REFUSED.to_string()
    })?;
    let payload = payload.claims;
    let mut claims = translate(&provider, &payload);
    if provider.link == "email" {
        let email = text(&payload, &provider.claims.email);
        // Some providers send it as text.
        let verified = match payload.get("email_verified") {
            Some(v) => v == true || v == "true",
            None => provider.trust_email,
        };
        if email.is_empty() || !verified {
            return Err("The token names no verified e-mail address".into());
        }
        let account = account(state, &email).await?.ok_or("There is no active account for this e-mail address")?;
        claims.id = account.id.clone();
        if !account.name.is_empty() {
            claims.nm = account.name.clone();
        }
        claims.rl = [account.roles.as_str(), claims.rl.as_str()].iter().filter(|r| !r.is_empty()).copied().collect::<Vec<_>>().join(",");
        if !account.cs.is_empty() {
            claims.cs = account.cs.clone();
        }
        claims.ext.extend(account.ext.clone());
    }
    if claims.id.is_empty() {
        return Err("The token names no user".into());
    }
    if crate::auth::is_revoked(&claims) {
        return Err("Token has been revoked".into());
    }
    Ok(claims)
}

/// The claims of the token alone.
fn translate(provider: &Provider, payload: &Value) -> Claims {
    let names = &provider.claims;
    let given: Vec<String> = match at(payload, &names.roles) {
        Some(Value::Array(list)) => list.iter().filter_map(|r| r.as_str().map(str::to_string)).collect(),
        Some(Value::String(list)) => list.split([',', ' ']).filter(|r| !r.is_empty()).map(str::to_string).collect(),
        _ => Vec::new(),
    };
    let mut roles: Vec<&str> = provider.default_roles.iter().map(String::as_str).collect();
    roles.extend(given.iter().filter_map(|r| provider.roles.get(r)).map(String::as_str));
    let number = |name: &str| payload.get(name).and_then(Value::as_u64).unwrap_or(0) as usize;
    Claims {
        id: text(payload, &names.id),
        nm: text(payload, &names.name),
        exp: number("exp"),
        at: number("iat"),
        rl: roles.join(","),
        // Reserved: callers with this value are not restricted by `rules.json`.
        cs: Some(text(payload, &names.custom)).filter(|c| c != "converter_token").unwrap_or_default(),
        jti: payload.get("jti").and_then(Value::as_str).map(str::to_string),
        typ: Some("oidc".into()),
        ext: payload.as_object().cloned().unwrap_or_default(),
    }
}

/// Problems of `oidc[]`.
pub fn lint(providers: &[Provider]) -> Vec<String> {
    let mut out = Vec::new();
    for (i, p) in providers.iter().enumerate() {
        let mut problem = |text: String| out.push(format!("oidc[{}] {}", i, text));
        let local = |url: &str| url::Url::parse(url).is_ok_and(|u| matches!(u.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")));
        for url in std::iter::once(&p.issuer).chain(&p.jwks_url) {
            if !url.starts_with("https://") && !local(url) {
                problem(format!("'{}' must be an https:// address", url));
            }
        }
        if p.audience.as_slice().is_empty() {
            problem("needs 'audience': without it, tokens issued for other applications would be accepted".into());
        }
        if !matches!(p.link.as_str(), "email" | "none") {
            problem(format!("link '{}' is neither 'email' nor 'none'", p.link));
        }
        if providers[..i].iter().any(|o| o.issuer == p.issuer) {
            problem(format!("repeats the issuer '{}'", p.issuer));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn claims_are_mapped() {
        let provider: Provider = serde_json::from_value(json!({
            "issuer": "https://id.example.com", "audience": "api", "claims": { "roles": "realm_access.roles", "custom": "https://example.com/dept" },
            "roles": { "erp-sales": "sales/7" }, "default_roles": ["staff"]
        }))
        .unwrap();
        assert!(lint(std::slice::from_ref(&provider)).is_empty());
        let claims = translate(&provider, &json!({ "sub": "u-1", "name": "Ani", "exp": 9, "realm_access": { "roles": ["erp-sales", "admin"] }, "https://example.com/dept": "QA" }));
        assert_eq!((claims.id.as_str(), claims.rl.as_str(), claims.cs.as_str()), ("u-1", "staff,sales/7", "QA"), "a role that is not listed gives nothing");
        assert_eq!(translate(&provider, &json!({ "https://example.com/dept": "converter_token" })).cs, "");
        let bad = Provider { issuer: "http://id.example.com".into(), link: "phone".into(), ..Default::default() };
        assert_eq!(lint(&[bad]).len(), 3);
    }
}

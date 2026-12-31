use std::error::Error;

use actix_multipart::Multipart;
use actix_web::{
    HttpResponse, Responder,
    web::{self, Data},
};
use base64::{self, Engine};
use serde_json::{Value, json};

use crate::rate_limit::{RL_WINDOW_LOGIN, RL_WINDOW_LOGIN_FAIL, RL_WINDOW_VERIFY_PASSWORD};
use crate::storage::ast::{Filter as QF, Query as QQ, Val as QV};
use crate::storage::sql_store::SqlStore;
use crate::{
    AppState,
    auth::create_token,
    crypt::{decrypt_any, hash_password, hash_password_async, is_argon2_hash, verify_password_async},
    helpers::{get_client_ip, multipart_to_json},
    log::log_output,
    model::WebResponse,
};
// removed unused import: DataStore trait not needed in scope for method calls on trait objects
// removed unused import: DataStore trait not needed in scope for method calls on trait objects

// Precomputed Argon2 hash used for a constant-time dummy verification when a
// user is not found, to reduce login user-enumeration via timing differences.
static DUMMY_PASSWORD_HASH: once_cell::sync::Lazy<String> =
    once_cell::sync::Lazy::new(|| hash_password("flx-dummy-credential-for-timing"));

// Env vars are loaded once at process start (dotenv in main()) and never change
// afterward, so resolve login rate-limit settings once instead of on every
// login attempt. Two distinct defaults (10 vs 3) are preserved for
// RATE_LIMIT_LOGIN_PER_MIN to match the pre-existing behavior at each call site.
static RATE_LIMIT_LOGIN_PER_MIN: once_cell::sync::Lazy<i64> = once_cell::sync::Lazy::new(|| {
    std::env::var("RATE_LIMIT_LOGIN_PER_MIN").ok().and_then(|s| s.parse().ok()).unwrap_or(10)
});
static RATE_LIMIT_LOGIN_PER_MIN_BASE: once_cell::sync::Lazy<i64> = once_cell::sync::Lazy::new(|| {
    std::env::var("RATE_LIMIT_LOGIN_PER_MIN").ok().and_then(|s| s.parse().ok()).unwrap_or(3)
});
static RATE_LIMIT_LOGIN_FAIL_USER: once_cell::sync::Lazy<i64> = once_cell::sync::Lazy::new(|| {
    std::env::var("RATE_LIMIT_LOGIN_FAIL_USER")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| std::cmp::max(5_i64, *RATE_LIMIT_LOGIN_PER_MIN_BASE))
});
/// Failures of one account from all addresses together.
static RATE_LIMIT_LOGIN_FAIL_USER_ALL: once_cell::sync::Lazy<i64> = once_cell::sync::Lazy::new(|| {
    std::env::var("RATE_LIMIT_LOGIN_FAIL_USER_ALL")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| RATE_LIMIT_LOGIN_FAIL_USER.saturating_mul(20))
});
static RATE_LIMIT_LOGIN_FAIL_IP: once_cell::sync::Lazy<i64> = once_cell::sync::Lazy::new(|| {
    std::env::var("RATE_LIMIT_LOGIN_FAIL_IP")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| std::cmp::max(20_i64, RATE_LIMIT_LOGIN_PER_MIN_BASE.saturating_mul(5)))
});
static RATE_LIMIT_VERIFY_PASSWORD_PER_MIN: once_cell::sync::Lazy<i64> = once_cell::sync::Lazy::new(|| {
    std::env::var("RATE_LIMIT_VERIFY_PASSWORD_PER_MIN")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10)
});

pub async fn login(state: web::Data<AppState>, req: actix_web::HttpRequest) -> impl Responder {
    // Rate limit by IP (fixed window) — allow disabling with 0 or -1
    let ip_key = get_client_ip(&req);
    let limit_i64: i64 = *RATE_LIMIT_LOGIN_PER_MIN;
    if limit_i64 > 0 {
        let limit = (limit_i64.min(u32::MAX as i64)) as u32;
        if !RL_WINDOW_LOGIN.allow(&format!("login:{}", ip_key), limit).await {
            return HttpResponse::TooManyRequests().json(WebResponse {
                success: false,
                message: "Too many login attempts".into(),
                total_data: 0,
                data: Value::Null,
            });
        }
    }
    // Parse Authorization Basic header safely
    let Some(hdr) = req.headers().get("Authorization") else {
        return HttpResponse::Unauthorized().json(WebResponse {
            success: false,
            message: "Missing Authorization".into(),
            total_data: 0,
            data: Value::Null,
        });
    };
    let Ok(hstr) = hdr.to_str() else {
        return HttpResponse::Unauthorized().json(WebResponse {
            success: false,
            message: "Invalid Authorization".into(),
            total_data: 0,
            data: Value::Null,
        });
    };
    let Some(b64) = hstr.strip_prefix("Basic ") else {
        return HttpResponse::Unauthorized().json(WebResponse {
            success: false,
            message: "Expect Basic".into(),
            total_data: 0,
            data: Value::Null,
        });
    };
    let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(b64) else {
        return HttpResponse::Unauthorized().json(WebResponse {
            success: false,
            message: "Invalid base64".into(),
            total_data: 0,
            data: Value::Null,
        });
    };
    let Ok(pair) = String::from_utf8(bytes) else {
        return HttpResponse::Unauthorized().json(WebResponse {
            success: false,
            message: "Invalid credentials".into(),
            total_data: 0,
            data: Value::Null,
        });
    };
    let mut parts = pair.splitn(2, ":");
    let email = parts.next().unwrap_or("");
    let pass_in = parts.next().unwrap_or("");

    // Query via DataStore; for SQL we can still use SqlStore preview in debug
    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
    // DB-specific cast for password so we always read it as string
    let pass_expr: &str = match state.db_type.as_str() {
        "mysql" | "postgres" => "CAST(password as CHAR(255)) as password",
        "sqlite" => "CAST(password as TEXT) as password",
        "mssql" => "CAST(password as NVARCHAR(255)) as password",
        _ => "password",
    };
    let q_user = QQ::from("flx_users")
        .select(["id", "name", pass_expr]) // columns needed for auth
        .r#where(active_user(QF::Eq("email".into(), QV::Str(email.to_string()))))
        .limit(1);
    if *crate::ISDEBUG {
        let (sql_dbg, _params_dbg) = ds.preview_sql(&q_user);
        log_output("QUERY", "POST", "login", sql_dbg.clone(), true);
    } else {
        log_output(
            "QUERY",
            "POST",
            "login",
            format!("AST flx_users where email=? (db={})", state.db_type),
            true,
        );
    }
    let rows = match state.store.query(&q_user).await {
        Ok(rows) => rows,
        Err(e) => {
            // Distinguish "database unreachable" from "credentials invalid": silently
            // treating a DB error as an empty result set makes every outage look like
            // a wrong password to the caller and to anyone reading auth failure logs.
            log_output(
                "ERROR",
                "core.rs/login",
                "flx_users-query",
                format!("Login query failed: {}", e),
                true,
            );
            return HttpResponse::ServiceUnavailable().json(WebResponse {
                success: false,
                message: "Service temporarily unavailable".into(),
                total_data: 0,
                data: Value::Null,
            });
        }
    };
    let (password_db, id_user_str, name) = if let Some(row0) = rows.first() {
        let password = row0
            .get("password")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string()
            .replace(" ", "");
        // Accept id either as number or string; normalize to String for JWT
        let id = row0
            .get("id")
            .and_then(|v| {
                if let Some(n) = v.as_i64() {
                    Some(n.to_string())
                } else if let Some(s) = v.as_str() {
                    Some(s.to_string())
                } else if let Some(obj) = v.as_object() {
                    obj.get("$oid")
                        .and_then(|x| x.as_str())
                        .map(|s| s.to_string())
                } else {
                    None
                }
            })
            .unwrap_or_default();
        let name = row0
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        (password, id, name)
    } else {
        ("".to_string(), String::new(), "".to_string())
    };

    // Failure limits within a 5-minute window, per user and address, per user, and per IP. Checked before the
    // password: once exhausted, even the right one is refused, otherwise guessing
    // could simply continue. A value <= 0 disables that limiter.
    let as_limit = |v: i64| u32::try_from(v.min(u32::MAX as i64)).ok().filter(|l| *l > 0);
    let fail_limits: Vec<(String, u32)> = [
        as_limit(*RATE_LIMIT_LOGIN_FAIL_USER).map(|l| (format!("loginfail:user:{}|{}", email.to_lowercase(), ip_key), l)),
        // Counted apart, or anyone who knows an e-mail address could keep its owner out.
        as_limit(*RATE_LIMIT_LOGIN_FAIL_USER_ALL).map(|l| (format!("loginfail:user:{}", email.to_lowercase()), l)),
        as_limit(*RATE_LIMIT_LOGIN_FAIL_IP).map(|l| (format!("loginfail:ip:{}", ip_key), l)),
    ]
    .into_iter()
    .flatten()
    .collect();
    let mut exhausted = false;
    for (key, limit) in &fail_limits {
        exhausted = exhausted || RL_WINDOW_LOGIN_FAIL.exhausted(key, *limit).await;
    }
    if exhausted {
        return HttpResponse::TooManyRequests().json(WebResponse {
            success: false,
            message: "Too many login attempts".into(),
            total_data: 0,
            data: Value::Null,
        });
    }

    // Verify credentials. New credentials are stored as one-way Argon2 hashes.
    // Legacy deployments may still hold AES-encrypted (reversible) passwords, so
    // we transparently verify those and opportunistically re-hash on success.
    let user_found = !id_user_str.is_empty();
    let stored_is_legacy = !password_db.is_empty() && !is_argon2_hash(&password_db);
    let password_ok = if is_argon2_hash(&password_db) {
        verify_password_async(pass_in.to_string(), password_db.clone()).await
    } else if stored_is_legacy {
        // Legacy reversible format: compare against the decrypted value.
        decrypt_any(&state.encrypt_key, &password_db).is_ok_and(|p| p == pass_in)
    } else {
        // No stored credential (user absent/disabled). Run a dummy verify so the
        // response time is comparable to the valid-user path.
        let _ = verify_password_async(pass_in.to_string(), DUMMY_PASSWORD_HASH.clone()).await;
        false
    };

    if !password_ok {
        for (key, limit) in &fail_limits {
            RL_WINDOW_LOGIN_FAIL.allow(key, *limit).await;
        }

        return HttpResponse::Unauthorized().json(WebResponse {
            success: false,
            message: "Login Failed".to_string(),
            total_data: 0,
            data: Value::Null,
        });
    }

    // Opportunistic migration: now that we have a verified plaintext, replace a
    // legacy reversible credential with an Argon2 hash. Best-effort; failures are
    // logged but never block login.
    if user_found && stored_is_legacy {
        let new_hash = hash_password_async(pass_in.to_string()).await;
        if !new_hash.is_empty() {
            let id_val = if let Ok(n) = id_user_str.parse::<i64>() {
                QV::I64(n)
            } else {
                QV::Str(id_user_str.clone())
            };
            let filter = QF::Eq("id".into(), id_val);
            let fields = [(
                "password".to_string(),
                crate::storage::sql_store::InsertValue::Param(
                    crate::database::state::DbParam::Str(new_hash),
                ),
            )];
            match ds.preview_update_with("flx_users", Some(&filter), &fields) {
                Ok((sql, params)) => {
                    let built = crate::database::state::rehydrate_placeholders(
                        &sql,
                        state.db_type.as_str(),
                    );
                    if let Err(e) = state.db.query_with_params(&built, params).await {
                        log_output(
                            "ERROR",
                            "core.rs/login",
                            "password-rehash",
                            format!(
                                "Failed to migrate password hash for user {}: {}",
                                id_user_str, e
                            ),
                            true,
                        );
                    } else {
                        log_output(
                            "INFO",
                            "core.rs/login",
                            "password-rehash",
                            format!(
                                "Migrated legacy password to Argon2 for user {}",
                                id_user_str
                            ),
                            true,
                        );
                    }
                }
                Err(e) => {
                    log_output(
                        "ERROR",
                        "core.rs/login",
                        "password-rehash",
                        format!(
                            "Failed to build rehash update for user {}: {}",
                            id_user_str, e
                        ),
                        true,
                    );
                }
            }
        }
    }

    let roles_data = roles_for_user(&state, &id_user_str).await;

    let (refresh, _refresh_exp) = crate::auth::create_refresh_token(&id_user_str, &name, None);
    let token = create_token(id_user_str, name, state.clone(), roles_data).await;
    HttpResponse::Ok()
        // Access token stays in `data` (unchanged contract); the refresh token
        // travels in a header so existing clients keep working.
        .insert_header(("X-Refresh-Token", refresh))
        .insert_header(("X-Token-Expires-In", crate::auth::JWT_ACCESS_TTL_SECS.to_string()))
        .json(WebResponse {
            success: true,
            message: "Login Success".to_string(),
            total_data: 1,
            data: json!(token),
        })
}

/// `filter`, without the soft-deleted rows of `table`.
fn not_deleted(table: &str, filter: QF) -> QF {
    let soft = crate::registry::schema_of_table(table).is_some_and(|s| s.columns.iter().any(|c| c.name == "deleted_at"));
    if soft { QF::And(vec![filter, QF::IsNull("deleted_at".into())]) } else { filter }
}

/// The accounts that `filter` selects and that may be used: enabled and not deleted.
pub(crate) fn active_user(filter: QF) -> QF {
    not_deleted("flx_users", QF::And(vec![filter, QF::Eq("enabled".into(), QV::Bool(true))]))
}

/// Comma-separated `<flx_roles.endpoint>/<flx_roles.role>` entries of a user, as
/// embedded in the JWT `rl` claim (e.g. `"plant_qa_manager/1,flx_roles/127"`).
/// Every name-based check (`transitions[].roles`, `{user.roles}`, `{user.has_role:x}`,
/// `$user.role`, `ADMIN_ROLES`, `audit_trail.readers`) reads the part before `/`;
/// bitmask checks read the part after it. Rows without an endpoint keep the bare
/// bitmask (legacy shape).
pub async fn roles_for_user(state: &AppState, id_user_str: &str) -> String {
    let id_roles_filter = if let Ok(n) = id_user_str.parse::<i64>() {
        QV::I64(n)
    } else {
        QV::Str(id_user_str.to_string())
    };
    let q_roles = QQ::from("flx_roles")
        .select(["endpoint", "role"])
        .r#where(not_deleted("flx_roles", QF::Eq("id_users".into(), id_roles_filter)));
    let roles_rows = state.store.query(&q_roles).await.unwrap_or_default();

    let mut result = String::with_capacity(roles_rows.len() * 20);
    let mut first = true;
    for v in roles_rows {
        if let Some(obj) = v.as_object() {
            let piece = match role_entry(obj.get("endpoint"), obj.get("role")) {
                Some(p) => p,
                None => continue,
            };
            if !first {
                result.push(',');
            }
            first = false;
            result.push_str(&piece);
        }
    }
    result
}

/// One `rl` entry from a `flx_roles` row: `name/bitmask`, `name`, or the bare bitmask.
/// Commas and slashes in the name are dropped because they delimit `rl`.
pub(crate) fn role_entry(endpoint: Option<&serde_json::Value>, role: Option<&serde_json::Value>) -> Option<String> {
    let mask = match role {
        Some(serde_json::Value::Number(n)) => Some(n.to_string()),
        Some(serde_json::Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
        _ => None,
    };
    let name = endpoint
        .and_then(|e| e.as_str())
        .map(|s| s.trim().replace([',', '/'], ""))
        .filter(|s| !s.is_empty());
    match (name, mask) {
        (Some(n), Some(m)) => Some(format!("{}/{}", n, m)),
        (Some(n), None) => Some(n),
        (None, Some(m)) => Some(m),
        (None, None) => None,
    }
}

/// `POST /token/refresh` — `Authorization: Bearer <refresh token>`.
/// Issues a new access token (roles re-read from the database, so role changes
/// apply) and rotates the refresh token (the presented one is revoked).
pub async fn refresh_token(state: web::Data<AppState>, req: actix_web::HttpRequest) -> impl Responder {
    let Some(hdr) = req.headers().get("Authorization").and_then(|h| h.to_str().ok()) else {
        return HttpResponse::Unauthorized().json(WebResponse { success: false, message: "Missing Authorization".into(), total_data: 0, data: Value::Null });
    };
    let claims = match crate::auth::verify_refresh_token(hdr) {
        Ok(c) => c,
        Err(msg) => {
            return HttpResponse::Unauthorized().json(WebResponse { success: false, message: msg.into(), total_data: 0, data: Value::Null });
        }
    };
    // The user must still exist and be enabled.
    let q_user = QQ::from("flx_users")
        .select(["id", "name"])
        .r#where(active_user(QF::Eq("id".into(), if let Ok(n) = claims.id.parse::<i64>() { QV::I64(n) } else { QV::Str(claims.id.clone()) })))
        .limit(1);
    let rows = match state.store.query(&q_user).await {
        Ok(r) => r,
        Err(_) => {
            return HttpResponse::ServiceUnavailable().json(WebResponse { success: false, message: "Service temporarily unavailable".into(), total_data: 0, data: Value::Null });
        }
    };
    if rows.is_empty() {
        crate::auth::revoke(&claims);
        return HttpResponse::Unauthorized().json(WebResponse { success: false, message: "User disabled or removed".into(), total_data: 0, data: Value::Null });
    }
    let name = rows[0].get("name").and_then(|v| v.as_str()).unwrap_or(&claims.nm).to_string();
    let roles = roles_for_user(&state, &claims.id).await;
    // Rotate: the old refresh token is dead from now on, on every replica.
    match crate::auth::use_refresh_token(&state, &claims).await {
        Ok(true) => {}
        Ok(false) => {
            return HttpResponse::Unauthorized().json(WebResponse { success: false, message: "Refresh token has already been used or revoked".into(), total_data: 0, data: Value::Null });
        }
        Err(e) => {
            log_output("ERROR", "core.rs/refresh_token", "rotate", e.to_string(), true);
            return HttpResponse::ServiceUnavailable().json(WebResponse { success: false, message: "Service temporarily unavailable".into(), total_data: 0, data: Value::Null });
        }
    }
    let (new_refresh, _) = crate::auth::create_refresh_token(&claims.id, &name, Some(&claims));
    let access = create_token(claims.id.clone(), name, state.clone(), roles).await;
    HttpResponse::Ok()
        .insert_header(("X-Refresh-Token", new_refresh))
        .insert_header(("X-Token-Expires-In", crate::auth::JWT_ACCESS_TTL_SECS.to_string()))
        .json(WebResponse { success: true, message: "Token refreshed".into(), total_data: 1, data: json!(access) })
}

/// `POST /logout` — revokes the presented access token; an optional
/// `X-Refresh-Token` header revokes the matching refresh token too.
pub async fn logout(state: web::Data<AppState>, req: actix_web::HttpRequest) -> impl Responder {
    use actix_web::HttpMessage;
    let mut tokens = Vec::new();
    if let Some(claims) = req.extensions().get::<crate::auth::Claims>().cloned()
        && claims.jti.is_some()
    {
        tokens.push(claims);
    }
    if let Some(rt) = req.headers().get("X-Refresh-Token").and_then(|h| h.to_str().ok())
        && let Ok(rc) = crate::auth::verify_refresh_token(rt)
    {
        tokens.push(rc);
    }
    for claims in &tokens {
        if let Err(e) = crate::auth::log_out(&state, claims).await {
            log_output("ERROR", "core.rs/logout", "revoke", e.to_string(), true);
            return HttpResponse::ServiceUnavailable().json(WebResponse { success: false, message: "Service temporarily unavailable".into(), total_data: 0, data: Value::Null });
        }
    }
    let revoked = tokens.len() as i32;
    HttpResponse::Ok().json(WebResponse { success: true, message: "Logged out".into(), total_data: revoked, data: Value::Null })
}

#[derive(serde::Deserialize)]
struct VerifyPasswordRequest {
    #[serde(default)]
    password: String,
    #[serde(default)]
    meaning: String,
    /// Record and target state the signature is for; all three or none.
    entity: Option<String>,
    record_id: Option<Value>,
    to: Option<String>,
}

/// `POST /auth/verify-password` (Bearer access token required).
///
/// Re-authenticates the currently logged-in user for GxP electronic signatures
/// (CPOB / 21 CFR Part 11) and returns a short-lived `signature_token` JWT
/// (default 2 minutes via `JWT_SIGNATURE_TTL_SECS`) bound to the user and
/// signature meaning. Uses its own per-user rate limiter
/// (`RATE_LIMIT_VERIFY_PASSWORD_PER_MIN`, default 10/min/user) and never
/// increments `RATE_LIMIT_LOGIN_PER_MIN`. Failed verification returns HTTP 401
/// without leaking the failure reason.
pub async fn verify_password(
    state: web::Data<AppState>,
    req: actix_web::HttpRequest,
    body: web::Bytes,
) -> impl Responder {
    let generic_401 = || {
        HttpResponse::Unauthorized().json(WebResponse {
            success: false,
            message: "Password verification failed".into(),
            total_data: 0,
            data: Value::Null,
        })
    };

    // Bearer authentication is mandatory (even if caller IP is whitelisted).
    let has_bearer = req
        .headers()
        .get("Authorization")
        .and_then(|h| h.to_str().ok())
        .map(|s| s.starts_with("Bearer "))
        .unwrap_or(false);
    if !has_bearer {
        return generic_401();
    }

    let claims = {
        use actix_web::HttpMessage;
        match req.extensions().get::<crate::auth::Claims>().cloned() {
            Some(c) if !c.id.trim().is_empty() => c,
            _ => match crate::auth::get_user_info_from_token(&req, state.clone()) {
                Ok(c) if !c.id.trim().is_empty() => c,
                _ => return generic_401(),
            },
        }
    };

    // Dedicated per-user rate limit (isolated from RATE_LIMIT_LOGIN_PER_MIN).
    let limit_i64: i64 = *RATE_LIMIT_VERIFY_PASSWORD_PER_MIN;
    if limit_i64 > 0 {
        let limit = (limit_i64.min(u32::MAX as i64)) as u32;
        if !RL_WINDOW_VERIFY_PASSWORD.allow(&format!("verify_pw:{}", claims.id), limit).await {
            return HttpResponse::TooManyRequests().json(WebResponse {
                success: false,
                message: "Too many password verification attempts".into(),
                total_data: 0,
                data: Value::Null,
            });
        }
    }

    let payload: VerifyPasswordRequest = match serde_json::from_slice(&body) {
        Ok(p) => p,
        Err(_) => {
            return HttpResponse::BadRequest().json(WebResponse {
                success: false,
                message: "Invalid JSON body".into(),
                total_data: 0,
                data: Value::Null,
            });
        }
    };

    let meaning = payload.meaning.trim();
    if meaning.is_empty() {
        return HttpResponse::BadRequest().json(WebResponse {
            success: false,
            message: "Missing required field: meaning".into(),
            total_data: 0,
            data: Value::Null,
        });
    }
    if meaning.chars().count() > 128 {
        return HttpResponse::BadRequest().json(WebResponse {
            success: false,
            message: "Invalid field 'meaning': must be at most 128 characters".into(),
            total_data: 0,
            data: Value::Null,
        });
    }

    let scope = match (payload.entity, payload.record_id, payload.to) {
        (None, None, None) => None,
        (Some(entity), Some(id @ (Value::String(_) | Value::Number(_))), Some(to)) => Some(crate::auth::SignatureScope {
            entity,
            record_id: id.as_str().map_or_else(|| id.to_string(), str::to_string),
            to,
        }),
        _ => {
            return HttpResponse::BadRequest().json(WebResponse {
                success: false,
                message: "Fields 'entity', 'record_id' and 'to' go together".into(),
                total_data: 0,
                data: Value::Null,
            });
        }
    };

    let pass_in = payload.password;
    if pass_in.is_empty() {
        let _ = verify_password_async(String::new(), DUMMY_PASSWORD_HASH.clone()).await;
        return generic_401();
    }

    let pass_expr: &str = match state.db_type.as_str() {
        "mysql" | "postgres" => "CAST(password as CHAR(255)) as password",
        "sqlite" => "CAST(password as TEXT) as password",
        "mssql" => "CAST(password as NVARCHAR(255)) as password",
        _ => "password",
    };
    let id_val = if let Ok(n) = claims.id.parse::<i64>() {
        QV::I64(n)
    } else {
        QV::Str(claims.id.clone())
    };
    let q_user = QQ::from("flx_users")
        .select(["id", pass_expr])
        .r#where(active_user(QF::Eq("id".into(), id_val)))
        .limit(1);

    let rows = match state.store.query(&q_user).await {
        Ok(rows) => rows,
        Err(e) => {
            log_output(
                "ERROR",
                "core.rs/verify_password",
                "flx_users-query",
                format!("Verify-password query failed: {}", e),
                true,
            );
            return HttpResponse::ServiceUnavailable().json(WebResponse {
                success: false,
                message: "Service temporarily unavailable".into(),
                total_data: 0,
                data: Value::Null,
            });
        }
    };

    let password_db = rows
        .first()
        .and_then(|row0| row0.get("password"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .replace(' ', "");

    let stored_is_legacy = !password_db.is_empty() && !is_argon2_hash(&password_db);
    let password_ok = if is_argon2_hash(&password_db) {
        verify_password_async(pass_in, password_db).await
    } else if stored_is_legacy {
        decrypt_any(&state.encrypt_key, &password_db).is_ok_and(|p| p == pass_in)
    } else {
        let _ = verify_password_async(pass_in, DUMMY_PASSWORD_HASH.clone()).await;
        false
    };

    if !password_ok {
        return generic_401();
    }

    match crate::auth::create_signature_token(&claims, meaning, scope) {
        Ok((signature_token, _exp, ttl)) => HttpResponse::Ok().json(WebResponse {
            success: true,
            message: "Password verified".into(),
            total_data: 1,
            data: json!({
                "signature_token": signature_token,
                "expires_in": ttl,
            }),
        }),
        Err(e) => {
            log_output("ERROR", "core.rs/verify_password", "jwt-encode", e, true);
            HttpResponse::InternalServerError().json(WebResponse {
                success: false,
                message: "Failed to issue signature token".into(),
                total_data: 0,
                data: Value::Null,
            })
        }
    }
}

// NCO-POST
pub async fn register(state: Data<AppState>, multipart: Multipart) -> impl Responder {
    let refuse = |status: actix_web::http::StatusCode, message: &str| {
        HttpResponse::build(status).json(WebResponse {
            success: false,
            message: message.to_string(),
            total_data: 0,
            data: Value::Null,
        })
    };
    let enabled = std::env::var("ALLOW_REGISTER")
        .is_ok_and(|v| matches!(v.trim().to_lowercase().as_str(), "1" | "true" | "yes"));
    if !enabled {
        return refuse(actix_web::http::StatusCode::FORBIDDEN, "Registration is disabled");
    }
    let body = match multipart_to_json(multipart, None).await {
        Ok(v) => v,
        Err(e) => return refuse(actix_web::http::StatusCode::BAD_REQUEST, &format!("Invalid multipart: {}", e)),
    };

    // Numeric-looking form fields arrive as JSON numbers.
    let text = |key: &str| match &body[key] {
        Value::String(s) => s.trim().to_string(),
        Value::Null => String::new(),
        v => v.to_string(),
    };
    let (email, phone, name, password) = (text("email"), text("phone"), text("name"), text("password"));
    if [&email, &phone, &name, &password].iter().any(|v| v.is_empty()) {
        return refuse(actix_web::http::StatusCode::BAD_REQUEST, "email, password, name and phone are required");
    }

    let encrypt_password = hash_password_async(password).await;

    // Use DataStore insert with app-side timestamps for cross-DB compatibility
    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
    let now = chrono::Local::now()
        .naive_local()
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    // enabled type depends on DB: Postgres expects boolean, others accept 1/0
    let enabled_val = match state.db_type.as_str() {
        "postgres" => Value::Bool(true),
        _ => Value::Number(1.into()),
    };

    let doc = json!({
        "email": email,
        "phone": phone,
        "password": encrypt_password,
        "name": name,
        "created_at": now,
        "updated_at": now,
        "enabled": enabled_val
    });

    if *crate::ISDEBUG {
        if let Ok((sql_dbg, params_dbg)) = ds.preview_insert("flx_users", &doc) {
            log_output("QUERY", "POST", "register", sql_dbg, true);
            log_output(
                "PARAM",
                "POST",
                "register",
                format!("{:?}", params_dbg),
                true,
            );
        }
    } else {
        log_output(
            "QUERY",
            "POST",
            "register",
            "AST insert flx_users".to_string(),
            true,
        );
    }

    match state.store.insert("flx_users", doc).await {
        Ok(_) => HttpResponse::Ok().json(WebResponse {
            success: true,
            message: "Register Success".to_string(),
            total_data: 1,
            data: Value::Null,
        }),
        Err(err) => crate::error::ApiError::respond_message(&format!("Error NCO-POST: {}", err)),
    }
}

// Handler to get all roles from state.rules
pub async fn get_roles(state: Data<AppState>) -> impl Responder {
    let rules = state.rules();
    let roles = rules["role"].as_array().cloned().unwrap_or_default();

    HttpResponse::Ok().json(WebResponse {
        success: true,
        message: "Roles retrieved successfully".to_string(),
        total_data: roles.len() as i32,
        data: json!(roles),
    })
}

// NCO-POST
pub async fn generate_users(
    state: Data<AppState>,
    schemas: &std::collections::HashMap<String, std::sync::Arc<crate::model::TableSchema>>,
) -> String {
    // Create tables via DDL AST from Schema (Single Source of Truth)
    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());

    // Ensure flx_users exists
    if let Some(schema) = schemas.get("flx_users") {
        // Apply default collate if needed (consistent with main.rs logic)
        let mut schema_with_collate = schema.as_ref().clone();
        if schema_with_collate.collate.trim().is_empty()
            && state.db_type == crate::model::DbType::Mysql
        {
            schema_with_collate.collate = state.default_collate.clone();
        }

        let (sql_create_table, sql_create_index) =
            crate::nocode::generate::generate_table(&ds, &schema_with_collate);

        // Log the Create Table query
        log_output(
            "QUERY",
            "BOOT",
            "generate/table/flx_users",
            format!("Executing SQL: {}", sql_create_table),
            true,
        );

        // Execute Create Table
        if let Err(e) = state.db.query(&sql_create_table).await {
            log_output(
                "ERROR QUERY",
                "POST",
                "generate/table/flx_users",
                format!("{} ~ ERROR : {}", sql_create_table, e),
                true,
            );
        }

        // Execute Create Index
        for sql_idx in sql_create_index {
            if let Err(e) = state.db.query(&sql_idx).await {
                // Start ignoring duplicate index errors similar to generate.rs if needed, or just log
                log_output(
                    "ERROR QUERY",
                    "POST",
                    "generate/index/flx_users",
                    format!("{} ~ ERROR : {}", sql_idx, e),
                    true,
                );
            }
        }
    } else {
        log_output(
            "ERROR",
            "BOOT",
            "generate_users",
            "Schema for flx_users not found!".to_string(),
            true,
        );
    }

    // Ensure flx_roles exists
    if let Some(schema) = schemas.get("flx_roles") {
        // Apply default collate if needed
        let mut schema_with_collate = schema.as_ref().clone();
        if schema_with_collate.collate.trim().is_empty()
            && state.db_type == crate::model::DbType::Mysql
        {
            schema_with_collate.collate = state.default_collate.clone();
        }

        let (sql_create_table, sql_create_index) =
            crate::nocode::generate::generate_table(&ds, &schema_with_collate);

        // Log the Create Table query
        log_output(
            "QUERY",
            "BOOT",
            "generate/table/flx_roles",
            format!("Executing SQL: {}", sql_create_table),
            true,
        );

        // Execute Create Table
        if let Err(e) = state.db.query(&sql_create_table).await {
            log_output(
                "ERROR QUERY",
                "POST",
                "generate/table/flx_roles",
                format!("{} ~ ERROR : {}", sql_create_table, e),
                true,
            );
        }

        // Execute Create Index
        for sql_idx in sql_create_index {
            if let Err(e) = state.db.query(&sql_idx).await {
                log_output(
                    "ERROR QUERY",
                    "POST",
                    "generate/index/flx_roles",
                    format!("{} ~ ERROR : {}", sql_idx, e),
                    true,
                );
            }
        }
    } else {
        log_output(
            "ERROR",
            "BOOT",
            "generate_users",
            "Schema for flx_roles not found!".to_string(),
            true,
        );
    }

    // AST query to check if admin user exists: SELECT id FROM flx_users WHERE email='admin' LIMIT 1
    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
    use crate::storage::ast::{Filter as QF, Query as QQ, Val as QV};
    let q_admin = QQ::from("flx_users")
        .select(["id"])
        .r#where(QF::Eq("email".into(), QV::Str("admin".into())))
        .limit(1);
    let (sql_admin, params_admin) = ds.preview_sql(&q_admin);
    let built_admin =
        crate::database::state::rehydrate_placeholders(&sql_admin, state.db_type.as_str());
    println!("=========================================================");
    println!("ADMIN ID QUERY : {}", built_admin);
    println!("=========================================================");
    let mut id_user: i64 = match &state.db.query_with_params(&built_admin, params_admin).await {
        Ok(rows) => {
            if rows.is_empty() {
                0
            } else {
                rows[0].get("id").and_then(|v| v.as_i64()).unwrap_or(0)
            }
        }
        Err(err) => {
            log_output(
                "ERROR QUERY",
                "POST",
                "generate/table/select-flx_users-admin",
                format!(" ~ ERROR : {}", err),
                true,
            );
            0
        }
    };
    log_output(
        "QUERY",
        "POST",
        "generate/table/users",
        sql_admin.to_string(),
        true,
    );

    if id_user == 0 {
        id_user = 1;
        // A password from the environment never appears in the log.
        let given = std::env::var("ADMIN_PASSWORD").ok().filter(|p| !p.trim().is_empty());
        let random_pass = given.clone().unwrap_or_else(crate::cli::generate_random_password);
        let encrypt_password = hash_password(&random_pass);

        println!("==========================================");
        match given {
            Some(_) => println!("The admin password is the one in ADMIN_PASSWORD"),
            None => println!("Your admin Password: {:?} (change it after the first login)", random_pass),
        }
        println!("==========================================");

        // Insert admin using AST insert_with for cross-db NOW()
        let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
        let now_fn = state.query_converter.datetime_now.clone();
        let insert_fields = [
            (
                "id".into(),
                crate::storage::sql_store::InsertValue::Param(
                    crate::database::state::DbParam::I64(1),
                ),
            ),
            (
                "email".into(),
                crate::storage::sql_store::InsertValue::Param(
                    crate::database::state::DbParam::Str("admin".into()),
                ),
            ),
            (
                "phone".into(),
                crate::storage::sql_store::InsertValue::Param(
                    crate::database::state::DbParam::Str("5758".into()),
                ),
            ),
            (
                "password".into(),
                crate::storage::sql_store::InsertValue::Param(
                    crate::database::state::DbParam::Str(encrypt_password),
                ),
            ),
            (
                "name".into(),
                crate::storage::sql_store::InsertValue::Param(
                    crate::database::state::DbParam::Str("Admin Flexurio".into()),
                ),
            ),
            (
                "created_at".into(),
                crate::storage::sql_store::InsertValue::Raw(now_fn.clone()),
            ),
            (
                "updated_at".into(),
                crate::storage::sql_store::InsertValue::Raw(now_fn.clone()),
            ),
            (
                "enabled".into(),
                crate::storage::sql_store::InsertValue::Param(
                    crate::database::state::DbParam::Bool(true),
                ),
            ),
            (
                "email_verified".into(),
                crate::storage::sql_store::InsertValue::Param(
                    crate::database::state::DbParam::I64(1),
                ),
            ),
        ];
        let (sql_insert_admin, params_insert_admin) =
            match ds.preview_insert_with("flx_users", &insert_fields) {
                Ok(v) => v,
                Err(err) => {
                    log_output(
                        "ERROR",
                        "QUERY",
                        "generate/table/insert-flx_users-admin",
                        format!("Failed to build insert for admin user: {}", err),
                        true,
                    );
                    return id_user.to_string();
                }
            };
        let built = crate::database::state::rehydrate_placeholders(
            &sql_insert_admin,
            state.db_type.as_str(),
        );
        // For MSSQL identity column, allow explicit ID insertion by toggling IDENTITY_INSERT
        let result = if state.db_type == crate::model::DbType::Mssql {
            let _ = state.db.query("SET IDENTITY_INSERT flx_users ON").await;
            let r = state
                .db
                .query_with_params(&built, params_insert_admin.clone())
                .await;
            let _ = state.db.query("SET IDENTITY_INSERT flx_users OFF").await;
            r
        } else {
            state
                .db
                .query_with_params(&built, params_insert_admin.clone())
                .await
        };
        if let Err(err) = &result {
            log_output(
                "ERROR",
                "QUERY",
                "generate/table/insert-flx_users-admin",
                format!(" ~ ERROR : {}, QUERY : {}", err, built),
                true,
            );
            log_output(
                "PARAM",
                "QUERY",
                "generate/table/insert-flx_users-admin",
                format!(" ~ PARAM INSERT : {:?}", params_insert_admin),
                true,
            );
        }

        // The explicit id does not advance the PostgreSQL sequence: the first user created
        // afterwards would collide with the admin.
        if state.db_type == crate::model::DbType::Postgres
            && let Err(err) = state
                .db
                .query("SELECT setval(pg_get_serial_sequence('flx_users', 'id'), (SELECT MAX(id) FROM flx_users))")
                .await
        {
            log_output("ERROR", "QUERY", "generate/table/flx_users-sequence", err.to_string(), true);
        }

        let endpoints = vec!["flx_users".into(), "flx_roles".into()];
        if let Err(err) = generate_role_admin(&state, ds, id_user, endpoints).await {
            log_output(
                "ERROR",
                "generate_users",
                "generate_role_admin",
                format!("Failed to generate roles: {}", err),
                true,
            );
        }
    }

    // The bootstrap account administers by role, not by its id. Accounts created before
    // 0.7 do not have that role yet.
    let admin = crate::auth::Claims {
        rl: roles_for_user(&state, &id_user.to_string()).await,
        ..Default::default()
    };
    if !admin.has_role("admin") {
        let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
        if let Err(err) = generate_role_admin(&state, ds, id_user, vec!["admin".into()]).await {
            log_output("ERROR", "generate_users", "generate_role_admin", format!("Failed to grant the admin role: {}", err), true);
        }
    }

    "1".into()
}

// create function generate flx_roles
pub async fn generate_role_admin(
    state: &AppState,
    ds: SqlStore,
    id_user: i64,
    _routes: Vec<String>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let now_fn = state.query_converter.datetime_now.clone();
    // Insert default roles (two rows) with AST bulk insert
    use crate::storage::sql_store::InsertValue as IV;
    let cols = vec![
        "id_users".into(),
        "endpoint".into(),
        "role".into(),
        "created_at".into(),
    ];

    let mut rows = Vec::new();
    // Just insert for every route provided in '_routes'
    if _routes.is_empty() {
        // Fallback if empty? Or just do nothing?
        // But usually it's flx_users and flx_roles at least.
    }
    for r in _routes {
        rows.push(vec![
            IV::Param(crate::database::state::DbParam::I64(id_user)),
            IV::Param(crate::database::state::DbParam::Str(r)),
            IV::Param(crate::database::state::DbParam::I64(127)),
            IV::Raw(now_fn.clone()),
        ]);
    }
    if let Ok((sql_roles_ins, params_roles_ins)) =
        ds.preview_insert_bulk("flx_roles", &cols, &rows)
    {
        let built_roles = crate::database::state::rehydrate_placeholders(
            &sql_roles_ins,
            state.db_type.as_str(),
        );
        // Properly await the async query and handle errors
        match state
            .db
            .query_with_params(&built_roles, params_roles_ins)
            .await
        {
            Ok(_) => {
                log_output(
                    "INSERT",
                    "generate_role_admin",
                    "flx_roles",
                    format!("Role inserted for user {}", id_user),
                    true,
                );
            }
            Err(err) => {
                log_output(
                    "ERROR",
                    "generate_role_admin",
                    "flx_roles",
                    format!("Failed to insert role for user {}: {}", id_user, err),
                    true,
                );
                return Err(err.into());
            }
        }
    } else {
        log_output(
            "ERROR",
            "generate_role_admin",
            "flx_roles",
            format!("Failed to generate SQL for user {}", id_user),
            true,
        );
    }
    Ok(())
}

#[cfg(test)]
mod role_entry_tests {
    use super::role_entry;
    use serde_json::json;

    #[test]
    fn name_and_bitmask() {
        assert_eq!(role_entry(Some(&json!("plant_qa_manager")), Some(&json!(1))).as_deref(), Some("plant_qa_manager/1"));
        assert_eq!(role_entry(Some(&json!("flx_roles")), Some(&json!("127"))).as_deref(), Some("flx_roles/127"));
    }

    #[test]
    fn legacy_and_sanitised() {
        assert_eq!(role_entry(None, Some(&json!(127))).as_deref(), Some("127"));
        assert_eq!(role_entry(Some(&json!("")), Some(&json!(1))).as_deref(), Some("1"));
        assert_eq!(role_entry(Some(&json!("a,b/c")), Some(&json!(1))).as_deref(), Some("abc/1"));
        assert_eq!(role_entry(Some(&json!("qa")), None).as_deref(), Some("qa"));
        assert_eq!(role_entry(None, None), None);
    }
}

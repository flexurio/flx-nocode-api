//! Who is calling: API keys and tokens of OpenID Connect providers.

mod common;

use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use common::{Spec, TestServer, admin_rules, entity, exec_sql, token};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

fn admin() -> String {
    token("1", "admin/127", "")
}

/// `caller_doc`: administrators everything; `sales` reads and writes the rows of its branch.
fn spec() -> Spec {
    let doc = entity("caller_doc", &[("code", "varchar(20)"), ("branch_id", "bigint")], json!({ "get": { "columns": ["id", "code", "branch_id", "created_by_id", "created_at"] } }));
    let mut rules = admin_rules(&["caller_doc"]);
    for allow in rules["rule"].as_array_mut().unwrap().iter_mut().map(|r| r["allows"].as_array_mut().unwrap()) {
        for method in ["GET", "POST"] {
            allow.push(json!({ "method": method, "permission_id": method, "allowed_fields": [], "if": { "eq": ["$user.role", "sales"] },
                "row_scope": { "branch_id": "{user.branch_id}" } }));
        }
    }
    Spec { entities: vec![("caller_doc", doc)], rules, env: vec![("CONFIG_LINT", "strict".into())], ..Default::default() }
}

async fn with_key(srv: &TestServer, method: &str, path: &str, key: &str, body: Option<Value>) -> (u16, Value) {
    let mut rb = srv.http.request(method.parse().unwrap(), srv.url(path)).header("X-API-Key", key);
    if let Some(body) = body {
        rb = rb.json(&body);
    }
    srv.send(rb).await
}

#[tokio::test]
async fn api_keys() {
    let srv = TestServer::start(spec()).await;
    srv.ok("POST", "/caller_doc", &admin(), Some(json!({ "code": "far", "branch_id": 9 }))).await;

    let new = json!({ "name": "Shop", "roles": ["sales"], "user_id": 77, "claims": { "branch_id": 3 }, "expires": 30 });
    assert_eq!(srv.call("POST", "/admin/api-keys", &token("5", "sales", ""), Some(new.clone())).await.0, 403);
    let made = srv.ok("POST", "/admin/api-keys", &admin(), Some(new)).await;
    let key = made["key"].as_str().unwrap().to_string();
    assert!(key.starts_with(made["prefix"].as_str().unwrap()) && made["expires_at"].is_string(), "{made}");

    // As a header of its own or as a bearer token, with the rights and rows of its roles.
    assert_eq!(with_key(&srv, "POST", "/caller_doc", &key, Some(json!({ "code": "near", "branch_id": 3 }))).await.0, 200);
    let rows = srv.ok("GET", "/caller_doc", &key, None).await;
    assert_eq!(rows.as_array().unwrap().len(), 1, "{rows}");
    assert!(rows[0]["code"] == "near" && rows[0]["created_by_id"].to_string().trim_matches('"') == "77", "{rows}");
    let id = rows[0]["id"].to_string();
    assert!(matches!(with_key(&srv, "DELETE", &format!("/caller_doc/{id}"), &key, None).await.0, 401 | 403));
    assert_eq!(with_key(&srv, "GET", "/admin/api-keys", &key, None).await.0, 403);

    // The list never shows the key or its hash.
    let list = srv.ok("GET", "/admin/api-keys", &admin(), None).await;
    assert!(list[0]["name"] == "Shop" && list[0].get("key").is_none() && list[0].get("hash").is_none(), "{list}");

    // Wrong ones, and one for another address.
    let broken = format!("{}x", &key[..key.len() - 1]);
    assert_eq!(with_key(&srv, "GET", "/caller_doc", &broken, None).await.0, 401);
    let elsewhere = srv.ok("POST", "/admin/api-keys", &admin(), Some(json!({ "name": "E", "roles": ["sales"], "allowed_ips": ["10.0.0.0/8"] }))).await;
    assert_eq!(with_key(&srv, "GET", "/caller_doc", elsewhere["key"].as_str().unwrap(), None).await.0, 401);
    for bad in [json!({ "name": "", "roles": ["a"] }), json!({ "name": "a", "roles": [] }), json!({ "name": "a", "roles": ["a"], "expires": "2020-01-01T00:00:00Z" }), json!({ "name": "a", "roles": ["a"], "allowed_ips": ["home"] })] {
        let (code, e) = srv.call("POST", "/admin/api-keys", &admin(), Some(bad.clone())).await;
        assert_eq!(code, 400, "{bad} {e}");
    }

    let path = format!("/admin/api-keys/{}", made["id"]);
    srv.ok("DELETE", &path, &admin(), None).await;
    assert_eq!(with_key(&srv, "GET", "/caller_doc", &key, None).await.0, 401);
    assert_eq!(srv.call("DELETE", &path, &admin(), None).await.0, 404);
}

// ── OpenID Connect ────────────────────────────────────────────────────────────

/// Ed25519 keys of RFC 8032 (test vectors 1 and 2): secret and public half.
const KEYS: [(&str, &str); 2] = [
    ("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60", "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"),
    ("4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb", "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c"),
];

fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect()
}

fn jwk(n: usize) -> Value {
    json!({ "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": format!("k{n}"), "x": URL_SAFE_NO_PAD.encode(bytes(KEYS[n].1)) })
}

fn signed(n: usize, claims: &Value) -> String {
    let der = [bytes("302e020100300506032b657004220420"), bytes(KEYS[n].0)].concat();
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
    header.kid = Some(format!("k{n}"));
    jsonwebtoken::encode(&header, claims, &jsonwebtoken::EncodingKey::from_ed_der(&der)).unwrap()
}

/// A provider that publishes the keys in the list; returns its issuer.
async fn provider(keys: Arc<Mutex<Vec<Value>>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let me = issuer.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let (read, mut write) = socket.split();
            let mut lines = BufReader::new(read).lines();
            let first = lines.next_line().await.ok().flatten().unwrap_or_default();
            while lines.next_line().await.ok().flatten().is_some_and(|l| !l.is_empty()) {}
            let body = match first.split(' ').nth(1).unwrap_or("") {
                "/.well-known/openid-configuration" => json!({ "issuer": me, "jwks_uri": format!("{me}/keys") }),
                _ => json!({ "keys": *keys.lock().unwrap() }),
            }
            .to_string();
            let answer = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            let _ = write.write_all(answer.as_bytes()).await;
        }
    });
    issuer
}

#[tokio::test]
async fn tokens_of_a_provider() {
    let keys = Arc::new(Mutex::new(vec![jwk(0)]));
    let (people, robots) = (provider(keys.clone()).await, provider(Arc::new(Mutex::new(vec![jwk(1)]))).await);
    let mut spec = spec();
    spec.routes_extra = json!({ "routes": ["caller_doc", "flx_users", "flx_roles"], "oidc": [
        { "issuer": people, "audience": ["erp"], "roles": { "erp-admins": "admin" }, "claims": { "roles": "realm_access.roles" } },
        { "issuer": robots, "audience": "erp", "link": "none", "default_roles": ["sales"] }
    ] });
    let srv = TestServer::start(spec).await;
    let yes = if common::db_type() == "postgres" { "true" } else { "1" };
    exec_sql(&srv.db, &format!("INSERT INTO flx_users (id, name, email, phone, password, enabled) VALUES (501, 'Ani', 'ani@example.com', '08', '-', {yes})")).await;

    let now = chrono::Utc::now().timestamp();
    let with = |extra: Value| {
        let mut claims = json!({ "iss": people, "aud": "erp", "sub": "u-1", "exp": now + 600, "iat": now, "email": "ani@example.com", "email_verified": true, "realm_access": { "roles": ["erp-admins", "admin"] } });
        common::merge(&mut claims, extra);
        claims
    };
    let good = signed(0, &with(json!({})));
    let made = srv.ok("POST", "/caller_doc", &good, Some(json!({ "code": "a", "branch_id": 3 }))).await;
    let row = srv.ok("GET", &format!("/caller_doc/{}", made["id"]), &good, None).await[0].clone();
    assert!(row["created_at"].is_string(), "{row}");
    assert_eq!(row["created_by_id"].to_string().trim_matches('"'), "501", "the account behind the e-mail address: {row}");

    let refused = |token: String| {
        let srv = &srv;
        async move { srv.call("GET", "/caller_doc", &token, None).await }
    };
    // Nobody here, not verified, for another application, expired, another key.
    for (why, token) in [
        ("account", signed(0, &with(json!({ "email": "eve@example.com" })))),
        ("verified", signed(0, &with(json!({ "email_verified": false })))),
        ("not said to be verified", signed(0, &with(json!({ "email_verified": null })))),
        ("audience", signed(0, &with(json!({ "aud": "shop" })))),
        ("expired", signed(0, &with(json!({ "exp": now - 600 })))),
        ("unknown key", signed(1, &with(json!({})))),
    ] {
        let (code, e) = refused(token).await;
        assert_eq!(code, 401, "{why}: {e}");
    }
    // Claims changed after signing; no signature; the public key used as a shared secret.
    let part = |v: Value| URL_SAFE_NO_PAD.encode(v.to_string());
    let parts: Vec<&str> = good.split('.').collect();
    let forged = format!("{}.{}.{}", parts[0], part(with(json!({ "sub": "u-2" }))), parts[2]);
    let unsigned = format!("{}.{}.", part(json!({ "alg": "none", "kid": "k0" })), parts[1]);
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256);
    header.kid = Some("k0".into());
    let shared = jsonwebtoken::encode(&header, &with(json!({})), &jsonwebtoken::EncodingKey::from_secret(&bytes(KEYS[0].1))).unwrap();
    for token in [forged, unsigned, shared] {
        assert_eq!(refused(token).await.0, 401);
    }

    // Without a link the token alone says who it is, and its claims reach `row_scope`.
    let robot = signed(1, &json!({ "iss": robots, "aud": ["erp", "x"], "sub": "88", "exp": now + 600, "branch_id": 4 }));
    assert_eq!(srv.ok("GET", "/caller_doc", &robot, None).await, json!([]));
    srv.ok("POST", "/caller_doc", &robot, Some(json!({ "code": "r", "branch_id": 4 }))).await;
    assert_eq!(srv.ok("GET", "/caller_doc", &robot, None).await.as_array().unwrap().len(), 1);

    // Tokens issued here still work, and the provider may change its keys. The unknown key above
    // was looked for a moment ago, so the next look has to wait.
    srv.ok("GET", "/caller_doc", &admin(), None).await;
    *keys.lock().unwrap() = vec![jwk(1)];
    let rotated = signed(1, &with(json!({})));
    let mut code = 0;
    for _ in 0..30 {
        code = refused(rotated.clone()).await.0;
        if code == 200 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    assert_eq!(code, 200, "{}", srv.log());
    assert_eq!(refused(good).await.0, 401, "the old key is gone");
}

#[tokio::test]
async fn careless_providers_are_reported() {
    let mut spec = spec();
    spec.routes_extra = json!({ "oidc": [{ "issuer": "http://id.example.com" }] });
    let log = TestServer::try_start(spec).await.err().expect("must not start");
    assert!(log.contains("https://") && log.contains("audience"), "{log}");
}

#[tokio::test]
async fn deleted_accounts_cannot_log_in() {
    let mut spec = spec();
    spec.routes_extra = json!({ "routes": ["caller_doc", "flx_users", "flx_roles"] });
    spec.env.push(("RATE_LIMIT_LOGIN_PER_MIN", "0".into()));
    let srv = TestServer::start(spec).await;
    // The seeded administrator, whose password this gives a second account.
    let yes = if common::db_type() == "postgres" { "true" } else { "1" };
    exec_sql(&srv.db, &format!("INSERT INTO flx_users (id, name, email, phone, password, enabled) SELECT 601, 'Budi', 'budi@example.com', '09', password, {yes} FROM flx_users WHERE email = 'admin'")).await;
    let log = srv.log();
    let password = log.split("Your admin Password: \"").nth(1).and_then(|rest| rest.split('"').next()).unwrap_or_else(|| panic!("{log}")).to_string();
    let login = || async {
        let r = srv.send(srv.http.post(srv.url("/login")).basic_auth("budi@example.com", Some(&password))).await;
        r.0
    };
    assert_eq!(login().await, 200);
    exec_sql(&srv.db, "UPDATE flx_users SET deleted_at = '2026-01-01 00:00:00' WHERE id = 601").await;
    assert_eq!(login().await, 401);
}

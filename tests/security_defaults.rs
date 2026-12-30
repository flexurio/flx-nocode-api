//! Secure-by-default behaviour: what an unauthenticated or spoofing client cannot do
//! unless the deployment opts in.

mod common;

use common::{Spec, TestServer, admin_rules, entity, token};
use serde_json::{Value, json};

fn notes() -> (&'static str, Value) {
    ("sd_notes", entity("sd_notes", &[("title", "varchar(60)"), ("secret", "varchar(255)")], json!({})))
}

#[tokio::test]
async fn public_routes_are_read_only_unless_methods_are_listed() {
    let srv = TestServer::start(Spec {
        entities: vec![notes(), ("sd_leads", entity("sd_leads", &[("email", "varchar(60)")], json!({})))],
        publics: json!(["sd_notes", { "route": "sd_leads", "methods": ["POST"] }]),
        ..Default::default()
    })
    .await;
    let admin = token("1", "admin/127", "");

    assert_eq!(srv.call("GET", "/sd_notes", "", None).await.0, 200);
    let body = json!({ "title": "x" });
    assert_eq!(srv.call("POST", "/sd_notes", "", Some(body.clone())).await.0, 401);
    srv.ok("POST", "/sd_notes", &admin, Some(body.clone())).await;
    assert_eq!(srv.call("PUT", "/sd_notes/1", "", Some(body)).await.0, 401);
    assert_eq!(srv.call("DELETE", "/sd_notes/1", "", None).await.0, 401);

    srv.ok("POST", "/sd_leads", "", Some(json!({ "email": "a@example.test" }))).await;
    assert_eq!(srv.call("GET", "/sd_leads", "", None).await.0, 401);
}

#[tokio::test]
async fn forwarded_header_does_not_reach_the_ip_whitelist() {
    let env = |extra: Vec<(&'static str, String)>| {
        let mut v = vec![("WHITE_LIST_IP", "10.1.0.0/16".to_string())];
        v.extend(extra);
        v
    };
    // A whitelisted address needs no token, but rules.json still decides what it may do.
    let rules = || json!({ "role": [], "rule": [{ "match": "/sd_notes", "allows": [{ "method": "GET", "permission_id": "GET", "allowed_fields": [] }] }] });
    let get = |srv: &TestServer, xff: &str| srv.http.get(srv.url("/sd_notes")).header("X-Forwarded-For", xff);

    let srv = TestServer::start(Spec { entities: vec![notes()], rules: rules(), env: env(vec![]), ..Default::default() }).await;
    assert_eq!(srv.send(get(&srv, "10.1.2.3")).await.0, 401);
    drop(srv);

    // Behind a declared proxy only the hop that proxy saw counts, not what the client prepended.
    let proxied = env(vec![("TRUST_PROXY_HEADERS", "true".into()), ("TRUSTED_PROXIES", "127.0.0.1".into())]);
    let srv = TestServer::start(Spec { entities: vec![notes()], rules: rules(), env: proxied, ..Default::default() }).await;
    assert_eq!(srv.send(get(&srv, "10.1.2.3")).await.0, 200);
    assert_eq!(srv.send(get(&srv, "10.1.2.3, 203.0.113.9")).await.0, 401);
}

#[tokio::test]
async fn registration_is_off_by_default() {
    let srv = TestServer::start(Spec { entities: vec![notes()], ..Default::default() }).await;
    let rb = srv
        .http
        .post(srv.url("/register"))
        .header("content-type", "multipart/form-data; boundary=b")
        .body("--b\r\nContent-Disposition: form-data; name=\"email\"\r\n\r\na@example.test\r\n--b--\r\n");
    assert_eq!(srv.send(rb).await.0, 403);
}

#[tokio::test]
async fn undecryptable_password_never_logs_in_and_failures_lock_the_account() {
    let srv = TestServer::start(Spec {
        entities: vec![notes()],
        routes_extra: json!({ "routes": ["sd_notes", "flx_users", "flx_roles"] }),
        env: vec![("RATE_LIMIT_LOGIN_FAIL_USER", "3".into()), ("RATE_LIMIT_LOGIN_PER_MIN", "0".into())],
        ..Default::default()
    })
    .await;
    let enabled = if common::db_type() == "postgres" { "true" } else { "1" };
    common::exec_sql(
        &srv.db,
        &format!("INSERT INTO flx_users (email, name, phone, password, enabled) VALUES ('broken@example.test', 'B', '0', 'not-a-hash', {enabled})"),
    )
    .await;
    let login = |pw: &str| srv.http.post(srv.url("/login")).basic_auth("broken@example.test", Some(pw.to_string()));
    for pw in ["Gagal dekripsi", "not-a-hash", ""] {
        assert_eq!(srv.send(login(pw)).await.0, 401, "password {pw:?}");
    }
    assert_eq!(srv.send(login("whatever")).await.0, 429);
}

#[tokio::test]
async fn weak_secret_key_stops_the_boot() {
    let spec = Spec { entities: vec![notes()], env: vec![("SECRET_KEY", "short".into())], ..Default::default() };
    let log = TestServer::try_start(spec).await.err().expect("boot must fail");
    assert!(log.contains("SECRET_KEY"), "{log}");
}

#[tokio::test]
async fn encrypted_column_is_masked_from_unlisted_roles_and_from_the_audit_trail() {
    let mut e = notes().1;
    for c in e["columns"].as_array_mut().unwrap() {
        if c["name"] == "secret" {
            c["encrypt"] = json!(true);
            c["decrypt_roles"] = json!(["hr"]);
        }
    }
    e["audit_trail"] = json!({ "enabled": true });
    let mut rules = admin_rules(&["sd_notes"]);
    rules["role"] = json!(["admin", "hr"]);
    for r in rules["rule"].as_array_mut().unwrap() {
        for a in r["allows"].as_array_mut().unwrap().iter_mut().filter(|a| a["method"] == "GET") {
            a["if"] = json!({ "or": [{ "eq": ["$user.role", "admin"] }, { "eq": ["$user.role", "hr"] }] });
        }
    }
    let srv = TestServer::start(Spec { entities: vec![("sd_notes", e)], rules, ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    // A 44-character value that happens to look like base64 must still be encrypted.
    let nik = "MzE3NDA5MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3";
    srv.ok("POST", "/sd_notes", &admin, Some(json!({ "title": "x", "secret": nik }))).await;

    let as_admin = srv.ok("GET", "/sd_notes", &admin, None).await;
    assert_ne!(as_admin[0]["secret"], nik);
    let as_hr = srv.ok("GET", "/sd_notes", &token("2", "hr/127", ""), None).await;
    assert_eq!(as_hr[0]["secret"], nik);
    let trail = srv.ok("GET", "/audit_trail?entity=sd_notes", &admin, None).await;
    assert!(!trail.as_array().unwrap().is_empty());
    assert!(!trail.to_string().contains(nik), "{trail}");

    // Writing the ciphertext back, as a form does, must not encrypt it twice.
    srv.ok("PUT", "/sd_notes/1", &admin, Some(json!({ "title": "y", "secret": as_admin[0]["secret"] }))).await;
    assert_eq!(srv.ok("GET", "/sd_notes/1", &token("2", "hr/127", ""), None).await[0]["secret"], nik);
}

#[tokio::test]
async fn sort_accepts_only_column_names_and_errors_carry_no_sql() {
    let mut broken = entity("sd_broken", &[("title", "varchar(60)")], json!({}));
    broken["get"]["where_clause"] = json!(["no_such_column = 1"]);
    let srv = TestServer::start(Spec { entities: vec![notes(), ("sd_broken", broken)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    for t in ["b", "a", "c"] {
        srv.ok("POST", "/sd_notes", &admin, Some(json!({ "title": t }))).await;
    }
    let rows = srv.ok("GET", "/sd_notes?sort=-title", &admin, None).await;
    assert_eq!([&rows[0]["title"], &rows[2]["title"]], ["c", "a"]);
    for bad in ["title%20desc%20x.title", "a%20b.title", "1.2.title", "(select%201).title"] {
        assert_eq!(srv.call("GET", &format!("/sd_notes?sort={bad}"), &admin, None).await.0, 200, "{bad}");
    }
    for path in ["/sd_broken", "/export/sd_broken?type=csv"] {
        let (status, body) = srv.call("GET", path, &admin, None).await;
        assert_eq!(status, 500, "{path}: {body}");
        assert!(!body.to_string().contains("no_such_column"), "{path}: {body}");
    }
}

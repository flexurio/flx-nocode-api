//! Who gets in and for how long: accounts that are disabled, tokens that are used twice, external
//! issuers, addresses behind a proxy, and what a caller cannot leave behind on the way.

mod common;

use common::{Spec, TestServer, entity, exec_sql, token};
use serde_json::{Value, json};

fn notes() -> (&'static str, Value) {
    ("ad_notes", entity("ad_notes", &[("title", "varchar(60)")], json!({})))
}

const USERS: &str = include_str!("../src/embedded/flx_users.json");
const ROLES: &str = include_str!("../src/embedded/flx_roles.json");

/// The core tables with their methods opened.
fn accounts() -> Vec<(&'static str, Value)> {
    let open = |text: &str| {
        let mut e: Value = serde_json::from_str(text).unwrap();
        for m in ["get", "post", "put"] {
            e[m]["enable_method"] = json!(true);
        }
        e
    };
    let mut users = open(USERS);
    users["get"]["columns"].as_array_mut().unwrap().push(json!("flx_users.password"));
    vec![("flx_users", users), ("flx_roles", open(ROLES))]
}

/// Log in as the seeded administrator: `(access, refresh)`.
async fn login(srv: &TestServer) -> (String, String) {
    let r = srv.http.post(srv.url("/login")).basic_auth("admin", Some("a-first-password")).send().await.unwrap();
    assert_eq!(r.status(), 200, "{}", srv.log());
    tokens(r).await
}

async fn tokens(r: reqwest::Response) -> (String, String) {
    let refresh = r.headers()["x-refresh-token"].to_str().unwrap().to_string();
    assert_eq!(r.headers()["x-token-expires-in"], "900");
    (r.json::<Value>().await.unwrap()["data"].as_str().unwrap().to_string(), refresh)
}

fn with_accounts(env: Vec<(&'static str, String)>) -> Spec {
    let mut entities = accounts();
    entities.push(notes());
    let mut all = vec![("ADMIN_PASSWORD", "a-first-password".to_string()), ("RATE_LIMIT_LOGIN_PER_MIN", "0".to_string())];
    all.extend(env);
    Spec { entities, env: all, ..Default::default() }
}

#[tokio::test]
async fn sessions_end_when_they_should() {
    let mut srv = TestServer::start(with_accounts(vec![("JWT_USER_CHECK_SECS", "1".into())])).await;
    assert!(!srv.log().contains("a-first-password"));
    let (access, refresh) = login(&srv).await;
    srv.ok("GET", "/ad_notes", &access, None).await;

    // A refresh token works once.
    let renew = |t: &str| srv.http.post(srv.url("/token/refresh")).bearer_auth(t);
    let (second, next) = tokens(renew(&refresh).send().await.unwrap()).await;
    assert_eq!(srv.send(renew(&refresh)).await.0, 401);
    // Two uses within seconds are a client that sent it twice; its login goes on.
    let (_, next) = tokens(renew(&next).send().await.unwrap()).await;
    // The first one turning up much later is a stolen copy.
    exec_sql(&srv.db, "UPDATE flx_idempotency SET request_hash = '1000' WHERE idem_key LIKE 'rt:%'").await;
    assert_eq!(srv.send(renew(&refresh)).await.0, 401);
    assert_eq!(srv.send(renew(&next)).await.0, 401, "the whole login has ended");

    // A logout outlives a restart, without Redis.
    let (out, out_refresh) = login(&srv).await;
    let rb = srv.http.post(srv.url("/logout")).bearer_auth(&out).header("X-Refresh-Token", &out_refresh);
    assert_eq!(srv.send(rb).await.1["total_data"], 2);
    srv.restart().await;
    assert_eq!(srv.call("GET", "/ad_notes", &out, None).await.0, 401);
    assert_eq!(srv.send(srv.http.post(srv.url("/token/refresh")).bearer_auth(&out_refresh)).await.0, 401);

    // A disabled account is locked out although its token is valid.
    srv.ok("GET", "/ad_notes", &second, None).await;
    let off = if common::db_type() == "postgres" { "false" } else { "0" };
    exec_sql(&srv.db, &format!("UPDATE flx_users SET enabled = {off} WHERE email = 'admin'")).await;
    tokio::time::sleep(std::time::Duration::from_millis(1300)).await;
    assert_eq!(srv.call("GET", "/ad_notes", &second, None).await.0, 401);
}

#[tokio::test]
async fn a_rule_alone_does_not_make_administrators() {
    let any = |m: &str| json!({ "method": m, "permission_id": m, "allowed_fields": [] });
    let rule = |path: &str| json!({ "match": path, "allows": [any("GET"), any("POST"), any("PUT")] });
    let rules = json!({ "role": [], "rule": [rule("/flx_users"), rule("/flx_users/{id}"), rule("/flx_roles"), rule("/import/flx_roles")] });
    let hr = token("5", "hr/1", "");
    let grant = json!({ "id_users": 5, "endpoint": "admin", "role": 127 });

    let spec = Spec { rules: rules.clone(), ..with_accounts(vec![]) };
    let srv = TestServer::start(spec).await;
    assert_eq!(srv.call("POST", "/flx_roles", &hr, Some(grant.clone())).await.0, 401);
    assert_eq!(srv.import_csv("flx_roles", &hr, "id_users,endpoint,role\n5,admin,127\n").await.0, 401);
    assert_eq!(srv.call("PUT", "/flx_users/1", &hr, Some(json!({ "password": "mine" }))).await.0, 401);
    let seen = srv.ok("GET", "/flx_users", &hr, None).await;
    assert_eq!(seen[0]["email"], "admin");
    assert!(seen[0].get("password").is_none(), "{seen}");
    drop(srv);

    let srv = TestServer::start(Spec { rules, ..with_accounts(vec![("USER_ADMIN_ROLES", "hr".into())]) }).await;
    srv.ok("POST", "/flx_roles", &hr, Some(grant)).await;
}

#[tokio::test]
async fn external_tokens_follow_the_rules() {
    let external = |role: &str| {
        let claims = json!({ "uid": 9, "roles": role, "exp": chrono::Utc::now().timestamp() + 600 });
        jsonwebtoken::encode(&Default::default(), &claims, &jsonwebtoken::EncodingKey::from_secret(b"the-secret-of-the-issuer")).unwrap()
    };
    let spec = |env: Vec<(&'static str, String)>| {
        let mut all = vec![("CONVERTER_JWT_SECRET", "the-secret-of-the-issuer".to_string())];
        all.extend(env);
        Spec {
            entities: vec![notes()],
            routes_extra: json!({ "converter_token": { "id": "uid", "nm": "nm", "exp": "exp", "at": "iat", "rl": "roles", "cs": "cs" } }),
            env: all,
            ..Default::default()
        }
    };
    let srv = TestServer::start(spec(vec![])).await;
    assert_eq!(srv.call("GET", "/ad_notes", &external("staff"), None).await.0, 401);
    srv.ok("GET", "/ad_notes", &external("admin"), None).await;
    assert!(srv.log().contains("CONVERTER_JWT_AUDIENCE is not set"));
    drop(srv);
    let srv = TestServer::start(spec(vec![("CONVERTER_SKIP_RULES", "true".into())])).await;
    srv.ok("GET", "/ad_notes", &external("staff"), None).await;
}

#[tokio::test]
async fn a_proxy_on_this_machine_is_not_the_caller() {
    let any = json!({ "role": [], "rule": [{ "match": "/ad_notes", "allows": [{ "method": "GET", "permission_id": "GET", "allowed_fields": [] }] }] });
    let srv = TestServer::start(Spec { entities: vec![notes()], rules: any.clone(), env: vec![("WHITE_LIST_IP", "127.0.0.1".into())], ..Default::default() }).await;
    assert_eq!(srv.call("GET", "/ad_notes", "", None).await.0, 200);
    assert_eq!(srv.send(srv.http.get(srv.url("/ad_notes")).header("X-Forwarded-For", "203.0.113.9")).await.0, 401);
    assert_eq!(srv.call("POST", "/admin/reload", "", None).await.0, 403);
    drop(srv);

    // Without logins, only this machine administers.
    let srv = TestServer::start(Spec { entities: vec![notes()], rules: any, env: vec![("REQUIRE_AUTH", "false".into())], ..Default::default() }).await;
    assert_eq!(srv.call("GET", "/admin/registry", "", None).await.0, 200);
    assert_eq!(srv.send(srv.http.get(srv.url("/admin/registry")).header("X-Forwarded-For", "203.0.113.9")).await.0, 403);
}

#[tokio::test]
async fn files_and_formulas() {
    let mut doc = entity("ad_docs", &[("title", "varchar(60)"), ("scan", "varchar(190)")], json!({}));
    let columns = doc["columns"].as_array_mut().unwrap();
    columns.iter_mut().find(|c| c["name"] == "scan").unwrap()["file"] = json!({ "accept": ["png"] });
    let srv = TestServer::start(Spec { entities: vec![("ad_docs", doc)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");

    // Somebody without the right to write leaves no file behind.
    let png = [&b"\x89PNG\r\n\x1a\n"[..], &[0u8; 32]].concat();
    let post = |tok: &str| {
        let head = b"--b\r\nContent-Disposition: form-data; name=\"scan\"; filename=\"a.png\"\r\nContent-Type: image/png\r\n\r\n";
        let body = [&head[..], &png, b"\r\n--b--\r\n"].concat();
        srv.http.post(srv.url("/ad_docs")).bearer_auth(tok).header("content-type", "multipart/form-data; boundary=b").body(body)
    };
    assert_eq!(srv.send(post(&token("3", "stranger/1", ""))).await.0, 401);
    let stored = || std::fs::read_dir(srv.dir.join("files")).map_or(0, |d| d.count());
    assert_eq!(stored(), 0);
    let (status, v) = srv.send(post(&admin)).await;
    assert_eq!((status, stored()), (200, 1), "{v}");

    // A cell that looks like a formula is text in the spreadsheet, and itself again after the import.
    srv.ok("POST", "/ad_docs", &admin, Some(json!({ "title": "=HYPERLINK(\"x\")" }))).await;
    srv.ok("POST", "/ad_docs", &admin, Some(json!({ "title": "-12.5" }))).await;
    let (_, csv) = srv.call("GET", "/export/ad_docs?format=csv", &admin, None).await;
    let csv = csv.as_str().unwrap();
    assert!(csv.contains("'=HYPERLINK") && !csv.contains("'-12.5"), "{csv}");
    assert_eq!(srv.import_csv("ad_docs", &admin, "title\n'=1+1\n").await.0, 200);
    assert_eq!(srv.ok("GET", "/ad_docs?title.eq==1%2B1", &admin, None).await.as_array().map(Vec::len), Some(1));

    std::fs::write(srv.dir.join("static/x.svg"), "<svg/>").unwrap();
    let r = srv.http.get(srv.url("/static/x.svg")).bearer_auth(&admin).send().await.unwrap();
    assert_eq!((r.status().as_u16(), r.headers()["x-content-type-options"].to_str().unwrap()), (200, "nosniff"));
    assert!(r.headers()["content-security-policy"].to_str().unwrap().contains("sandbox"));
}

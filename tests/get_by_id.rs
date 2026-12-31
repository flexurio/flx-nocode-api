//! End-to-end tests for `GET /{route}/{id}`: ids with slashes, embedded details,
//! 404, `rules.json` gating, `allowed_fields`, caching and public routes.

mod common;

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::{Value, json};

const TEST_SECRET: &str = "get-by-id-test-secret-0123456789abcdef";

struct Server {
    child: Child,
    base: String,
    log_path: std::path::PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if std::thread::panicking()
            && let Ok(log) = std::fs::read_to_string(&self.log_path)
        {
            eprintln!("---- server log ----\n{}\n--------------------", log);
        }
    }
}

fn token(role: &str) -> String {
    let now = chrono::Utc::now().timestamp() as usize;
    let claims = flx_nocode_api::auth::Claims {
        id: "1".into(),
        nm: role.into(),
        exp: now + 3600,
        at: now,
        rl: role.into(),
        cs: "NIP-1".into(),
        jti: Some(format!("jti-{}-{}", role, now)),
        typ: None,
        ext: Default::default(),
    };
    encode(&Header::default(), &claims, &EncodingKey::from_secret(TEST_SECRET.as_bytes())).unwrap()
}

/// `get.parameters` is empty on purpose: reading by id must not depend on `id.eq`.
fn doc_entity(ttl: u32) -> Value {
    json!({
        "table": "plant_zz_docs",
        "primary_key": { "columns": ["id"], "auto_increment": false },
        "columns": [
            { "name": "id", "nullable": false, "type_data": "varchar(40)" },
            { "name": "title", "nullable": true, "type_data": "varchar(100)" },
            { "name": "secret", "nullable": true, "type_data": "varchar(100)" },
            { "name": "deleted_at", "nullable": true, "type_data": "timestamp" },
            { "name": "deleted_by_id", "nullable": true, "type_data": "int" }
        ],
        "details": [{ "field": "lines", "target_table": "plant_zz_lines", "foreign_key_column": "doc_id", "parent_key_column": "id" }],
        "redis": { "keys": [], "ttl": ttl },
        "get": { "enable_method": true, "columns": ["id", "title", "secret"], "parameters": [], "order_by": ["id"] },
        "post": { "enable_method": true, "columns": ["id*", "title", "secret"] },
        "put": { "enable_method": true, "columns": ["title"] },
        "del": { "enable_method": true, "type_delete": "soft" },
        "auto_generate": true
    })
}

fn line_entity(get: bool) -> Value {
    json!({
        "table": "plant_zz_lines",
        "primary_key": { "columns": ["id"], "auto_increment": true },
        "columns": [
            { "name": "id", "auto_increment": true, "nullable": false, "type_data": "int" },
            { "name": "doc_id", "nullable": false, "type_data": "varchar(40)" },
            { "name": "item", "nullable": true, "type_data": "varchar(40)" },
            { "name": "deleted_at", "nullable": true, "type_data": "timestamp" }
        ],
        "get": { "enable_method": get, "columns": ["id", "doc_id", "item"], "parameters": [], "order_by": ["id"] },
        "put": { "enable_method": true, "columns": ["item"] },
        "auto_generate": true
    })
}

async fn start_server(ttl: u32) -> Server {
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let dir = std::env::temp_dir().join(format!("flx-get-by-id-{}-{}", std::process::id(), port));
    let cfg = dir.join("config").join("entity");
    std::fs::create_dir_all(&cfg).unwrap();
    std::fs::create_dir_all(dir.join("static")).unwrap();
    std::fs::create_dir_all(dir.join("seed")).unwrap();
    let write = |p: std::path::PathBuf, v: Value| std::fs::write(p, v.to_string()).unwrap();
    write(
        dir.join("config").join("routes.json"),
        json!({ "routes": ["flx_users", "flx_roles", "plant_zz_docs", "plant_zz_lines", "write_only"], "route_publics": ["plant_zz_lines"] }),
    );
    let allow = |method: &str, role: &str, fields: Value| {
        json!({ "method": method, "permission_id": format!("{}_{}", method, role), "allowed_fields": fields,
                "if": { "or": [{ "eq": ["$user.role", role] }, { "eq": ["$user.role", "admin"] }] } })
    };
    // "clerk" may list documents but not open one by id.
    write(
        dir.join("config").join("rules.json"),
        json!({ "role": ["admin", "clerk"], "rule": [
            { "match": "/plant_zz_docs", "allows": [allow("GET", "clerk", json!([])), allow("POST", "admin", json!([]))] },
            { "match": "/plant_zz_docs/{id}", "allows": [
                allow("GET", "admin", if ttl == 0 { json!(["title", "lines"]) } else { json!([]) }),
                allow("PUT", "admin", json!([])), allow("DELETE", "admin", json!([]))] },
            { "match": "/write_only/{id}", "allows": [allow("GET", "admin", json!([]))] }
        ] }),
    );
    write(cfg.join("plant_zz_docs.json"), doc_entity(ttl));
    write(cfg.join("plant_zz_lines.json"), line_entity(true));
    let mut write_only = line_entity(false);
    write_only["table"] = json!("write_only");
    write(cfg.join("write_only.json"), write_only);

    let log_path = dir.join("server.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_flx-nocode-api"))
        .current_dir(&dir)
        .envs(common::fresh_db(&dir).await)
        .env("LOC_CONFIG", dir.join("config"))
        .env("LOC_STATIC", dir.join("static"))
        .env("LOC_SEED", dir.join("seed"))
        .env("LOC_AUDIT", dir.join("audit.log"))
        .env("SECRET_KEY", TEST_SECRET)
        .env("ENCRYPT_KEY", "0123456789abcdef0123456789abcdef")
        .env("PORT", port.to_string())
        .env("HOST", "127.0.0.1")
        .env("REQUIRE_AUTH", "true")
        .env("JWT_USER_CHECK_SECS", "0")
        .env("ADMIN_ROLES", "admin")
        .env("RATE_LIMIT_ALL_PER_SEC", "0")
        .env("OUTBOX_ENABLED", "false")
        .env("SCHEDULER_ENABLED", "false")
        .env("DEBUG", "false")
        .env("LOGGING", "false")
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .expect("spawn flx-nocode-api");
    let srv = Server { child, base: format!("http://127.0.0.1:{}", port), log_path };
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if let Ok(r) = reqwest::get(format!("{}/livez", srv.base)).await
            && r.status().is_success()
        {
            return srv;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("server did not start in time");
}

async fn send(srv: &Server, method: &str, path: &str, role: Option<&str>, body: Option<Value>) -> (u16, Value) {
    let mut r = reqwest::Client::new().request(method.parse().unwrap(), format!("{}{}", srv.base, path));
    if let Some(role) = role {
        r = r.bearer_auth(token(role));
    }
    if let Some(b) = body {
        r = r.json(&b);
    }
    let r = r.send().await.unwrap();
    let status = r.status().as_u16();
    let text = r.text().await.unwrap();
    (status, serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

async fn create_docs(srv: &Server) {
    for id in ["ZZ/2026/0001", "ZZ/2026/0002", "0001", "A,B"] {
        let body = json!({ "id": id, "title": format!("T {}", id), "secret": "s",
                           "lines": [{ "item": format!("{} a", id) }, { "item": format!("{} b", id) }] });
        let (status, v) = send(srv, "POST", "/plant_zz_docs", Some("admin"), Some(body)).await;
        assert_eq!(status, 200, "{}", v);
    }
}

#[tokio::test]
async fn reads_one_record_with_rules_and_details() {
    let srv = start_server(0).await;
    create_docs(&srv).await;
    let get = async |path: &str, role: Option<&str>| send(&srv, "GET", path, role, None).await;

    // Encoded slashes, embedded details, only the requested record, `allowed_fields` trimming.
    let (status, v) = get("/plant_zz_docs/ZZ%2F2026%2F0001", Some("admin")).await;
    assert_eq!(status, 200, "{}", v);
    assert_eq!(v["total_data"], 1, "{}", v);
    let rows = v["data"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{}", v);
    assert_eq!(rows[0]["id"], "ZZ/2026/0001");
    assert_eq!(rows[0]["lines"].as_array().unwrap().len(), 2, "{}", v);
    assert_eq!(rows[0]["lines"][0]["item"], "ZZ/2026/0001 a");
    assert!(rows[0].get("secret").is_none(), "allowed_fields must trim: {}", v);

    // The id is literal text: no number or list parsing. Paging cannot hide the row.
    for (path, id) in [("0001", "0001"), ("A,B", "A,B"), ("0001?page=2&limit=1", "0001")] {
        let (status, v) = get(&format!("/plant_zz_docs/{}", path), Some("admin")).await;
        assert_eq!((status, &v["data"][0]["id"]), (200, &json!(id)), "{}", v);
    }

    for id in ["ZZ%2F2026%2F9999", "1", "A"] {
        let (status, v) = get(&format!("/plant_zz_docs/{}", id), Some("admin")).await;
        assert_eq!((status, &v["success"]), (404, &json!(false)), "{} {}", id, v);
    }

    // rules.json: the `/{id}` rule decides, not the list rule.
    assert_eq!(get("/plant_zz_docs", Some("clerk")).await.0, 200);
    assert_eq!(get("/plant_zz_docs/0001", Some("clerk")).await.0, 401);
    assert_eq!(get("/plant_zz_docs/0001", None).await.0, 401);

    // Public entity: readable by id without a token; writes by id still need one.
    let (status, v) = get("/plant_zz_lines/1", None).await;
    assert_eq!((status, &v["data"][0]["id"]), (200, &json!(1)), "{}", v);
    assert_eq!(get("/plant_zz_lines/abc", None).await.0, 404, "text on an int key");
    assert_eq!(send(&srv, "PUT", "/plant_zz_lines/1", None, Some(json!({ "item": "x" }))).await.0, 401);

    // Disabled GET and unknown route.
    assert_eq!(get("/write_only/1", Some("admin")).await.0, 405);
    assert_eq!(get("/nope/1", Some("admin")).await.0, 404);
}

#[tokio::test]
async fn cached_reads_are_per_id_and_invalidated() {
    let srv = start_server(300).await;
    create_docs(&srv).await;
    let title = async |id: &str| {
        let (status, v) = send(&srv, "GET", &format!("/plant_zz_docs/{}", id), Some("admin"), None).await;
        (status, v["data"][0]["title"].as_str().unwrap_or_default().to_string())
    };
    let one = "ZZ%2F2026%2F0001";
    for _ in 0..2 {
        assert_eq!(title(one).await, (200, "T ZZ/2026/0001".into()));
        assert_eq!(title("ZZ%2F2026%2F0002").await, (200, "T ZZ/2026/0002".into()));
        assert_eq!(title("NEW").await.0, 404);
    }
    let (_, v) = send(&srv, "GET", "/plant_zz_docs", Some("admin"), None).await;
    assert_eq!(v["data"].as_array().unwrap().len(), 4, "list must not reuse a by-id page: {}", v);

    let (status, v) = send(&srv, "PUT", &format!("/plant_zz_docs/{}", one), Some("admin"), Some(json!({ "title": "changed" }))).await;
    assert_eq!(status, 200, "{}", v);
    assert_eq!(title(one).await, (200, "changed".into()));

    let (_, v) = send(&srv, "POST", "/plant_zz_docs", Some("admin"), Some(json!({ "id": "NEW", "title": "n" }))).await;
    assert_eq!(v["success"], true, "{}", v);
    assert_eq!(title("NEW").await, (200, "n".into()), "a cached 404 must not outlive the insert");

    let (status, v) = send(&srv, "DELETE", &format!("/plant_zz_docs/{}", one), Some("admin"), None).await;
    assert_eq!(status, 200, "{}", v);
    assert_eq!(title(one).await.0, 404, "soft-deleted");
}

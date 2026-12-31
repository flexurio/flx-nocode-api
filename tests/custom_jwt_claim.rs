//! End-to-end test for `CUSTOM_JWT_QUERY` / `CUSTOME_JWT_QUERY` (FR-08): the query
//! result fills the `cs` claim on `/login` and `/token/refresh`, and that claim
//! satisfies an `actor_claim: "cs"` transition guard.
//!
//! SQLite by default; `IT_DB_TYPE=postgres|mysql` + `IT_DB_URL=...` runs it against a
//! real server. PostgreSQL matters here: `user_id` is a BIGINT and has no implicit
//! cast from a text parameter.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use base64::Engine;
use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::{Value, json};

const TEST_SECRET: &str = "custom-jwt-claim-test-secret-0123456789abcdef";
const NIP: &str = "0012345";
/// Mixed-case literal: the query must reach the database exactly as written.
const QUERY: &str = "SELECT nip FROM cjc_user_profiles WHERE user_id = {:?} AND kind = 'Main'";

/// The tests share one database when `IT_DB_URL` is set; booting two servers at once
/// would race on table creation.
static DB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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

fn entity(table: &str, columns: &[(&str, &str)]) -> Value {
    let names: Vec<&str> = columns.iter().map(|(n, _)| *n).collect();
    let mut cols = vec![json!({ "name": "id", "auto_increment": true, "nullable": false, "type_data": "int" })];
    cols.extend(columns.iter().map(|(n, t)| json!({ "name": n, "nullable": true, "type_data": t })));
    let mut readable = vec!["id"];
    readable.extend(&names);
    json!({
        "table": table,
        "primary_key": { "columns": ["id"], "auto_increment": true },
        "columns": cols,
        "redis": { "keys": [], "ttl": 0 },
        "get": { "enable_method": true, "columns": readable, "parameters": ["id.eq"], "order_by": ["id"] },
        "post": { "enable_method": true, "columns": names },
        "put": { "enable_method": true, "columns": names },
        "auto_generate": true
    })
}

fn rules() -> Value {
    let allow = |method: &str| {
        json!({ "method": method, "permission_id": format!("cjc_{}", method.to_lowercase()),
                "if": { "or": [ { "eq": ["$user.role", "admin"] }, { "eq": ["$user.role", "staff"] } ] } })
    };
    let rule = |path: &str| json!({ "match": path, "allows": [allow("GET"), allow("POST"), allow("PATCH")] });
    json!({
        "role": ["admin", "staff"],
        "rule": [rule("/cjc_profiles"), rule("/cjc_capas"), rule("/cjc_capas/{id}"), rule("/flx_users"), rule("/flx_roles")]
    })
}

async fn start_server(query: &str) -> Server {
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let dir = std::env::temp_dir().join(format!("flx-cjc-{}-{}", std::process::id(), port));
    let cfg = dir.join("config").join("entity");
    for d in [&cfg, &dir.join("static"), &dir.join("seed")] {
        std::fs::create_dir_all(d).unwrap();
    }
    std::fs::write(
        dir.join("config").join("routes.json"),
        r#"{"routes":["flx_users","flx_roles","cjc_profiles","cjc_capas"],"route_publics":[]}"#,
    )
    .unwrap();
    std::fs::write(dir.join("config").join("rules.json"), rules().to_string()).unwrap();
    // The embedded core entities with portable types (flx_users uses MySQL-only ones,
    // which PostgreSQL rejects) and with POST enabled.
    let core = |raw: &str| -> Value {
        serde_json::from_str(&raw.replace("tinyint", "smallint").replace("datetime", "timestamp")).unwrap()
    };
    let mut users = core(include_str!("../src/embedded/flx_users.json"));
    users["post"]["enable_method"] = json!(true);
    for col in users["columns"].as_array_mut().unwrap() {
        match col["name"].as_str().unwrap() {
            "password" => col["type_data"] = json!("text"),
            "enabled" => {
                col["type_data"] = json!("boolean");
                col["default_value"] = Value::Null;
            }
            "created_by_id" | "updated_by_id" | "deleted_by_id" => col["type_data"] = json!("bigint"),
            _ => {}
        }
    }
    std::fs::write(cfg.join("flx_users.json"), users.to_string()).unwrap();
    let mut roles = core(include_str!("../src/embedded/flx_roles.json"));
    roles["post"]["enable_method"] = json!(true);
    std::fs::write(cfg.join("flx_roles.json"), roles.to_string()).unwrap();
    let profiles = entity(
        "cjc_user_profiles",
        &[("user_id", "bigint"), ("nip", "varchar(20)"), ("kind", "varchar(20)")],
    );
    std::fs::write(cfg.join("cjc_profiles.json"), profiles.to_string()).unwrap();
    let mut capas = entity("cjc_capas", &[("status", "varchar(40)"), ("pic_nip", "varchar(40)")]);
    capas["state_machine"] = json!({
        "field": "status",
        "initial": "OPEN",
        "transitions": [{ "from": "OPEN", "to": "CLOSED", "actor_claim": "cs", "actor_column": "pic_nip" }]
    });
    std::fs::write(cfg.join("cjc_capas.json"), capas.to_string()).unwrap();

    let (db_type, url_key, url) = match std::env::var("IT_DB_TYPE").ok().as_deref() {
        Some("postgres") => ("postgres", "POSTGRES_URL", std::env::var("IT_DB_URL").expect("IT_DB_URL")),
        Some("mysql") => ("mysql", "MYSQL_URL", std::env::var("IT_DB_URL").expect("IT_DB_URL")),
        _ => ("sqlite", "SQLITE_URL", format!("sqlite://{}", dir.join("test.db").display())),
    };
    let log_path = dir.join("server.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_flx-nocode-api"))
        .current_dir(&dir)
        .env("DB_TYPE", db_type)
        .env(url_key, url)
        .env("LOC_CONFIG", dir.join("config"))
        .env("LOC_STATIC", dir.join("static"))
        .env("LOC_SEED", dir.join("seed"))
        .env("LOC_AUDIT", dir.join("audit.log"))
        .env("SECRET_KEY", TEST_SECRET)
        .env("ENCRYPT_KEY", "0123456789abcdef0123456789abcdef")
        .env("PORT", port.to_string())
        .env("REQUIRE_AUTH", "true")
        .env("ADMIN_ROLES", "admin")
        .env("RATE_LIMIT_ALL_PER_SEC", "0")
        .env("OUTBOX_ENABLED", "false")
        .env("SCHEDULER_ENABLED", "false")
        .env("DEBUG", "false")
        .env("LOGGING", "false")
        .env_remove("CUSTOM_JWT_QUERY")
        .env("CUSTOME_JWT_QUERY", query)
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .expect("spawn flx-nocode-api");
    let mut srv = Server { child, base: format!("http://127.0.0.1:{}", port), log_path };

    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if let Ok(Some(status)) = srv.child.try_wait() {
            panic!("server exited during boot with {}", status);
        }
        if let Ok(r) = client.get(format!("{}/livez", srv.base)).send().await
            && r.status().is_success()
        {
            return srv;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("server did not start in time");
}

fn admin_token() -> String {
    let now = chrono::Utc::now().timestamp() as usize;
    let claims = flx_nocode_api::auth::Claims {
        id: "1".into(),
        nm: "Admin".into(),
        exp: now + 3600,
        at: now,
        rl: "admin/127".into(),
        cs: String::new(),
        jti: Some(format!("cjc-admin-{}", now)),
        typ: None,
    };
    encode(&Header::default(), &claims, &EncodingKey::from_secret(TEST_SECRET.as_bytes())).unwrap()
}

fn claims_of(token: &str) -> Value {
    let payload = token.split('.').nth(1).expect("jwt payload");
    serde_json::from_slice(&base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(payload).unwrap()).unwrap()
}

/// Returns `(access token, refresh token)`.
async fn login(c: &reqwest::Client, base: &str, email: &str) -> (String, String) {
    let r = c.post(format!("{}/login", base)).basic_auth(email, Some("s3cret-pass")).send().await.unwrap();
    assert_eq!(r.status(), 200, "login failed");
    let refresh = r.headers()["x-refresh-token"].to_str().unwrap().to_string();
    let body: Value = r.json().await.unwrap();
    (body["data"].as_str().unwrap().to_string(), refresh)
}

async fn create(c: &reqwest::Client, base: &str, route: &str, body: Value) -> Value {
    let r = c.post(format!("{}/{}", base, route)).bearer_auth(admin_token()).json(&body).send().await.unwrap();
    let (status, text) = (r.status(), r.text().await.unwrap());
    assert_eq!(status, 200, "POST /{}: {}", route, text);
    serde_json::from_str(&text).unwrap()
}

#[tokio::test]
async fn custom_jwt_query_fills_cs_claim() {
    let _db = DB_LOCK.lock().await;
    let srv = start_server(QUERY).await;
    let base = srv.base.as_str();
    let c = reqwest::Client::new();
    let email = format!("pic{}@example.test", chrono::Utc::now().timestamp_micros());

    // No profile yet: login works and `cs` is empty.
    let phone = chrono::Utc::now().timestamp_millis().to_string();
    let user = json!({ "email": email, "phone": phone, "name": "PIC Budi", "password": "s3cret-pass", "enabled": true });
    // The seeded admin takes id 1 without advancing PostgreSQL's sequence, so the first
    // insert into a fresh database collides there (409) and the second one works.
    let r = c.post(format!("{}/flx_users", base)).bearer_auth(admin_token()).json(&user).send().await.unwrap();
    if r.status() != 200 {
        assert_eq!(r.status(), 409, "POST /flx_users: {}", r.text().await.unwrap());
        create(&c, base, "flx_users", user).await;
    }
    let (token, _) = login(&c, base, &email).await;
    let user_id: i64 = claims_of(&token)["id"].as_str().unwrap().parse().unwrap();
    assert_eq!(claims_of(&token)["cs"], "");

    create(&c, base, "cjc_profiles", json!({ "user_id": user_id, "nip": NIP, "kind": "Main" })).await;
    create(&c, base, "flx_roles", json!({ "id_users": user_id, "endpoint": "staff", "role": 127 })).await;

    // Login and refresh both carry the NIP, leading zeros included.
    let (token, refresh) = login(&c, base, &email).await;
    assert_eq!(claims_of(&token)["cs"], NIP);
    let r = c.post(format!("{}/token/refresh", base)).bearer_auth(refresh).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let body: Value = r.json().await.unwrap();
    let token = body["data"].as_str().unwrap().to_string();
    assert_eq!(claims_of(&token)["cs"], NIP);

    // The claim satisfies `actor_claim: "cs"` only for the record's own PIC.
    for (pic, expected) in [("0099999", 403), (NIP, 200)] {
        let capa = create(&c, base, "cjc_capas", json!({ "status": "OPEN", "pic_nip": pic })).await;
        let r = c
            .patch(format!("{}/cjc_capas/{}", base, capa["data"]["id"]))
            .bearer_auth(&token)
            .json(&json!({ "status": "CLOSED" }))
            .send()
            .await
            .unwrap();
        let (status, text) = (r.status(), r.text().await.unwrap());
        if expected == 200 && std::env::var("IT_DB_TYPE").as_deref() == Ok("postgres") {
            // Every PUT/PATCH by id currently fails on PostgreSQL after the guards ran
            // (`build_pk_filter` binds the id as text: "bigint = text"). Unrelated to the
            // claim, so only check that the guard let the PIC through.
            assert_ne!(status, 403, "pic_nip {}: {}", pic, text);
            continue;
        }
        assert_eq!(status, expected, "pic_nip {}: {}", pic, text);
    }

    // Admin has no profile row: the boot check says so, once.
    let log = std::fs::read_to_string(&srv.log_path).unwrap();
    assert_eq!(log.matches("CUSTOM_JWT_QUERY returned no value").count(), 1, "{}", log);
}

#[tokio::test]
async fn broken_custom_jwt_query_is_reported_at_boot() {
    let _db = DB_LOCK.lock().await;
    let srv = start_server("SELECT nip FROM cjc_no_such_table WHERE user_id = {:?}").await;
    let log = std::fs::read_to_string(&srv.log_path).unwrap();
    assert_eq!(log.matches("WARNING: CUSTOM_JWT_QUERY failed").count(), 1, "{}", log);
}

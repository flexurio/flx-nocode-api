//! Shared helpers of the HTTP integration tests.
//!
//! Every server gets its own database, so the tests can run in parallel:
//! * default: an SQLite file in the server's temp dir, no external service needed;
//! * `IT_DB_TYPE=postgres|mysql` + `IT_DB_URL=<url of a user that may CREATE DATABASE>`:
//!   a fresh database on that server.
#![allow(dead_code)]

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, Connection};

pub const SECRET: &str = "integration-test-secret-0123456789abcdef";

/// `sqlite`, `postgres` or `mysql`.
pub fn db_type() -> String {
    std::env::var("IT_DB_TYPE").ok().filter(|s| !s.is_empty()).unwrap_or_else(|| "sqlite".into())
}

fn unique_name() -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("flx_it_{}_{}_{}", std::process::id(), nanos % 1_000_000_000, N.fetch_add(1, Ordering::Relaxed))
}

/// Create an empty database for one server and return the environment that selects it.
pub async fn fresh_db(dir: &Path) -> [(&'static str, String); 2] {
    let kind = db_type();
    if kind == "sqlite" {
        return [("DB_TYPE", kind), ("SQLITE_URL", format!("sqlite://{}", dir.join("test.db").display()))];
    }
    let admin = std::env::var("IT_DB_URL").expect("IT_DB_URL");
    let name = unique_name();
    let url = format!("{}/{}", admin.rsplit_once('/').expect("IT_DB_URL has a database").0, name);
    let ddl = AssertSqlSafe(format!("CREATE DATABASE {}", name));
    match kind.as_str() {
        "postgres" => {
            // Concurrent CREATE DATABASE may collide on template1; the lock is per server.
            let mut c = sqlx::PgConnection::connect(&admin).await.unwrap();
            sqlx::raw_sql("SELECT pg_advisory_lock(70707)").execute(&mut c).await.unwrap();
            sqlx::raw_sql(ddl).execute(&mut c).await.unwrap();
            c.close().await.unwrap();
            [("DB_TYPE", kind), ("POSTGRES_URL", url)]
        }
        "mysql" => {
            let mut c = sqlx::MySqlConnection::connect(&admin).await.unwrap();
            sqlx::raw_sql(ddl).execute(&mut c).await.unwrap();
            c.close().await.unwrap();
            [("DB_TYPE", kind), ("MYSQL_URL", url)]
        }
        other => panic!("unsupported IT_DB_TYPE {}", other),
    }
}

/// [`fresh_db`] as `.env` lines.
pub async fn fresh_db_dotenv(dir: &Path) -> String {
    fresh_db(dir).await.map(|(k, v)| format!("{}={}", k, v)).join("\n")
}

/// Run SQL statements directly on the server's database.
pub async fn exec_sql(db: &[(&'static str, String); 2], sql: &str) {
    let sql = AssertSqlSafe(sql.to_string());
    let url = &db[1].1;
    match db[0].1.as_str() {
        "postgres" => {
            let mut c = sqlx::PgConnection::connect(url).await.unwrap();
            sqlx::raw_sql(sql).execute(&mut c).await.unwrap();
        }
        "mysql" => {
            let mut c = sqlx::MySqlConnection::connect(url).await.unwrap();
            sqlx::raw_sql(sql).execute(&mut c).await.unwrap();
        }
        _ => {
            let mut c = sqlx::SqliteConnection::connect(url).await.unwrap();
            sqlx::raw_sql(sql).execute(&mut c).await.unwrap();
        }
    }
}

/// A `redis-server` of its own; `None` where there is none in the PATH.
pub struct Redis(Child);

impl Drop for Redis {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub async fn redis(port: u16) -> Option<Redis> {
    let args = ["--port", &port.to_string(), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"];
    let child = Command::new("redis-server").args(args).stdout(Stdio::null()).stderr(Stdio::null()).spawn().ok()?;
    let redis = Redis(child);
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return Some(redis);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("redis-server does not listen on {port}");
}

pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// Configuration of a test server.
#[derive(Default)]
pub struct Spec {
    /// `(route, schema)` written to `entity/<route>.json` and listed in `routes.json`.
    pub entities: Vec<(&'static str, Value)>,
    /// `route_publics`.
    pub publics: Value,
    pub rules: Value,
    /// Extra keys merged into `routes.json`.
    pub routes_extra: Value,
    /// Further files below `LOC_CONFIG`.
    pub files: Vec<(&'static str, String)>,
    /// Extra environment; overrides the defaults.
    pub env: Vec<(&'static str, String)>,
}

pub struct TestServer {
    child: Child,
    command: Command,
    pub base: String,
    pub dir: PathBuf,
    pub db: [(&'static str, String); 2],
    pub http: reqwest::Client,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if std::thread::panicking() {
            eprintln!("---- server log ----\n{}", self.log());
        }
    }
}

/// Access rules that let `admin` do everything on `routes` and nobody else anything.
pub fn admin_rules(routes: &[&str]) -> Value {
    let allow = |m: &str| json!({ "method": m, "permission_id": m, "allowed_fields": [], "if": { "eq": ["$user.role", "admin"] } });
    let all: Vec<Value> = ["GET", "POST", "PUT", "PATCH", "DELETE", "TRACE"].iter().map(|m| allow(m)).collect();
    let rule: Vec<Value> = routes
        .iter()
        .flat_map(|r| [format!("/{r}"), format!("/{r}/{{id}}"), format!("/import/{r}"), format!("/export/{r}")])
        .map(|m| json!({ "match": m, "allows": all }))
        .collect();
    json!({ "role": ["admin"], "rule": rule })
}

/// JWT signed with [`SECRET`].
pub fn token(id: &str, role: &str, cs: &str) -> String {
    token_with(id, role, cs, json!({}))
}

/// [`token`] with further claims (`{user.<name>}`).
pub fn token_with(id: &str, role: &str, cs: &str, ext: Value) -> String {
    let now = chrono::Utc::now().timestamp();
    let claims = json!({ "id": id, "nm": format!("User {id}"), "rl": role, "cs": cs, "exp": now + 3600, "at": now, "jti": unique_name(), "ext": ext });
    jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()),
    )
    .unwrap()
}

impl TestServer {
    pub fn log(&self) -> String {
        std::fs::read_to_string(self.dir.join("server.log")).unwrap_or_default()
    }

    /// Replace an entity file; `POST /admin/reload` puts it into service.
    pub fn write_entity(&self, route: &str, schema: &Value) {
        let path = self.dir.join("config/entity").join(format!("{route}.json"));
        std::fs::write(path, serde_json::to_string_pretty(schema).unwrap()).unwrap();
    }

    pub async fn start(spec: Spec) -> Self {
        Self::try_start(spec).await.unwrap_or_else(|log| panic!("server did not start:\n{}", log))
    }

    /// `Err(log)` when the process exits during boot.
    pub async fn try_start(spec: Spec) -> Result<Self, String> {
        let dir = std::env::temp_dir().join(unique_name());
        let cfg = dir.join("config");
        for d in ["config/entity", "static", "seed"] {
            std::fs::create_dir_all(dir.join(d)).unwrap();
        }
        let mut routes = json!({
            "routes": spec.entities.iter().map(|(r, _)| *r).collect::<Vec<_>>(),
            "route_publics": if spec.publics.is_null() { json!([]) } else { spec.publics },
        });
        if let Value::Object(extra) = spec.routes_extra {
            routes.as_object_mut().unwrap().extend(extra);
        }
        std::fs::write(cfg.join("routes.json"), routes.to_string()).unwrap();
        let rules = if spec.rules.is_null() {
            admin_rules(&spec.entities.iter().map(|(r, _)| *r).collect::<Vec<_>>())
        } else {
            spec.rules
        };
        std::fs::write(cfg.join("rules.json"), rules.to_string()).unwrap();
        for (route, schema) in &spec.entities {
            std::fs::write(cfg.join("entity").join(format!("{route}.json")), schema.to_string()).unwrap();
        }

        for (path, text) in &spec.files {
            let path = cfg.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }

        let db = fresh_db(&dir).await;
        let port = free_port();
        let log = std::fs::File::create(dir.join("server.log")).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_flx-nocode-api"));
        command
            .current_dir(&dir)
            .envs(db.iter().map(|(k, v)| (*k, v.as_str())))
            .env("LOC_CONFIG", &cfg)
            .env("LOC_STATIC", dir.join("static"))
            .env("LOC_SEED", dir.join("seed"))
            .env("LOC_AUDIT", dir.join("audit.log"))
            .env("SECRET_KEY", SECRET)
            .env("ENCRYPT_KEY", "0123456789abcdef0123456789abcdef")
            .env("PORT", port.to_string())
            .env("REQUIRE_AUTH", "true")
            // Most tests sign tokens for people who have no account.
            .env("JWT_USER_CHECK_SECS", "0")
            .env("ADMIN_ROLES", "admin")
            .env("ACTIX_WORKERS", "2")
            .env("MIN_POOL", "1")
            .env("MAX_POOL", "8")
            .env("RATE_LIMIT_MUTATE_PER_SEC", "1000")
            .env("RATE_LIMIT_GET_PER_SEC", "1000")
            .env("RATE_LIMIT_ALL_PER_SEC", "0")
            .env("OUTBOX_ENABLED", "false")
            .env("SCHEDULER_ENABLED", "false")
            .env("MCP_ENABLED", "false")
            .env("DEBUG", "false")
            .env("LOGGING", "false")
            .envs(spec.env)
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log));
        let child = command.spawn().expect("spawn flx-nocode-api");
        let http = reqwest::Client::builder().timeout(Duration::from_secs(20)).build().unwrap();
        let mut srv = TestServer { child, command, base: format!("http://127.0.0.1:{port}"), dir, db, http };
        srv.live().await.map(|()| srv)
    }

    /// A second process with the same configuration, files and database.
    pub async fn twin(&self, env: &[(&str, &str)]) -> TestServer {
        let port = free_port();
        let dir = self.dir.join(format!("twin{port}"));
        std::fs::create_dir_all(&dir).unwrap();
        let log = std::fs::File::create(dir.join("server.log")).unwrap();
        let mut command = Command::new(self.command.get_program());
        command
            .current_dir(&self.dir)
            .envs(self.command.get_envs().filter_map(|(k, v)| Some((k, v?))))
            .env("PORT", port.to_string())
            .envs(env.iter().copied())
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log));
        let child = command.spawn().expect("spawn flx-nocode-api");
        let mut srv = TestServer { child, command, base: format!("http://127.0.0.1:{port}"), dir, db: self.db.clone(), http: self.http.clone() };
        srv.live().await.unwrap_or_else(|log| panic!("the twin did not start:\n{}", log));
        srv
    }

    /// Setting for the next [`restart`](Self::restart).
    pub fn set_env(&mut self, name: &str, value: &str) {
        self.command.env(name, value);
    }

    /// Ask the process to stop, as `docker stop` does.
    pub fn terminate(&self) {
        let sent = Command::new("kill").args(["-TERM", &self.child.id().to_string()]).status().unwrap();
        assert!(sent.success());
    }

    /// Wait up to `secs` for the process to end. `None`: it is still there.
    pub async fn exit_code(&mut self, secs: u64) -> Option<i32> {
        for _ in 0..secs * 10 {
            if let Some(status) = self.child.try_wait().unwrap() {
                return Some(status.code().unwrap_or(-1));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        None
    }

    /// Stop the process and start it again on the same database.
    pub async fn restart(&mut self) {
        self.try_restart().await.unwrap_or_else(|log| panic!("server did not start again:\n{}", log));
    }

    /// [`restart`](Self::restart); the log when the process ends instead.
    pub async fn try_restart(&mut self) -> Result<(), String> {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.child = self.command.spawn().expect("spawn flx-nocode-api");
        self.live().await
    }

    async fn live(&mut self) -> Result<(), String> {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Ok(Some(status)) = self.child.try_wait() {
                return Err(format!("exited with {}\n{}", status, self.log()));
            }
            if let Ok(r) = self.http.get(self.url("/livez")).send().await
                && r.status().is_success()
            {
                return Ok(());
            }
            assert!(Instant::now() < deadline, "server did not become live:\n{}", self.log());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub fn url(&self, path: &str) -> String {
        format!("{}{}", self.base, path)
    }

    /// Send a request and return `(status, body)`; a non-JSON body becomes a JSON string.
    pub async fn send(&self, rb: reqwest::RequestBuilder) -> (u16, Value) {
        let r = rb.send().await.unwrap();
        let status = r.status().as_u16();
        let text = r.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or(Value::String(text)))
    }

    /// Request as `tok` (empty = anonymous) with an optional JSON body.
    pub async fn call(&self, method: &str, path: &str, tok: &str, body: Option<Value>) -> (u16, Value) {
        let mut rb = self.http.request(method.parse().unwrap(), self.url(path));
        if !tok.is_empty() {
            rb = rb.bearer_auth(tok);
        }
        if let Some(b) = body {
            rb = rb.json(&b);
        }
        self.send(rb).await
    }

    /// Like [`call`](Self::call), asserting HTTP 200, returning `data`.
    pub async fn ok(&self, method: &str, path: &str, tok: &str, body: Option<Value>) -> Value {
        let (status, v) = self.call(method, path, tok, body).await;
        assert_eq!(status, 200, "{method} {path}: {v}");
        v["data"].clone()
    }

    /// Upload `csv` to `POST /import/<route>`.
    pub async fn import_csv(&self, route: &str, tok: &str, csv: &str) -> (u16, Value) {
        let b = "flxboundary";
        let body = format!(
            "--{b}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"rows.csv\"\r\nContent-Type: text/csv\r\n\r\n{csv}\r\n--{b}--\r\n"
        );
        let rb = self
            .http
            .post(self.url(&format!("/import/{route}")))
            .bearer_auth(tok)
            .header("content-type", format!("multipart/form-data; boundary={b}"))
            .body(body);
        self.send(rb).await
    }
}

/// Entity with an auto-increment `id`, the usual stamp columns and every method enabled.
/// `cols` are `(name, type)`; further keys are merged from `extra`.
pub fn entity(table: &str, cols: &[(&str, &str)], extra: Value) -> Value {
    let mut columns = vec![json!({ "name": "id", "auto_increment": true, "nullable": false, "type_data": "bigint" })];
    columns.extend(cols.iter().map(|(n, t)| json!({ "name": n, "nullable": true, "type_data": t })));
    for (n, t) in [("created_at", "timestamp"), ("created_by_id", "bigint"), ("updated_at", "timestamp"), ("updated_by_id", "bigint"), ("deleted_at", "timestamp"), ("deleted_by_id", "bigint")] {
        columns.push(json!({ "name": n, "nullable": true, "type_data": t }));
    }
    let names: Vec<&str> = cols.iter().map(|(n, _)| *n).collect();
    let mut all = vec!["id"];
    all.extend(&names);
    let mut e = json!({
        "table": table,
        "primary_key": { "columns": ["id"], "auto_increment": true },
        "columns": columns,
        "auto_generate": true,
        "get": { "enable_method": true, "columns": all, "parameters": all.iter().map(|n| format!("{n}.eq")).collect::<Vec<_>>(), "order_by": ["id"] },
        "post": { "enable_method": true, "columns": names },
        "put": { "enable_method": true, "columns": names },
        "del": { "enable_method": true, "type_delete": "soft" }
    });
    merge(&mut e, extra);
    e
}

/// Recursive object merge; everything else is replaced.
pub fn merge(into: &mut Value, from: Value) {
    match (into, from) {
        (Value::Object(a), Value::Object(b)) => {
            for (k, v) in b {
                merge(a.entry(k).or_insert(Value::Null), v);
            }
        }
        (a, b) => *a = b,
    }
}

//! End-to-end tests for the per-transition / per-state rules:
//! `transitions[].require_columns`, `transitions[].require_reason`,
//! `locked_when` as an ordered array and `del.allowed_when`.
//!
//! * Default: SQLite in a temp dir.
//! * `IT_DB_TYPE=postgres|mysql` + `IT_DB_URL=...` runs against a real server.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use reqwest::Method;
use serde_json::{Value, json};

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

const TEXT_COLUMNS: &[&str] = &["title", "status", "pic_nip", "due_note", "reject_reason", "reopen_reason"];

fn entity(table: &str) -> Value {
    let mut columns = vec![json!({ "name": "id", "auto_increment": true, "nullable": false, "type_data": "int" })];
    columns.extend(TEXT_COLUMNS.iter().map(|c| json!({ "name": c, "nullable": true, "type_data": "varchar(100)" })));
    columns.push(json!({ "name": "deleted_at", "nullable": true, "type_data": "timestamp" }));
    columns.push(json!({ "name": "deleted_by_id", "nullable": true, "type_data": "int" }));
    let mut readable = vec!["id"];
    readable.extend(TEXT_COLUMNS);
    json!({
        "table": table,
        "primary_key": { "columns": ["id"], "auto_increment": true },
        "columns": columns,
        "get": { "enable_method": true, "columns": readable, "parameters": ["id.eq", "page", "limit"], "order_by": ["id"] },
        "post": { "enable_method": true, "columns": TEXT_COLUMNS },
        "put": { "enable_method": true, "columns": TEXT_COLUMNS },
        "auto_generate": true
    })
}

fn docs() -> Value {
    let mut e = entity("tr_docs");
    e["state_machine"] = json!({
        "field": "status",
        "initial": "DRAFT",
        "transitions": [
            { "from": "DRAFT", "to": "SUBMITTED", "require_columns": ["pic_nip", "due_note"] },
            { "from": "PLANNED", "to": "SUBMITTED", "require_reason": { "column": "reject_reason" } },
            { "from": "SUBMITTED", "to": "PLANNED" },
            { "from": "PLANNED", "to": "CLOSED", "roles": ["system"], "require_reason": { "column": "reject_reason" } },
            { "from": "CLOSED", "to": "PLANNED", "require_reason": true }
        ]
    });
    e["locked_when"] = json!([
        { "status": ["SUBMITTED", "PLANNED"], "except_columns": ["pic_nip", "due_note", "reject_reason"] },
        { "status": ["CLOSED"], "except_columns": ["reopen_reason"] }
    ]);
    e["del"] = json!({ "enable_method": true, "type_delete": "soft", "allowed_when": { "status": ["DRAFT"] } });
    e["audit_trail"] = json!({ "enabled": true });
    e["schedules"] = json!([{
        "name": "tr_close",
        "cron": "0 1 * * *",
        "timezone": "Asia/Jakarta",
        "select": "SQL:SELECT id FROM tr_docs WHERE status = 'PLANNED'",
        "actions": [{ "type": "update", "table": "docs", "where": { "id": "{row.id}" }, "set": { "status": "CLOSED" } }]
    }]);
    e
}

/// Existing single-object form of `locked_when`.
fn legacy() -> Value {
    let mut e = entity("tr_legacy");
    e["locked_when"] = json!({ "status": ["CLOSED"], "except_columns": ["reopen_reason"] });
    e["del"] = json!({ "enable_method": true, "type_delete": "soft" });
    e
}

/// Composite key: guards must read the right row.
fn composite() -> Value {
    json!({
        "table": "tr_composite",
        "primary_key": { "columns": ["plant", "code"] },
        "columns": [
            { "name": "plant", "nullable": false, "type_data": "varchar(20)" },
            { "name": "code", "nullable": false, "type_data": "varchar(20)" },
            { "name": "status", "nullable": true, "type_data": "varchar(20)" },
            // POST returns `id` on every entity.
            { "name": "id", "nullable": true, "type_data": "int" }
        ],
        "locked_when": { "status": "CLOSED" },
        "del": { "enable_method": true, "type_delete": "hard", "allowed_when": { "status": "DRAFT" } },
        "get": { "enable_method": true, "columns": ["plant", "code", "status"], "parameters": ["code.eq"], "order_by": ["code"] },
        "post": { "enable_method": true, "columns": ["plant", "code", "status"] },
        "put": { "enable_method": true, "columns": ["status"] },
        "auto_generate": true
    })
}

async fn start_server() -> Server {
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let dir = std::env::temp_dir().join(format!("flx-treq-{}-{}", std::process::id(), port));
    let cfg = dir.join("config").join("entity");
    for d in [&cfg, &dir.join("static"), &dir.join("seed")] {
        std::fs::create_dir_all(d).unwrap();
    }
    std::fs::write(
        dir.join("config").join("routes.json"),
        r#"{"routes":["docs","legacy","composite"],"route_publics":[]}"#,
    )
    .unwrap();
    for (route, entity) in [("docs", docs()), ("legacy", legacy()), ("composite", composite())] {
        std::fs::write(cfg.join(format!("{}.json", route)), entity.to_string()).unwrap();
    }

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
        .env("SECRET_KEY", "transition-requirements-test-secret-0123456789")
        .env("ENCRYPT_KEY", "0123456789abcdef0123456789abcdef")
        .env("PORT", port.to_string())
        .env("HOST", "127.0.0.1")
        .env("REQUIRE_AUTH", "false")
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
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if let Ok(r) = client.get(format!("{}/livez", srv.base)).send().await
            && r.status().is_success()
        {
            return srv;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("server did not start in time");
}

struct Api {
    http: reqwest::Client,
    base: String,
}

impl Api {
    async fn send(&self, method: Method, path: &str, body: Value, reason: Option<&str>) -> (u16, Value) {
        let mut req = self.http.request(method, format!("{}{}", self.base, path));
        if !body.is_null() {
            req = req.json(&body);
        }
        if let Some(r) = reason {
            req = req.header("X-Change-Reason", r);
        }
        let r = req.send().await.unwrap();
        let status = r.status().as_u16();
        (status, r.json().await.unwrap_or(Value::Null))
    }

    async fn create(&self, route: &str, body: Value) -> i64 {
        let (status, v) = self.send(Method::POST, &format!("/{}", route), body, None).await;
        assert_eq!(status, 200, "create: {}", v);
        v["data"]["id"].as_i64().unwrap()
    }

    async fn row(&self, route: &str, id: i64) -> Value {
        self.send(Method::GET, &format!("/{}?id.eq={}", route, id), Value::Null, None).await.1["data"][0].clone()
    }

    async fn ok(&self, method: Method, path: &str, body: Value, reason: Option<&str>) {
        let (status, v) = self.send(method, path, body, reason).await;
        assert_eq!(status, 200, "{}: {}", path, v);
    }

    async fn rejected(&self, method: Method, path: &str, body: Value, reason: Option<&str>, message: &str) {
        let (status, v) = self.send(method, path, body, reason).await;
        assert_eq!(status, 400, "{}: {}", path, v);
        assert_eq!(v["message"], message);
    }
}

/// One server for both parts: with `IT_DB_URL` they share a database, and two
/// servers would create the same tables at the same time.
#[tokio::test]
async fn transition_requirements_end_to_end() {
    let srv = start_server().await;
    let api = Api { http: reqwest::Client::new(), base: srv.base.clone() };
    tiered_locks_and_requirements(&api).await;
    single_object_lock_and_composite_key(&api).await;
}

async fn tiered_locks_and_requirements(api: &Api) {
    let id = api.create("docs", json!({ "title": "Doc" })).await;
    let path = format!("/docs/{}", id);
    let submit = json!({ "status": "SUBMITTED" });

    // require_columns: every missing column is named; stored and sent values both count.
    let missing = "Missing required field for transition DRAFT -> SUBMITTED: ";
    api.rejected(Method::PATCH, &path, submit.clone(), None, &format!("{}pic_nip, due_note", missing)).await;
    api.ok(Method::PATCH, &path, json!({ "due_note": "soon" }), None).await;
    api.rejected(Method::PATCH, &path, json!({ "status": "SUBMITTED", "pic_nip": "  " }), None, &format!("{}pic_nip", missing)).await;
    // Clearing a stored value in the same request is seen too.
    api.rejected(
        Method::PATCH,
        &path,
        json!({ "status": "SUBMITTED", "pic_nip": "N1", "due_note": null }),
        None,
        &format!("{}due_note", missing),
    )
    .await;
    assert_eq!(api.row("docs", id).await["status"], "DRAFT");
    // Same target as PLANNED -> SUBMITTED, but no reason is needed here.
    api.ok(Method::PATCH, &path, json!({ "status": "SUBMITTED", "pic_nip": "N1" }), None).await;

    // Tier 1: creation fields are read-only, action fields stay editable, no delete.
    let locked = "Cannot modify locked record: field 'status' is currently 'SUBMITTED'";
    api.rejected(Method::PUT, &path, json!({ "title": "changed" }), None, locked).await;
    api.ok(Method::PUT, &path, json!({ "pic_nip": "N2" }), None).await;
    api.rejected(Method::DELETE, &path, Value::Null, None, "Cannot delete locked record: field 'status' is currently 'SUBMITTED'").await;

    // require_reason: header or body column.
    api.ok(Method::PATCH, &path, json!({ "status": "PLANNED" }), None).await;
    let no_reason = "Change reason required for transition PLANNED -> SUBMITTED: send the 'X-Change-Reason' header or field 'reject_reason'";
    api.rejected(Method::PATCH, &path, submit.clone(), None, no_reason).await;
    api.rejected(Method::PATCH, &path, submit.clone(), Some("  "), no_reason).await;
    api.ok(Method::PATCH, &path, submit.clone(), Some("from header")).await;
    assert_eq!(api.row("docs", id).await["reject_reason"], "from header");
    api.ok(Method::PATCH, &path, json!({ "status": "PLANNED" }), None).await;
    // The reason stored by the previous rejection does not count.
    api.rejected(Method::PATCH, &path, submit.clone(), None, no_reason).await;
    api.ok(Method::PATCH, &path, json!({ "status": "SUBMITTED", "reject_reason": "from body" }), None).await;
    assert_eq!(api.row("docs", id).await["reject_reason"], "from body");
    let (_, trail) = api
        .send(Method::GET, &format!("/audit_trail?entity.eq=docs&record_id.eq={}&limit=100", id), Value::Null, None)
        .await;
    for reason in ["from header", "from body"] {
        let audited = trail["data"].as_array().into_iter().flatten().any(|r| r["column_name"] == "status" && r["reason"] == reason);
        assert!(audited, "{} not in {}", reason, trail);
    }

    // The scheduler's own reason satisfies the rule and is stored.
    api.ok(Method::PATCH, &path, json!({ "status": "PLANNED" }), None).await;
    api.ok(Method::POST, "/admin/schedules/tr_close/run", Value::Null, None).await;
    let row = api.row("docs", id).await;
    assert_eq!((&row["status"], &row["reject_reason"]), (&json!("CLOSED"), &json!("schedule:tr_close")));

    // Tier 2: fields of tier 1 are now locked, only the second list applies.
    let closed = "Cannot modify locked record: field 'status' is currently 'CLOSED'";
    api.rejected(Method::PATCH, &path, json!({ "pic_nip": "N3" }), None, closed).await;
    api.ok(Method::PATCH, &path, json!({ "reopen_reason": "why" }), None).await;
    api.rejected(
        Method::PATCH,
        &path,
        json!({ "status": "PLANNED" }),
        None,
        "Change reason required for transition CLOSED -> PLANNED: send the 'X-Change-Reason' header",
    )
    .await;
    api.ok(Method::PATCH, &path, json!({ "status": "PLANNED" }), Some("reopen")).await;

    // del.allowed_when: a draft can be deleted.
    let draft = api.create("docs", json!({ "title": "Draft" })).await;
    api.ok(Method::DELETE, &format!("/docs/{}", draft), Value::Null, None).await;
    // Unknown rows are still "not found" on PATCH, not a missing-field error.
    let (status, v) = api.send(Method::PATCH, "/docs/999999", json!({ "title": "x" }), None).await;
    assert_eq!(status, 404, "{}", v);
}

async fn single_object_lock_and_composite_key(api: &Api) {
    let id = api.create("legacy", json!({ "title": "A", "status": "OPEN" })).await;
    let path = format!("/legacy/{}", id);
    api.ok(Method::PUT, &path, json!({ "title": "B", "status": "CLOSED" }), None).await;
    api.rejected(Method::PUT, &path, json!({ "title": "C" }), None, "Cannot modify locked record: field 'status' is currently 'CLOSED'").await;
    api.ok(Method::PUT, &path, json!({ "reopen_reason": "x" }), None).await;
    api.rejected(Method::DELETE, &path, Value::Null, None, "Cannot delete locked record: field 'status' is currently 'CLOSED'").await;
    let open = api.create("legacy", json!({ "title": "A", "status": "OPEN" })).await;
    api.ok(Method::DELETE, &format!("/legacy/{}", open), Value::Null, None).await;

    for (code, status) in [("C1", "DRAFT"), ("C2", "CLOSED"), ("C3", "OPEN")] {
        api.ok(Method::POST, "/composite", json!({ "plant": "P", "code": code, "status": status }), None).await;
    }
    api.rejected(Method::PUT, "/composite/P~C2", json!({ "status": "DRAFT" }), None, "Cannot modify locked record: field 'status' is currently 'CLOSED'").await;
    api.rejected(Method::DELETE, "/composite/P~C2", Value::Null, None, "Cannot delete locked record: field 'status' is currently 'CLOSED'").await;
    api.rejected(
        Method::DELETE,
        "/composite/P~C3",
        Value::Null,
        None,
        "Cannot delete record: field 'status' is currently 'OPEN', delete is only allowed for: DRAFT",
    )
    .await;
    api.ok(Method::DELETE, "/composite/P~C1", Value::Null, None).await;
}

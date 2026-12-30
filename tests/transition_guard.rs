//! End-to-end tests for `state_machine.transitions[].guard`: SQL conditions over
//! related rows with a custom message, on `PUT`/`PATCH`, the scheduler and
//! `GET /validate/<route>`.
//!
//! * Default: SQLite in a temp dir.
//! * `IT_DB_TYPE=postgres|mysql` + `IT_DB_URL=...` runs against a real server.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const MSG_CORRECTIVE: &str = "Minimal satu Tindakan Perbaikan wajib diisi";
const MSG_SCOPE: &str = "Tindakan Pencegahan wajib memiliki cakupan ekstrapolasi";
const MSG_RISK: &str = "Kategori Kritis wajib memiliki nomor kajian risiko";
const MSG_ACTIONS_OPEN: &str = "Semua tindakan aktif harus terverifikasi";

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

fn capas() -> Value {
    json!({
        "table": "tg_capas",
        "primary_key": { "columns": ["id"], "auto_increment": true },
        "columns": [
            { "name": "id", "auto_increment": true, "nullable": false, "type_data": "int" },
            { "name": "code", "nullable": false, "type_data": "varchar(40)" },
            { "name": "status", "nullable": false, "type_data": "varchar(40)" },
            { "name": "category", "nullable": true, "type_data": "varchar(20)" },
            { "name": "risk_assessment_no", "nullable": true, "type_data": "varchar(40)" },
            { "name": "due_date", "nullable": true, "type_data": "date" },
            { "name": "version", "nullable": true, "type_data": "int" }
        ],
        "details": [{
            "field": "actions",
            "target_table": "tg_capa_actions",
            "foreign_key_column": "capa_id",
            "update_strategy": "append",
            "columns": ["action_type", "status", "extrapolation_scope"]
        }],
        "state_machine": {
            "field": "status",
            "initial": "ACTION_PLANNING",
            "transitions": [
                {
                    "from": "ACTION_PLANNING", "to": "EVALUATION_APPROVAL",
                    "guard": [
                        {
                            "sql": "SELECT COUNT(*) > 0 FROM tg_capa_actions WHERE capa_id = {record.id} AND action_type = 'CORRECTIVE'",
                            "message": MSG_CORRECTIVE
                        },
                        {
                            "sql": "SELECT COUNT(*) = 0 FROM tg_capa_actions WHERE capa_id = {record.id} AND action_type = 'PREVENTIVE' AND COALESCE(extrapolation_scope, '') = ''",
                            "message": MSG_SCOPE
                        },
                        {
                            "sql": "SELECT CASE WHEN {record.category} = 'CRITICAL' AND COALESCE({record.risk_assessment_no}, '') = '' THEN 0 ELSE 1 END",
                            "message": MSG_RISK
                        }
                    ]
                },
                {
                    "from": "EVALUATION_APPROVAL", "to": "CLOSED",
                    "roles": ["system"],
                    "guard": [{
                        "sql": "SELECT COUNT(*) = 0 FROM tg_capa_actions WHERE capa_id = {record.id} AND status <> 'VERIFIED'",
                        "message": MSG_ACTIONS_OPEN
                    }]
                }
            ]
        },
        "action_triggers": [{
            "name": "log_status",
            "event": "on_status_change",
            "condition": { "field": "status" },
            "actions": [{ "type": "insert", "target_table": "tg_capa_events", "values": { "capa_id": "{parent.id}" } }]
        }],
        "schedules": [{
            "name": "tg_close",
            "cron": "0 1 * * *",
            "timezone": "Asia/Jakarta",
            "select": "SQL:SELECT id FROM tg_capas WHERE status = 'EVALUATION_APPROVAL'",
            "actions": [{ "type": "update", "table": "capas", "where": { "id": "{row.id}" }, "set": { "status": "CLOSED" } }]
        }],
        "get": {
            "enable_method": true,
            "columns": ["id", "code", "status", "category", "risk_assessment_no", "due_date"],
            "parameters": ["id.eq", "search", "page", "sort", "ascending", "limit"],
            "order_by": ["id"]
        },
        "post": { "enable_method": true, "columns": ["code*", "status", "category", "risk_assessment_no", "due_date"] },
        "put": { "enable_method": true, "columns": ["status", "category", "risk_assessment_no", "due_date"] },
        "auto_generate": true
    })
}

fn child_entity(table: &str, extra: &[&str]) -> Value {
    let mut columns = vec![
        json!({ "name": "id", "auto_increment": true, "nullable": false, "type_data": "int" }),
        json!({ "name": "capa_id", "nullable": false, "type_data": "int" }),
    ];
    columns.extend(extra.iter().map(|c| json!({ "name": c, "nullable": true, "type_data": "varchar(100)" })));
    let mut writable = vec!["capa_id"];
    writable.extend(extra);
    let mut readable = vec!["id"];
    readable.extend(&writable);
    json!({
        "table": table,
        "primary_key": { "columns": ["id"], "auto_increment": true },
        "columns": columns,
        "get": { "enable_method": true, "columns": readable, "parameters": ["capa_id.eq", "page", "limit"], "order_by": ["id"] },
        "post": { "enable_method": true, "columns": writable },
        "put": { "enable_method": true, "columns": writable },
        "auto_generate": true
    })
}

/// Same guards, but one names a table and one a column that do not exist.
fn broken() -> Value {
    let mut e = child_entity("tg_broken", &["status"]);
    e["get"]["enable_method"] = json!(false);
    e["state_machine"] = json!({
        "field": "status",
        "transitions": [{ "from": "A", "to": "B", "guard": [
            { "sql": "SELECT COUNT(*) > 0 FROM tg_no_such_table WHERE id = {record.id}", "message": "x" },
            { "sql": "SELECT COUNT(*) > 0 FROM tg_capas WHERE no_such_column = {record.id}", "message": "x" },
            { "sql": "SELECT COUNT(*) > FROM tg_capas", "message": "x" },
            { "sql": "SELECT COUNT(*) > 0 FROM tg_capas WHERE id = {record.id}", "message": "valid" }
        ]}]
    });
    e
}

async fn start_server() -> Server {
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let dir = std::env::temp_dir().join(format!("flx-tguard-{}-{}", std::process::id(), port));
    let cfg = dir.join("config").join("entity");
    for d in [&cfg, &dir.join("static"), &dir.join("seed")] {
        std::fs::create_dir_all(d).unwrap();
    }
    std::fs::write(
        dir.join("config").join("routes.json"),
        r#"{"routes":["capas","tg_capa_actions","tg_capa_events","broken"],"route_publics":[]}"#,
    )
    .unwrap();
    for (route, entity) in [
        ("capas", capas()),
        ("tg_capa_actions", child_entity("tg_capa_actions", &["action_type", "status", "extrapolation_scope"])),
        ("tg_capa_events", child_entity("tg_capa_events", &[])),
        ("broken", broken()),
    ] {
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
        .env("SECRET_KEY", "transition-guard-test-secret-0123456789")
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
    async fn send(&self, method: reqwest::Method, path: &str, body: Value) -> (u16, Value) {
        let mut req = self.http.request(method, format!("{}{}", self.base, path));
        if !body.is_null() {
            req = req.json(&body);
        }
        let r = req.send().await.unwrap();
        let status = r.status().as_u16();
        (status, r.json().await.unwrap_or(Value::Null))
    }
    async fn get(&self, path: &str) -> (u16, Value) {
        self.send(reqwest::Method::GET, path, Value::Null).await
    }
    async fn patch(&self, id: i64, body: Value) -> (u16, Value) {
        self.send(reqwest::Method::PATCH, &format!("/capas/{}", id), body).await
    }
    async fn create(&self, body: Value) -> i64 {
        let (status, v) = self.send(reqwest::Method::POST, "/capas", body).await;
        assert_eq!(status, 200, "create: {}", v);
        v["data"]["id"].as_i64().unwrap()
    }
    async fn status_of(&self, id: i64) -> Value {
        self.get(&format!("/capas?id.eq={}", id)).await.1["data"][0]["status"].clone()
    }
    async fn count(&self, route: &str, capa_id: i64) -> usize {
        let (status, v) = self.get(&format!("/{}?capa_id.eq={}", route, capa_id)).await;
        assert_eq!(status, 200, "{}", v);
        v["data"].as_array().map_or(0, Vec::len)
    }
}

#[tokio::test]
async fn transition_guards_on_patch_scheduler_and_validate() {
    let srv = start_server().await;
    let api = Api { http: reqwest::Client::new(), base: srv.base.clone() };
    let next = "EVALUATION_APPROVAL";

    // 1. Every unmet guard is listed, messages verbatim, in config order.
    let id = api.create(json!({ "code": "CAPA-1", "category": "CRITICAL" })).await;
    let (status, v) = api.patch(id, json!({ "status": next })).await;
    assert_eq!(status, 400, "{}", v);
    assert_eq!(v["message"], format!("{}; {}", MSG_CORRECTIVE, MSG_RISK));

    // 2. Guards belong to the transition: other updates are not checked.
    let (status, v) = api.patch(id, json!({ "due_date": "2027-01-31" })).await;
    assert_eq!(status, 200, "{}", v);

    // 3. Rejection rolls back the record, the children sent with it and the triggers.
    let bad_child = json!([{ "action_type": "PREVENTIVE", "status": "OPEN" }]);
    let (status, v) = api
        .patch(id, json!({ "status": next, "risk_assessment_no": "RA-1", "actions": bad_child }))
        .await;
    assert_eq!(status, 400, "{}", v);
    assert_eq!(v["message"], format!("{}; {}", MSG_CORRECTIVE, MSG_SCOPE), "patched risk_assessment_no satisfies rule 3");
    assert_eq!(api.status_of(id).await, "ACTION_PLANNING");
    assert_eq!(api.count("tg_capa_actions", id).await, 0);
    assert_eq!(api.count("tg_capa_events", id).await, 0);

    // 4. Children and status in one request are checked against the new children.
    let children = json!([
        { "action_type": "CORRECTIVE", "status": "OPEN" },
        { "action_type": "PREVENTIVE", "status": "VERIFIED", "extrapolation_scope": "Line 2" }
    ]);
    let (status, v) = api
        .patch(id, json!({ "status": next, "risk_assessment_no": "RA-1", "actions": children }))
        .await;
    assert_eq!(status, 200, "{}", v);
    assert_eq!(api.status_of(id).await, next);
    assert_eq!(api.count("tg_capa_events", id).await, 1);

    // 5. All record columns NULL: the guard is evaluated, not a type error.
    let plain = api.create(json!({ "code": "CAPA-2" })).await;
    let (status, v) = api.patch(plain, json!({ "status": next })).await;
    assert_eq!(status, 400, "{}", v);
    assert_eq!(v["message"], MSG_CORRECTIVE);

    // 6. The scheduler obeys the same guards.
    let run = || api.send(reqwest::Method::POST, "/admin/schedules/tg_close/run", Value::Null);
    let (_, v) = run().await;
    assert!(v.to_string().contains(MSG_ACTIONS_OPEN), "{}", v);
    assert_eq!(api.status_of(id).await, next);
    let (_, rows) = api.get(&format!("/tg_capa_actions?capa_id.eq={}", id)).await;
    for row in rows["data"].as_array().unwrap() {
        let path = format!("/tg_capa_actions/{}", row["id"]);
        let (status, v) = api.send(reqwest::Method::PATCH, &path, json!({ "status": "VERIFIED" })).await;
        assert_eq!(status, 200, "{}", v);
    }
    let (status, v) = run().await;
    assert_eq!(status, 200, "{}", v);
    assert_eq!(api.status_of(id).await, "CLOSED");

    // 7. /validate compiles the SQL on the database.
    let (_, v) = api.get("/validate/capas").await;
    assert!(!v.to_string().contains("guard["), "valid guards must pass: {}", v);
    let (status, v) = api.get("/validate/broken").await;
    assert_eq!(status, 400, "{}", v);
    let errors = v["data"]["errors"].to_string();
    for i in 0..3 {
        assert!(errors.contains(&format!("transitions[0].guard[{}].sql", i)), "guard[{}]: {}", i, errors);
    }
    assert!(errors.contains("tg_no_such_table") && errors.contains("no_such_column"), "{}", errors);
    assert!(!errors.contains("guard[3]"), "{}", errors);
}

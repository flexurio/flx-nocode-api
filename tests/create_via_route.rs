//! End-to-end tests for the `create_via_route` trigger action: a deviation (quality event) asks for
//! a CAPA, which must be created atomically by the POST pipeline of `plant_capas` (draft number from
//! the shared counter, `state_machine.initial`, `details[]`, `on_create` triggers, `validate_data`,
//! audit trail) with its number written back to the event.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::{Value, json};

const TEST_SECRET: &str = "cpob-sm-record-guards-test-secret-0123456789abcdef";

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

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn mint_token(id: &str, name: &str, role: &str, custom: &str) -> String {
    let now = chrono::Utc::now().timestamp() as usize;
    let claims = flx_nocode_api::auth::Claims {
        id: id.to_string(),
        nm: name.to_string(),
        exp: now + 3600,
        at: now,
        rl: role.to_string(),
        cs: custom.to_string(),
        jti: Some(format!("jti-{}-{}", id, now)),
        typ: None,
    };
    encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(TEST_SECRET.as_bytes()),
    )
    .unwrap()
}

fn columns(own: Value) -> Value {
    let mut cols = own.as_array().unwrap().clone();
    cols.extend([
        json!({ "name": "created_at", "nullable": true, "type_data": "timestamp", "default_value": "CURRENT_TIMESTAMP" }),
        json!({ "name": "created_by_id", "nullable": true, "type_data": "int" }),
        json!({ "name": "updated_at", "nullable": true, "type_data": "timestamp" }),
        json!({ "name": "updated_by_id", "nullable": true, "type_data": "int" }),
    ]);
    Value::Array(cols)
}

fn text(name: &str, nullable: bool) -> Value {
    json!({ "name": name, "nullable": nullable, "type_data": "varchar(120)" })
}

fn capa_request(name: &str, to: &str, as_caller: bool) -> Value {
    json!({
        "name": name,
        "event": "on_status_change",
        "condition": { "field": "status", "from": "INVESTIGATION", "to": to },
        "actions": [
            {
                "type": "create_via_route",
                "route": "plant_capas",
                "as_caller": as_caller,
                "body": {
                    "site_id": "{parent.site_id}",
                    "problem": "{parent.problem}",
                    "location": "{parent.location}",
                    "note": "From {parent.id}",
                    "sources": [{ "source_type": "DEVIATION_MANAGEMENT", "source_record_no": "{parent.id}" }]
                },
                "as": "capa",
                "then_set_parent": { "capa_no": "{capa.id}" }
            },
            // Following actions see the created record and the written-back parent column.
            {
                "type": "insert",
                "target_table": "plant_capa_sources",
                "fields": {
                    "capa_id": "{capa.id}",
                    "source_type": "FOLLOW_UP {capa.status} {capa.prepared_by}",
                    "source_record_no": "{parent.capa_no}"
                }
            }
        ]
    })
}

fn entities() -> Vec<(&'static str, Value)> {
    vec![
        ("plant_quality_events", json!({
            "table": "plant_quality_events",
            "primary_key": { "columns": ["id"] },
            "columns": columns(json!([
                text("id", false), text("status", false), text("problem", true), text("location", true),
                { "name": "site_id", "nullable": true, "type_data": "int" }, text("capa_no", true)
            ])),
            "state_machine": { "field": "status", "initial": "INVESTIGATION", "transitions": [
                { "from": "INVESTIGATION", "to": "CAPA_REQUESTED" },
                { "from": "INVESTIGATION", "to": "CAPA_AS_CALLER" }
            ]},
            "action_triggers": [
                capa_request("minta_capa", "CAPA_REQUESTED", false),
                capa_request("minta_capa_as_caller", "CAPA_AS_CALLER", true)
            ],
            "audit_trail": { "enabled": true },
            "redis": { "keys": [], "ttl": 60 },
            "get": { "enable_method": true, "columns": ["id", "status", "problem", "site_id", "capa_no"], "parameters": ["id.eq"], "order_by": ["id"] },
            "post": { "enable_method": true, "columns": ["id*", "status", "problem", "location", "site_id"] },
            "put": { "enable_method": true, "columns": ["status", "problem"] },
            "auto_generate": true
        })),
        ("plant_capas", json!({
            "table": "plant_capas",
            "primary_key": { "columns": ["id"] },
            "columns": columns(json!([
                { "name": "id", "nullable": false, "type_data": "varchar(40)", "function": "DRAF-{YYYY}-{0000ID}" },
                text("status", false), text("problem", false), text("location", true), text("note", true),
                { "name": "site_id", "nullable": true, "type_data": "int" }, text("prepared_by", true)
            ])),
            "details": [{ "field": "sources", "target_table": "plant_capa_sources", "foreign_key_column": "capa_id" }],
            "state_machine": { "field": "status", "initial": "DRAFT", "transitions": [{ "from": "DRAFT", "to": "OPEN" }] },
            "action_triggers": [{
                "name": "cap_pembuat",
                "event": "on_create",
                "actions": [{ "type": "update", "target_table": "plant_capas", "filter": { "id": "{parent.id}" }, "set": { "prepared_by": "{user.custom}" } }]
            }],
            "audit_trail": { "enabled": true },
            "redis": { "keys": [], "ttl": 60 },
            "get": { "enable_method": true, "columns": ["id", "status", "problem", "location", "note", "site_id", "prepared_by", "created_by_id"], "parameters": ["id.eq"], "order_by": ["id"] },
            "post": {
                "enable_method": true,
                "columns": ["status", "problem*", "location", "note", "site_id"],
                "validate_data": "SQL: SELECT CASE WHEN {request.problem} = 'REJECT' THEN 0 ELSE 1 END AS valid"
            },
            "put": { "enable_method": true, "columns": ["status"] },
            "auto_generate": true
        })),
        ("plant_capa_sources", json!({
            "table": "plant_capa_sources",
            "primary_key": { "columns": ["id"], "auto_increment": true },
            "columns": columns(json!([
                { "name": "id", "auto_increment": true, "nullable": false, "type_data": "int" },
                text("capa_id", false), text("source_type", false), text("source_record_no", true)
            ])),
            "redis": { "keys": [], "ttl": 60 },
            "get": { "enable_method": true, "columns": ["id", "capa_id", "source_type", "source_record_no"], "parameters": ["capa_id.eq"], "order_by": ["id"] },
            "post": { "enable_method": true, "columns": ["capa_id", "source_type*", "source_record_no"] },
            "auto_generate": true
        })),
        // Creates itself on create: must be stopped, not recurse forever.
        ("loopers", json!({
            "table": "loopers",
            "primary_key": { "columns": ["id"], "auto_increment": true },
            "columns": columns(json!([
                { "name": "id", "auto_increment": true, "nullable": false, "type_data": "int" }, text("name", false)
            ])),
            "action_triggers": [{
                "name": "again",
                "event": "on_create",
                "actions": [{ "type": "create_via_route", "route": "loopers", "body": { "name": "{parent.name}" } }]
            }],
            "redis": { "keys": [], "ttl": 60 },
            "get": { "enable_method": true, "columns": ["id", "name"], "parameters": ["id.eq"], "order_by": ["id"] },
            "post": { "enable_method": true, "columns": ["name*"] },
            "auto_generate": true
        })),
    ]
}

/// `qa` may create CAPAs directly, `staff` may only work on quality events.
fn rules_json() -> String {
    let allow = |method: &str, roles: &[&str]| {
        json!({ "method": method, "permission_id": method, "if": { "or":
            roles.iter().map(|r| json!({ "eq": ["$user.role", r] })).collect::<Vec<_>>() } })
    };
    let all = ["admin", "staff", "qa"];
    let rule = |path: &str, allows: Vec<Value>| json!({ "match": path, "allows": allows });
    json!({
        "role": all,
        "rule": [
            rule("/plant_quality_events", vec![allow("GET", &all), allow("POST", &all)]),
            rule("/plant_quality_events/{id}", vec![allow("PATCH", &all)]),
            rule("/plant_capas", vec![allow("GET", &all), allow("POST", &["qa"])]),
            rule("/plant_capa_sources", vec![allow("GET", &all)]),
            rule("/loopers", vec![allow("GET", &all), allow("POST", &all)])
        ]
    })
    .to_string()
}

async fn start_server() -> Server {
    let port = free_port();
    let dir = std::env::temp_dir().join(format!("flx-create-via-route-{}-{}", std::process::id(), port));
    let cfg = dir.join("config").join("entity");
    std::fs::create_dir_all(&cfg).unwrap();
    std::fs::create_dir_all(dir.join("static")).unwrap();
    std::fs::create_dir_all(dir.join("seed")).unwrap();

    let routes_json = json!({
        "routes": ["flx_users", "flx_roles", "plant_quality_events", "plant_capas", "plant_capa_sources", "loopers"],
        "route_publics": []
    });
    std::fs::write(
        dir.join("config").join("routes.json"),
        serde_json::to_string_pretty(&routes_json).unwrap(),
    )
    .unwrap();
    std::fs::write(dir.join("config").join("rules.json"), rules_json()).unwrap();
    for (route, schema) in entities() {
        std::fs::write(cfg.join(format!("{}.json", route)), schema.to_string()).unwrap();
    }

    let db_path = dir.join("test.db");
    let log_path = dir.join("server.log");
    let log_file = std::fs::File::create(&log_path).unwrap();
    let log_err = log_file.try_clone().unwrap();

    let bin = env!("CARGO_BIN_EXE_flx-nocode-api");
    let child = Command::new(bin)
        .current_dir(&dir)
        .env("DB_TYPE", "sqlite")
        .env("SQLITE_URL", format!("sqlite://{}", db_path.display()))
        .env("LOC_CONFIG", dir.join("config"))
        .env("LOC_STATIC", dir.join("static"))
        .env("LOC_SEED", dir.join("seed"))
        .env("LOC_AUDIT", dir.join("audit.log"))
        .env("SECRET_KEY", TEST_SECRET)
        .env("ENCRYPT_KEY", "0123456789abcdef0123456789abcdef")
        .env("PORT", port.to_string())
        .env("HOST", "127.0.0.1")
        .env("REQUIRE_AUTH", "true")
        .env("ADMIN_ROLES", "admin")
        .env("RATE_LIMIT_ALL_PER_SEC", "0")
        .env("OUTBOX_ENABLED", "false")
        .env("SCHEDULER_ENABLED", "false")
        .env("DEBUG", "false")
        .env("LOGGING", "false")
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err))
        .spawn()
        .expect("spawn flx-nocode-api");

    let base = format!("http://127.0.0.1:{}", port);
    let srv = Server {
        child,
        base: base.clone(),
        log_path: log_path.clone(),
    };
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if let Ok(r) = client.get(format!("{}/livez", base)).send().await
            && r.status().is_success()
        {
            return srv;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let log = std::fs::read_to_string(&log_path).unwrap_or_default();
    panic!("server did not start in time:\n{}", log);
}


struct Api {
    base: String,
    client: reqwest::Client,
}

impl Api {
    async fn list(&self, token: &str, path: &str) -> Vec<Value> {
        let r = self.client.get(format!("{}{}", self.base, path)).bearer_auth(token).send().await.unwrap();
        assert_eq!(r.status(), 200, "GET {}", path);
        let v: Value = r.json().await.unwrap();
        v["data"].as_array().cloned().unwrap_or_default()
    }

    async fn post(&self, token: &str, route: &str, body: Value) -> (u16, Value) {
        let r = self.client.post(format!("{}/{}", self.base, route)).bearer_auth(token).json(&body).send().await.unwrap();
        (r.status().as_u16(), r.json().await.unwrap())
    }

    async fn new_event(&self, token: &str, id: &str, problem: Value) {
        let body = json!({ "id": id, "problem": problem, "location": "Line 3", "site_id": 7 });
        let (status, v) = self.post(token, "plant_quality_events", body).await;
        assert_eq!(status, 200, "{}", v);
    }

    async fn transition(&self, token: &str, id: &str, to: &str) -> (u16, Value) {
        let r = self
            .client
            .patch(format!("{}/plant_quality_events/{}", self.base, id))
            .bearer_auth(token)
            .header("X-Request-Id", format!("req-{}", id))
            .header("X-Change-Reason", "Deviation needs CAPA")
            .json(&json!({ "status": to }))
            .send()
            .await
            .unwrap();
        (r.status().as_u16(), r.json().await.unwrap())
    }
}

#[tokio::test]
async fn trigger_creates_capa_through_its_post_pipeline() {
    let srv = start_server().await;
    let api = Api { base: srv.base.clone(), client: reqwest::Client::new() };
    let staff = mint_token("101", "Staff", "staff", "00123");
    let qa = mint_token("201", "QA", "qa", "00456");
    let admin = mint_token("1", "Admin", "admin", "00001");
    let year = chrono::Utc::now().format("%Y").to_string();
    let draft = |n: u32| format!("DRAF-{}-{:04}", year, n);

    // Draft 1 by POST; the list is now cached.
    let (status, v) = api.post(&qa, "plant_capas", json!({ "problem": "Direct" })).await;
    assert_eq!(status, 200, "{}", v);
    assert_eq!(v["data"]["id"], draft(1));
    assert_eq!(api.list(&qa, "/plant_capas").await.len(), 1);
    assert!(api.list(&qa, "/plant_capa_sources").await.is_empty());

    // ── Happy path: `staff` has no POST right on /plant_capas, the step is the server's ──
    api.new_event(&staff, "EV-1", json!("Torn seal")).await;
    let (status, v) = api.transition(&staff, "EV-1", "CAPA_REQUESTED").await;
    assert_eq!(status, 200, "{}", v);
    assert_eq!(v["data"]["capa_no"], draft(2), "write-back is in the response: {}", v);
    assert_eq!(api.list(&staff, "/plant_quality_events?id.eq=EV-1").await[0]["capa_no"], draft(2));

    let capas = api.list(&staff, "/plant_capas").await;
    assert_eq!(capas.len(), 2, "cached list must be invalidated: {:?}", capas);
    let capa = &capas[1];
    assert_eq!(capa["id"], draft(2), "same counter as POST");
    assert_eq!(capa["status"], "DRAFT", "state_machine.initial");
    assert_eq!(capa["prepared_by"], "00123", "on_create trigger");
    assert_eq!(capa["created_by_id"], 101);
    assert_eq!(capa["site_id"], 7);
    assert_eq!(capa["problem"], "Torn seal");
    assert_eq!(capa["note"], "From EV-1");

    let sources = api.list(&staff, "/plant_capa_sources").await;
    assert_eq!(sources.len(), 2, "{:?}", sources);
    assert_eq!(sources[0]["capa_id"], draft(2));
    assert_eq!(sources[0]["source_type"], "DEVIATION_MANAGEMENT");
    assert_eq!(sources[0]["source_record_no"], "EV-1");
    assert_eq!(sources[1]["source_type"], "FOLLOW_UP DRAFT 00123");
    assert_eq!(sources[1]["source_record_no"], draft(2));

    // ── Audit trail: both documents, same request and actor ──
    let audit = api.list(&admin, "/audit_trail?request_id.eq=req-EV-1&limit=200").await;
    let find = |entity: &str, action: &str, column: &str| {
        audit.iter().find(|r| r["entity"] == entity && r["action"] == action && r["column_name"] == column)
    };
    let row = find("plant_capas", "TRIGGER_CREATE", "problem").unwrap_or_else(|| panic!("{:?}", audit));
    assert_eq!(row["record_id"], draft(2));
    assert_eq!(row["actor_id"], "101");
    assert_eq!(row["reason"], "Deviation needs CAPA [trigger:minta_capa]");
    let row = find("plant_quality_events", "TRIGGER_UPDATE", "capa_no").unwrap_or_else(|| panic!("{:?}", audit));
    assert_eq!(row["new_value"], draft(2));
    assert_eq!(audit.iter().filter(|r| r["column_name"] == "capa_no").count(), 1, "audited once");

    // ── Failures in the target route roll back the parent transition ──
    for (id, problem, message) in [
        ("EV-2", Value::Null, "Missing required field: problem"),
        ("EV-3", json!("REJECT"), "Validation data from table is not valid"),
    ] {
        api.new_event(&staff, id, problem).await;
        let (status, v) = api.transition(&staff, id, "CAPA_REQUESTED").await;
        assert!(status >= 400, "{} {}", status, v);
        assert!(v["message"].as_str().unwrap().contains(message), "{}", v);
        let event = &api.list(&staff, &format!("/plant_quality_events?id.eq={}", id)).await[0];
        assert_eq!(event["status"], "INVESTIGATION", "{}", event);
        assert!(event["capa_no"].is_null(), "{}", event);
    }

    // ── as_caller: rules.json of POST /plant_capas applies ──
    api.new_event(&staff, "EV-4", json!("Leak")).await;
    let (status, v) = api.transition(&staff, "EV-4", "CAPA_AS_CALLER").await;
    assert_eq!(status, 403, "{}", v);
    assert_eq!(api.list(&staff, "/plant_quality_events?id.eq=EV-4").await[0]["status"], "INVESTIGATION");
    assert_eq!(api.list(&staff, "/plant_capas").await.len(), 2, "nothing left behind by the failures");
    let (status, v) = api.transition(&qa, "EV-4", "CAPA_AS_CALLER").await;
    assert_eq!(status, 200, "{}", v);
    assert_eq!(v["data"]["capa_no"], draft(3), "rolled back creates leave no gap");

    // ── POST continues the same numbering ──
    let (_, v) = api.post(&qa, "plant_capas", json!({ "problem": "Direct again" })).await;
    assert_eq!(v["data"]["id"], draft(4));

    // ── A trigger loop is cut off and rolled back ──
    let (status, v) = api.post(&staff, "loopers", json!({ "name": "x" })).await;
    assert!(status >= 400, "{}", v);
    assert!(v["message"].as_str().unwrap().contains("nested creates"), "{}", v);
    assert!(api.list(&staff, "/loopers").await.is_empty());
}

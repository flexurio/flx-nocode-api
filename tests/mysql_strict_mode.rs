//! End-to-end regression tests for MySQL strict mode (DECIMAL reads, absent detail keys,
//! datetimes and NULLs copied by `action_triggers`). SQLite accepts all of these, so the
//! test needs a live MySQL and is skipped unless its URL is set:
//!   FLX_TEST_MYSQL_URL=mysql://user:pass@host:3306/db

use serde_json::{Value, json};
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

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

const PARENT: &str = "flx_strict_parent";
const CHILD: &str = "flx_strict_child";
const PARENT_UPSERT: &str = "flx_strict_parent_up";
const CHILD_UPSERT: &str = "flx_strict_child_up";
const EVENT: &str = "flx_strict_event";
const LOG: &str = "flx_strict_log";

fn entity(table: &str, columns: serde_json::Value, extra: serde_json::Value) -> serde_json::Value {
    let mut cols = vec![json!({ "name": "id", "auto_increment": true, "nullable": false, "type_data": "int" })];
    cols.extend(columns.as_array().unwrap().iter().cloned());
    let names: Vec<_> = cols.iter().map(|c| c["name"].clone()).collect();
    let writable: Vec<_> = names[1..].to_vec();
    let mut e = json!({
        "table": table,
        "primary_key": { "columns": ["id"], "auto_increment": true },
        "columns": cols,
        "redis": { "keys": [], "ttl": 3600 },
        "get": { "enable_method": true, "columns": names, "parameters": ["id.eq"], "order_by": ["id"] },
        "post": { "enable_method": true, "columns": writable },
        "put": { "enable_method": true, "columns": writable },
        "del": { "enable_method": true, "type_delete": "hard" },
        "auto_generate": true
    });
    for (k, v) in extra.as_object().unwrap() {
        e[k] = v.clone();
    }
    e
}

async fn start_server(mysql_url: &str) -> Server {
    let port = free_port();
    let dir = std::env::temp_dir().join(format!("flx-mysql-strict-{}-{}", std::process::id(), port));
    let cfg = dir.join("config").join("entity");
    for d in [&cfg, &dir.join("static"), &dir.join("seed")] {
        std::fs::create_dir_all(d).unwrap();
    }

    let child_columns = json!([
        { "name": "parent_id", "nullable": false, "type_data": "int" },
        { "name": "title", "nullable": false, "type_data": "varchar(100)" },
        { "name": "note", "nullable": true, "type_data": "varchar(100)" },
        { "name": "executed_at", "nullable": true, "type_data": "datetime" },
        { "name": "due_on", "nullable": true, "type_data": "date" }
    ]);
    let child = entity(CHILD, child_columns.clone(), json!({}));
    let child_upsert = entity(CHILD_UPSERT, child_columns, json!({}));
    let parent_upsert = entity(
        PARENT_UPSERT,
        json!([{ "name": "event_id", "nullable": false, "type_data": "int" }]),
        json!({ "details": [{
            "field": "actions", "target_table": CHILD_UPSERT,
            "foreign_key_column": "parent_id", "update_strategy": "upsert"
        }] }),
    );
    let event = entity(
        EVENT,
        json!([
            { "name": "due_at", "nullable": true, "type_data": "datetime" },
            { "name": "amount", "nullable": true, "type_data": "decimal(15,4)" }
        ]),
        json!({}),
    );
    let log = entity(
        LOG,
        json!([
            { "name": "parent_id", "nullable": true, "type_data": "int" },
            { "name": "due_at", "nullable": true, "type_data": "datetime" },
            { "name": "amount", "nullable": true, "type_data": "decimal(15,4)" },
            { "name": "note", "nullable": false, "type_data": "varchar(100)" }
        ]),
        json!({}),
    );
    let parent = entity(
        PARENT,
        json!([
            { "name": "event_id", "nullable": false, "type_data": "int" },
            { "name": "new_due_at", "nullable": true, "type_data": "datetime" },
            { "name": "amount", "nullable": true, "type_data": "decimal(15,4)" },
            { "name": "note", "nullable": true, "type_data": "varchar(100)" }
        ]),
        json!({
            "details": [{
                "field": "actions", "target_table": CHILD,
                "foreign_key_column": "parent_id", "update_strategy": "append"
            }],
            "action_triggers": [{
                "name": "copy_due", "event": "on_update",
                "actions": [
                    { "type": "update", "target_table": EVENT,
                      "filter": { "id": "{parent.event_id}" },
                      "set": { "due_at": "{parent.new_due_at}" } },
                    { "type": "insert", "target_table": LOG,
                      "fields": { "parent_id": "{parent.id}", "due_at": "{parent.new_due_at}",
                                  "amount": "{parent.amount}", "note": "{parent.note}" } }
                ]
            }]
        }),
    );
    for (name, e) in [(CHILD, child), (EVENT, event), (LOG, log), (PARENT, parent), (CHILD_UPSERT, child_upsert), (PARENT_UPSERT, parent_upsert)] {
        std::fs::write(cfg.join(format!("{name}.json")), e.to_string()).unwrap();
    }
    let routes = json!({ "routes": [PARENT, CHILD, EVENT, LOG, PARENT_UPSERT, CHILD_UPSERT], "route_publics": [] });
    std::fs::write(dir.join("config").join("routes.json"), routes.to_string()).unwrap();

    std::fs::write(
        dir.join(".env"),
        format!(
            "DB_TYPE=mysql\nMYSQL_URL={mysql_url}\nSECRET_KEY=e2e-secret-key-not-for-prod\n\
             ENCRYPT_KEY=0123456789abcdef0123456789abcdef\nPORT={port}\nREQUIRE_AUTH=false\n\
             ACTIX_WORKERS=2\nCONFIG_LINT=warn\nDEBUG=false\nLOGGING=false\n\
             LOC_CONFIG={d}/config\nLOC_STATIC={d}/static\nLOC_SEED={d}/seed\nLOC_AUDIT={d}/audit.log\n\
             RUST_LOG=warn\nMCP_ENABLED=false\nRATE_LIMIT_MUTATE_PER_SEC=1000\nRATE_LIMIT_GET_PER_SEC=1000\n",
            d = dir.display(),
        ),
    )
    .unwrap();

    let log_path = dir.join("server.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_flx-nocode-api"))
        .current_dir(&dir)
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .expect("spawn server binary");
    let mut server = Server { child, base: format!("http://127.0.0.1:{port}"), log_path };

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Ok(Some(status)) = server.child.try_wait() {
            panic!("server exited during boot with {status}");
        }
        if let Ok(r) = reqwest::get(format!("{}/healthz", server.base)).await
            && r.status().is_success()
        {
            return server;
        }
        assert!(Instant::now() < deadline, "server did not become healthy in 60 s");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn drop_tables(pool: &sqlx::MySqlPool) {
    for t in [LOG, CHILD, PARENT, EVENT, CHILD_UPSERT, PARENT_UPSERT] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {t}"))).execute(pool).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_strict_mode_decimal_details_and_triggers() {
    let Some(mysql_url) = std::env::var("FLX_TEST_MYSQL_URL").ok().filter(|v| !v.is_empty()) else {
        eprintln!("skipped: FLX_TEST_MYSQL_URL not set");
        return;
    };
    let pool = sqlx::MySqlPool::connect(&mysql_url).await.expect("connect mysql");
    drop_tables(&pool).await;
    let srv = start_server(&mysql_url).await;
    let c = reqwest::Client::new();
    let url = |p: &str| format!("{}/{}", srv.base, p);
    let send = |req: reqwest::RequestBuilder| async move {
        let r = req.send().await.unwrap();
        let status = r.status();
        let text = r.text().await.unwrap();
        assert!(status.is_success(), "{status}: {text}");
    };
    let rows = |table: &'static str| {
        let req = c.get(url(table));
        async move {
            let v: Value = req.send().await.unwrap().json().await.unwrap();
            v["data"].as_array().unwrap_or_else(|| panic!("no data array: {v}")).clone()
        }
    };

    // Trigger targets are read straight from the database: GET may answer from cache.
    let db = |sql: String| {
        let pool = pool.clone();
        async move {
            let repo = flx_nocode_api::database::mysql::MySqlRepo { pool };
            flx_nocode_api::database::state::DbRepository::query(&repo, &sql).await.unwrap()
        }
    };
    let event_sql = format!("SELECT due_at FROM {EVENT} WHERE id = 1");
    let log_sql = format!("SELECT due_at, amount, note FROM {LOG} ORDER BY id");

    send(c.post(url(EVENT)).json(&json!({ "due_at": "2026-01-01 00:00:00", "amount": 98.79 }))).await;
    send(c.post(url(PARENT_UPSERT)).json(&json!({
        "event_id": 1,
        "actions": [{ "title": "dated", "executed_at": "2026-12-15T08:30:00Z", "due_on": "2026-12-15" }]
    }))).await;
    // POST: absent, null and '' optional detail keys all become NULL.
    send(c.post(url(PARENT)).json(&json!({
        "event_id": 1, "new_due_at": "2026-12-15T00:00:00Z", "amount": 1234.5678,
        "actions": [
            { "title": "absent" },
            { "title": "explicit", "note": null, "executed_at": null, "due_on": null },
            { "title": "empty", "executed_at": "", "due_on": "" }
        ]
    }))).await;

    // DECIMAL reads as a JSON number.
    assert_eq!(rows(EVENT).await[0]["amount"], json!(98.79));
    assert_eq!(rows(PARENT).await[0]["amount"], json!(1234.5678));

    // PATCH append: same rule; the trigger copies the parent's datetime.
    send(c.patch(url(&format!("{PARENT}/1"))).json(&json!({
        "event_id": 1, "actions": [{ "title": "appended" }]
    }))).await;
    let children = rows(CHILD).await;
    assert_eq!(children.len(), 4);
    for ch in &children {
        for col in ["note", "executed_at", "due_on"] {
            assert_eq!(ch[col], Value::Null, "{col} of {ch}");
        }
    }
    assert_eq!(db(event_sql.clone()).await[0]["due_at"], json!("2026-12-15 00:00:00"));
    let log = db(log_sql.clone()).await;
    assert_eq!(log[0]["due_at"], json!("2026-12-15 00:00:00"));
    assert_eq!(log[0]["amount"], json!(1234.5678));
    assert_eq!(log[0]["note"], json!(""), "empty text stays '' (NOT NULL column)");

    // Clearing the parent's values: the trigger must copy NULL, not ''.
    send(c.patch(url(&format!("{PARENT}/1"))).json(&json!({ "new_due_at": null, "amount": null }))).await;
    assert_eq!(db(event_sql.clone()).await[0]["due_at"], Value::Null);
    let log = db(log_sql.clone()).await;
    assert_eq!(log[1]["due_at"], Value::Null);
    assert_eq!(log[1]["amount"], Value::Null);

    // Upsert of an existing detail row: '' clears a date/time column.
    send(c.put(url(&format!("{PARENT_UPSERT}/1"))).json(&json!({
        "event_id": 1, "actions": [{ "id": 1, "title": "cleared", "executed_at": "", "due_on": "" }]
    }))).await;
    let child = db(format!("SELECT title, executed_at, due_on FROM {CHILD_UPSERT} WHERE id = 1")).await;
    assert_eq!(child[0], json!({ "title": "cleared", "executed_at": null, "due_on": null }));

    drop(srv);
    drop_tables(&pool).await;
}

//! More than one process on one database: configuration, schedules, start and stop.

mod common;

use std::time::Duration;

use common::{Spec, TestServer, entity, exec_sql, token};
use serde_json::{Value, json};

/// Ask until `ok` says yes.
async fn until<T>(what: &str, mut ask: impl AsyncFnMut() -> T, ok: impl Fn(&T) -> bool) -> T {
    let start = std::time::Instant::now();
    loop {
        let answer = ask().await;
        if ok(&answer) {
            return answer;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "{what} did not happen");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[actix_web::test]
async fn a_reload_reaches_every_replica() {
    let first = TestServer::start(Spec {
        entities: vec![("rl_item", entity("rl_item", &[("name", "varchar(20)")], json!({})))],
        env: vec![("CONFIG_FOLLOW_SECS", "1".into())],
        ..Default::default()
    })
    .await;
    let second = first.twin(&[]).await;
    let t = token("1", "admin", "A");
    let ready = async |s: &TestServer| s.call("GET", "/readyz", "", None).await.1;
    assert_eq!(ready(&first).await["config_hash"], ready(&second).await["config_hash"]);

    first.write_entity("rl_item", &entity("rl_item", &[("name", "varchar(20)")], json!({ "get": { "columns": ["id"] } })));
    first.ok("POST", "/rl_item", &t, Some(json!({ "name": "x" }))).await;
    first.ok("POST", "/admin/reload", &t, None).await;
    let hash = ready(&first).await["config_hash"].clone();
    until("the reload", async || ready(&second).await["config_hash"].clone(), |h| *h == hash).await;
    assert!(second.ok("GET", "/rl_item", &t, None).await[0].get("name").is_none());

    // A configuration that cannot be used is reported, and the old one stays in service.
    std::fs::write(first.dir.join("config/entity/rl_item.json"), "{").unwrap();
    assert_eq!(first.call("POST", "/admin/reload", &t, None).await.0, 422);
    exec_sql(&first.db, "UPDATE flx_sequences SET seq_value = seq_value + 1 WHERE scope = 'config:changes'").await;
    let state = until("the report", async || ready(&second).await, |r| r["status"] == "degraded").await;
    assert!(state["config_error"].as_str().unwrap().contains("rl_item"), "{state}");
    assert_eq!(second.call("GET", "/rl_item", &t, None).await.0, 200);
}

fn schedule(name: &str, select: &str) -> Value {
    json!({
        "name": name, "cron": "0 * * * *", "catch_up_secs": 7200, "enabled": true, "select": select,
        "actions": [{ "type": "insert", "table": "sc_log", "fields": { "item": "{row.name}" } }]
    })
}

#[actix_web::test]
async fn a_schedule_runs_once_and_is_repeated_when_cut_short() {
    let mut srv = TestServer::start(Spec {
        entities: vec![
            ("sc_item", entity("sc_item", &[("name", "varchar(20)")], json!({}))),
            ("sc_log", entity("sc_log", &[("item", "varchar(20)")], json!({}))),
        ],
        routes_extra: json!({ "schedules": [schedule("copy", "SELECT id, name FROM sc_item"), schedule("broken", "SELECT id, name FROM sc_nowhere")] }),
        env: vec![("SCHEDULER_TICK_SECS", "1".into())],
        ..Default::default()
    })
    .await;
    let t = token("1", "admin", "A");
    for name in ["a", "b"] {
        srv.ok("POST", "/sc_item", &t, Some(json!({ "name": name }))).await;
    }
    // The slot of this hour is due as soon as the scheduler runs.
    exec_sql(&srv.db, "DELETE FROM flx_sequences WHERE scope LIKE 'sched:%'").await;
    srv.set_env("SCHEDULER_ENABLED", "true");
    srv.restart().await;
    let twin = srv.twin(&[]).await;
    let runs = async |srv: &TestServer, name: &str| srv.ok("GET", &format!("/admin/schedules/{name}/runs"), &t, None).await;
    let done = |r: &Value| r[0]["status"] == "ok";
    let first = until("the run", async || runs(&srv, "copy").await, done).await;
    assert_eq!((first[0]["matched"].clone(), first[0]["succeeded"].clone(), first[0]["started_by"].clone()), (json!(2), json!(2), json!("cron")));
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(runs(&twin, "copy").await.as_array().unwrap().len(), 1, "one replica runs it");

    let broken = until("the failure", async || runs(&srv, "broken").await, |r| r[0]["status"] == "failed").await;
    assert!(!broken[0]["error"].as_str().unwrap().is_empty());
    let list = srv.ok("GET", "/admin/schedules", &t, None).await;
    assert!(list.as_array().unwrap().iter().any(|s| s["name"] == "broken" && s["last_run"]["status"] == "failed"), "{list}");

    // As if the process had died after its last row, before the slot counted as done.
    drop(twin);
    exec_sql(&srv.db, "UPDATE flx_sequences SET seq_value = 0 WHERE scope LIKE 'sched:%:copy'").await;
    exec_sql(&srv.db, "UPDATE flx_schedule_runs SET status = 'running' WHERE schedule = 'copy'").await;
    srv.ok("POST", "/sc_item", &t, Some(json!({ "name": "c" }))).await;
    srv.restart().await;
    let again = until("the repetition", async || runs(&srv, "copy").await, |r| r.as_array().unwrap().len() == 2 && done(r)).await;
    assert_eq!((again[0]["succeeded"].clone(), again[0]["skipped"].clone(), again[1]["status"].clone()), (json!(1), json!(2), json!("interrupted")));
    let mut items: Vec<String> = srv.ok("GET", "/sc_log", &t, None).await.as_array().unwrap().iter().map(|r| r["item"].as_str().unwrap().into()).collect();
    items.sort();
    assert_eq!(items, ["a", "b", "c"]);
}

#[actix_web::test]
async fn a_replica_leaves_before_it_stops() {
    let mut srv = TestServer::start(Spec {
        entities: vec![("st_item", entity("st_item", &[("name", "varchar(20)")], json!({})))],
        env: vec![("SHUTDOWN_DELAY_SECS", "2".into())],
        ..Default::default()
    })
    .await;
    let t = token("1", "admin", "A");
    srv.terminate();
    let (code, state) = until("the refusal", async || srv.call("GET", "/readyz", "", None).await, |r| r.0 == 503).await;
    assert_eq!((code, &state["status"]), (503, &json!("stopping")), "{state}");
    // Still at work for those who have not noticed yet.
    assert_eq!(srv.call("GET", "/livez", "", None).await.0, 200);
    srv.ok("POST", "/st_item", &t, Some(json!({ "name": "late" }))).await;
    assert_eq!(srv.exit_code(15).await, Some(0));
}

#[actix_web::test]
async fn a_start_that_cannot_work_fails() {
    let start = async |spec: Spec| TestServer::try_start(spec).await.err().expect("the server started");
    assert!(start(Spec { rules: json!({ "role": [], "rule": [] }), ..Default::default() }).await.contains("no routes"));
    let item = || vec![("bz_item", entity("bz_item", &[("name", "varchar(20)")], json!({})))];
    let env = vec![("BUSINESS_TIMEZONE", "Mars/Olympus".to_string())];
    assert!(start(Spec { entities: item(), env, ..Default::default() }).await.contains("BUSINESS_TIMEZONE"));
}

#[actix_web::test]
async fn document_numbers_follow_the_business_day() {
    let mut doc = entity("bd_doc", &[("no", "varchar(40)"), ("day", "date")], json!({}));
    doc["columns"][1]["function"] = json!("000ID/%Y/%m/%d");
    doc["columns"][2]["compute"] = json!("today()");
    // Zones 25 hours apart never share a date.
    for (zone, hours) in [("+14:00", 14), ("-11:00", -11)] {
        let srv = TestServer::start(Spec {
            entities: vec![("bd_doc", doc.clone())],
            env: vec![("BUSINESS_TIMEZONE", zone.into())],
            ..Default::default()
        })
        .await;
        let day = || (chrono::Utc::now() + chrono::Duration::hours(hours)).date_naive();
        let before = day();
        let made = srv.ok("POST", "/bd_doc", &token("1", "admin", "A"), Some(json!({}))).await;
        if before != day() {
            continue; // midnight in between
        }
        assert_eq!(made["no"], json!(format!("001/{}", before.format("%Y/%m/%d"))), "{made}");
        assert!(made["day"].as_str().unwrap().starts_with(&before.to_string()), "{made}");
    }
}

#[actix_web::test]
async fn a_table_behind_its_entity_stops_a_strict_start() {
    let mut srv = TestServer::start(Spec {
        entities: vec![("dr_item", entity("dr_item", &[("name", "varchar(20)")], json!({})))],
        ..Default::default()
    })
    .await;
    srv.write_entity("dr_item", &entity("dr_item", &[("name", "varchar(20)"), ("extra", "varchar(20)")], json!({})));
    srv.set_env("SCHEMA_DRIFT", "strict");
    let log = srv.try_restart().await.expect_err("the server started");
    assert!(log.contains("extra") && log.contains("migrate --plan"), "{log}");
    srv.set_env("SCHEMA_DRIFT", "warn");
    srv.restart().await;
}

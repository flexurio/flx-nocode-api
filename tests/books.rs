//! What accountants and auditors rely on: closed periods, and an audit trail nobody can rewrite.

mod common;

use std::time::Duration;

use common::{Spec, TestServer, admin_rules, entity, exec_sql, token};
use serde_json::{Value, json};

async fn books() -> (TestServer, String) {
    let lock = json!({
        "date": "posted", "table": "pl_period", "from": "first_day", "to": "last_day",
        "closed_when": { "status": "CLOSED" }, "match": { "company_id": "company_id" }, "except_columns": ["paid"]
    });
    let journal = entity(
        "pl_journal",
        &[("company_id", "int"), ("posted", "date"), ("note", "varchar(40)"), ("paid", "int")],
        json!({ "period_lock": lock, "details": [{ "field": "lines", "target_table": "pl_line", "foreign_key_column": "journal_id" }] }),
    );
    let sale = entity(
        "pl_sale",
        &[("posted", "date"), ("pays", "int")],
        json!({ "action_triggers": [
            { "name": "book", "event": "on_create", "actions": [
                { "type": "insert", "target_table": "pl_journal", "fields": { "company_id": 1, "posted": "{parent.posted}", "note": "sale" }, "condition": { "field": "pays", "equals": 0 } }
            ] },
            { "name": "touch", "event": "on_update", "actions": [
                { "type": "update", "target_table": "pl_journal", "filter": { "id": "{parent.pays}" }, "set": { "paid": 1 } }
            ] },
            { "name": "rewrite", "event": "on_delete", "actions": [
                { "type": "update", "target_table": "pl_journal", "filter": { "id": "{parent.pays}" }, "set": { "note": "changed" } }
            ] }
        ] }),
    );
    let mut rules = admin_rules(&["pl_period", "pl_journal", "pl_line", "pl_sale"]);
    let allows = rules["rule"][0]["allows"].clone();
    rules["rule"].as_array_mut().unwrap().push(json!({ "match": "/pl_journal/{id}/restore", "allows": allows }));
    let srv = TestServer::start(Spec {
        rules,
        entities: vec![
            ("pl_period", entity("pl_period", &[("company_id", "int"), ("first_day", "date"), ("last_day", "date"), ("status", "varchar(10)")], json!({}))),
            ("pl_journal", journal),
            ("pl_line", entity("pl_line", &[("journal_id", "int"), ("amount", "decimal(12,2)")], json!({}))),
            ("pl_sale", sale),
        ],
        routes_extra: {
            let schedule = |name: &str, action: Value| json!({
                "name": name, "cron": "0 0 1 1 *", "catch_up_secs": 0, "enabled": true, "actions": [action],
                "select": "SELECT id FROM pl_journal WHERE posted = '2026-01-31' AND deleted_at IS NULL"
            });
            json!({ "schedules": [
                schedule("rewrite", json!({ "type": "update", "table": "pl_journal", "where": { "id": "{row.id}" }, "set": { "note": "z" } })),
                schedule("settle", json!({ "type": "update", "table": "pl_journal", "where": { "id": "{row.id}" }, "set": { "paid": 0 } })),
                schedule("accrue", json!({ "type": "insert", "table": "pl_journal", "fields": { "company_id": 1, "posted": "2026-01-31" } }))
            ] })
        },
        ..Default::default()
    })
    .await;
    let t = token("1", "admin", "A");
    for (company, first, last) in [(1, "2026-01-01", "2026-01-31"), (1, "2026-02-01", "2026-02-28"), (2, "2026-01-01", "2026-01-31")] {
        srv.ok("POST", "/pl_period", &t, Some(json!({ "company_id": company, "first_day": first, "last_day": last, "status": "OPEN" }))).await;
    }
    (srv, t)
}

fn journal(company: i64, posted: &str) -> Value {
    json!({ "company_id": company, "posted": posted, "note": "x", "paid": 0, "lines": [{ "amount": 5 }] })
}

#[actix_web::test]
async fn a_closed_period_does_not_change() {
    let (srv, t) = books().await;
    let gone = srv.ok("POST", "/pl_journal", &t, Some(journal(1, "2026-01-05"))).await["id"].clone();
    srv.ok("DELETE", &format!("/pl_journal/{gone}"), &t, None).await;
    let january = srv.ok("POST", "/pl_journal", &t, Some(journal(1, "2026-01-31"))).await["id"].clone();
    let february = srv.ok("POST", "/pl_journal", &t, Some(journal(1, "2026-02-01"))).await["id"].clone();
    let line = srv.ok("GET", &format!("/pl_line?journal_id.eq={january}"), &t, None).await[0]["id"].clone();
    let sale = srv.ok("POST", "/pl_sale", &t, Some(json!({ "posted": "2026-02-02", "pays": january }))).await["id"].clone();
    srv.ok("PATCH", "/pl_period/1", &t, Some(json!({ "status": "CLOSED" }))).await;

    let refused = async |method: &str, path: String, body: Option<Value>, why: &str| {
        let (code, reply) = srv.call(method, &path, &t, body).await;
        assert!(code == 400 && reply["message"].as_str().unwrap().contains(why), "{method} {path}: {code} {reply}");
    };
    let closed = "is closed";
    refused("POST", format!("/pl_journal/{gone}/restore"), None, closed).await;
    for (name, count) in [("rewrite", 1), ("accrue", 1), ("settle", 0)] {
        let run = srv.call("POST", &format!("/admin/schedules/{name}/run"), &t, None).await.1;
        assert_eq!(run["data"]["failed_rows"], count, "{name}: {run}");
        assert_eq!(count == 1, run["data"]["errors"].to_string().contains(closed), "{name}: {run}");
    }
    refused("POST", "/pl_journal".into(), Some(journal(1, "2026-01-15")), closed).await;
    refused("PATCH", format!("/pl_journal/{january}"), Some(json!({ "note": "y" })), closed).await;
    refused("PATCH", format!("/pl_journal/{january}"), Some(json!({ "posted": "2026-02-03" })), closed).await;
    refused("PATCH", format!("/pl_journal/{february}"), Some(json!({ "posted": "2026-01-03" })), closed).await;
    refused("DELETE", format!("/pl_journal/{january}"), None, closed).await;
    refused("PATCH", format!("/pl_line/{line}"), Some(json!({ "amount": 6 })), closed).await;
    refused("POST", "/pl_line".into(), Some(json!({ "journal_id": january, "amount": 6 })), closed).await;
    refused("DELETE", format!("/pl_line/{line}"), None, closed).await;
    refused("POST", "/pl_sale".into(), Some(json!({ "posted": "2026-01-20", "pays": 0 })), closed).await;
    refused("DELETE", format!("/pl_sale/{sale}"), None, closed).await;
    refused("POST", "/pl_journal".into(), Some(journal(1, "2026-03-01")), "no period").await;

    // Settled later: allowed, by hand and by a trigger. So are other periods and companies.
    srv.ok("PATCH", &format!("/pl_journal/{january}"), &t, Some(json!({ "paid": 0 }))).await;
    srv.ok("PATCH", &format!("/pl_sale/{sale}"), &t, Some(json!({ "posted": "2026-02-04" }))).await;
    assert_eq!(srv.ok("GET", &format!("/pl_journal?id.eq={january}"), &t, None).await[0]["paid"], 1);
    srv.ok("PATCH", &format!("/pl_journal/{february}"), &t, Some(json!({ "note": "y" }))).await;
    srv.ok("POST", "/pl_journal", &t, Some(journal(2, "2026-01-15"))).await;
    srv.ok("POST", "/pl_sale", &t, Some(json!({ "posted": "2026-02-20", "pays": 0 }))).await;

    srv.ok("PATCH", "/pl_period/1", &t, Some(json!({ "status": "OPEN" }))).await;
    srv.ok("PATCH", &format!("/pl_journal/{january}"), &t, Some(json!({ "note": "y" }))).await;
}

#[actix_web::test]
async fn closing_waits_for_postings_that_are_under_way() {
    let (srv, t) = books().await;
    let post = async || srv.call("POST", "/pl_journal", &t, Some(journal(1, "2026-01-10"))).await.0;
    let close = async || srv.call("PATCH", "/pl_period/1", &t, Some(json!({ "status": "CLOSED" }))).await.0;
    let (a, b, closed, c, d) = futures_util::join!(post(), post(), close(), post(), post());
    assert_eq!(closed, 200);
    let accepted = [a, b, c, d].iter().filter(|code| **code == 200).count();
    assert!([a, b, c, d].iter().all(|code| [200, 400].contains(code)), "{:?}", [a, b, c, d]);
    assert_eq!(srv.ok("GET", "/pl_journal", &t, None).await.as_array().unwrap().len(), accepted);
    assert_eq!(post().await, 400);
}

async fn verified(srv: &TestServer, t: &str) -> Value {
    srv.ok("GET", "/admin/audit/verify", t, None).await
}

async fn sealed(srv: &TestServer, t: &str) -> Value {
    for _ in 0..100 {
        let report = verified(srv, t).await;
        if report["unsealed"] == false && report["last_seal"] != Value::Null {
            return report;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the audit trail was not sealed: {}", verified(srv, t).await);
}

#[actix_web::test]
async fn a_changed_audit_trail_is_found() {
    let mut srv = TestServer::start(Spec {
        entities: vec![
            ("as_item", entity("as_item", &[("name", "varchar(20)"), ("door_token", "varchar(20)")], json!({}))),
            ("as_quiet", entity("as_quiet", &[("name", "varchar(20)")], json!({ "audit_trail": { "enabled": false } }))),
        ],
        env: vec![
            ("AUDIT_TRAIL_DEFAULT", "true".into()),
            ("AUDIT_SEAL_KEY", "a key that is not in the database".into()),
            ("AUDIT_SEAL_DELAY_SECS", "0".into()),
            ("AUDIT_SEAL_EVERY_SECS", "1".into()),
        ],
        ..Default::default()
    })
    .await;
    let t = token("1", "admin", "A");
    for name in ["a", "b"] {
        srv.ok("POST", "/as_item", &t, Some(json!({ "name": name, "door_token": "hush" }))).await;
    }
    srv.ok("POST", "/as_quiet", &t, Some(json!({ "name": "q" }))).await;
    let rows = srv.ok("GET", "/audit_trail", &t, None).await;
    assert!(rows.as_array().unwrap().iter().all(|r| r["entity"] == "as_item"), "{rows}");
    assert!(rows.to_string().contains("***") && !rows.to_string().contains("hush"), "{rows}");
    assert_eq!(srv.call("GET", "/admin/audit/verify", &token("2", "clerk", "A"), None).await.0, 403);

    let report = sealed(&srv, &t).await;
    assert_eq!((report["valid"].clone(), report["rows"].as_u64()), (json!(true), Some(rows.as_array().unwrap().len() as u64)), "{report}");

    let problem = async |sql: &str, undo: &str, why: &str| {
        exec_sql(&srv.db, sql).await;
        let report = verified(&srv, &t).await;
        assert!(report["valid"] == false && report["problems"].to_string().contains(why), "{sql}: {report}");
        exec_sql(&srv.db, undo).await;
        assert_eq!(verified(&srv, &t).await["valid"], true, "{undo}");
    };
    problem(
        "UPDATE flx_audit_trail SET new_value = 'z' WHERE new_value = 'a'",
        "UPDATE flx_audit_trail SET new_value = 'a' WHERE new_value = 'z'",
        "content",
    )
    .await;
    problem(
        "UPDATE flx_audit_trail SET id = id + 100000 WHERE new_value = 'a'",
        "UPDATE flx_audit_trail SET id = id - 100000 WHERE new_value = 'a'",
        "rows were sealed",
    )
    .await;
    problem("UPDATE flx_audit_seals SET id = id + 1", "UPDATE flx_audit_seals SET id = id - 1", "missing").await;
    problem(
        "UPDATE flx_audit_seals SET purged_at = '2026-01-01T00:00:00.000Z', purge_seal = 'x'",
        "UPDATE flx_audit_seals SET purged_at = NULL, purge_seal = NULL",
        "not removed by the server",
    )
    .await;

    // Blocks older than the retention go, and the chain still holds. This one is backdated.
    let first = rows.as_array().unwrap().iter().map(|r| r["id"].as_i64().unwrap()).min().unwrap();
    let at = "2020-01-01T00:00:00.000Z";
    let seal = {
        use hmac::{Hmac, KeyInit, Mac};
        let mut mac = Hmac::<sha2::Sha256>::new_from_slice(b"a key that is not in the database").unwrap();
        mac.update(json!(["seal", "", "1", first.to_string(), "1", "d", at]).to_string().as_bytes());
        mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect::<String>()
    };
    srv.set_env("AUDIT_KEEP_DAYS", "1");
    srv.set_env("AUDIT_SEAL_EVERY_SECS", "2");
    srv.restart().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(verified(&srv, &t).await["purged_seals"], 0, "not old enough");
    exec_sql(
        &srv.db,
        &format!("DELETE FROM flx_audit_seals; INSERT INTO flx_audit_seals (id, last_row, row_count, digest, seal, sealed_at) VALUES (1, {first}, 1, 'd', '{seal}', '{at}')"),
    )
    .await;
    let mut report = Value::Null;
    for _ in 0..100 {
        report = verified(&srv, &t).await;
        if report["purged_seals"] == 1 && report["unsealed"] == false {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!((&report["valid"], &report["purged_seals"], &report["seals"]), (&json!(true), &json!(1), &json!(2)), "{report}");
    let left = srv.ok("GET", "/audit_trail", &t, None).await;
    assert_eq!(left.as_array().unwrap().len(), rows.as_array().unwrap().len() - 1);
}

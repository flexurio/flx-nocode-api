//! Stock and journals written by triggers stay right when lines change, documents are deleted,
//! and a trigger is written wrongly.

mod common;

use common::{Spec, TestServer, entity, token};
use serde_json::{Value, json};

fn stock() -> Value {
    entity("si_stock", &[("sku", "varchar(20)"), ("qty", "decimal(18,4)"), ("cost", "decimal(18,4)")], json!({}))
}

fn line(table: &str) -> Value {
    entity(table, &[("doc_id", "bigint"), ("sku", "varchar(20)"), ("qty", "decimal(18,4)"), ("done", "decimal(18,4)")], json!({
        "put": { "columns": ["sku", "qty"] }
    }))
}

/// A document whose lines move stock.
fn document(table: &str, lines: &str, type_delete: &str, triggers: Value) -> Value {
    entity(table, &[("note", "varchar(50)"), ("amount", "decimal(18,2)")], json!({
        "details": [{ "field": "items", "target_table": lines, "foreign_key_column": "doc_id" }],
        "del": { "type_delete": type_delete },
        "action_triggers": triggers
    }))
}

fn move_stock(expression: &str) -> Value {
    json!([{ "type": "update", "target_table": "si_stock", "filter": { "sku": "{item.sku}" }, "set": { "qty": expression }, "validate": { "min": { "qty": 0 } } }])
}

fn each_line(expression: &str, extra: Value) -> Value {
    let mut action = json!({ "type": "iterate_detail", "actions": move_stock(expression) });
    common::merge(&mut action, extra);
    action
}

async fn qty(srv: &TestServer, admin: &str, sku: &str) -> f64 {
    srv.ok("GET", &format!("/si_stock?sku.eq={sku}"), admin, None).await[0]["qty"].as_f64().unwrap()
}

#[tokio::test]
async fn stock_follows_the_document() {
    let triggers = |lines: &str| {
        json!([
            { "name": "out", "event": "on_create", "actions": [each_line("qty - {item.qty}", json!({ "detail_table": lines }))] },
            { "name": "change", "event": "on_update", "actions": [
                each_line("qty + {item.qty}", json!({ "detail_table": lines, "lines": "old" })),
                each_line("qty - {item.qty}", json!({ "detail_table": lines }))
            ] },
            { "name": "back", "event": "on_delete", "actions": [each_line("qty + {item.qty}", json!({ "detail_table": lines }))] }
        ])
    };
    let srv = TestServer::start(Spec {
        entities: vec![
            ("si_stock", stock()),
            ("si_soft_line", line("si_soft_line")),
            ("si_hard_line", line("si_hard_line")),
            ("si_soft", document("si_soft", "si_soft_line", "soft", triggers("si_soft_line"))),
            ("si_hard", document("si_hard", "si_hard_line", "hard", triggers("si_hard_line"))),
        ],
        ..Default::default()
    })
    .await;
    let admin = token("1", "admin/127", "");
    for sku in ["A", "B"] {
        srv.ok("POST", "/si_stock", &admin, Some(json!({ "sku": sku, "qty": 100, "cost": 1 }))).await;
    }
    for route in ["si_soft", "si_hard"] {
        let doc = srv.ok("POST", &format!("/{route}"), &admin, Some(json!({ "note": "x", "items": [{ "sku": "A", "qty": 10 }, { "sku": "B", "qty": 5 }] }))).await;
        let path = format!("/{route}/{}", doc["id"]);
        assert_eq!((qty(&srv, &admin, "A").await, qty(&srv, &admin, "B").await), (90.0, 95.0), "{route}");

        // Lines sent with their id keep it; the default strategy never makes new ones of them.
        let items = srv.ok("GET", &path, &admin, None).await[0]["items"].clone();
        assert_eq!(items.as_array().map(Vec::len), Some(2), "{items}");
        let first = items[0]["id"].clone();
        let changed = srv.ok("PUT", &path, &admin, Some(json!({ "items": [{ "id": first, "qty": 12.5 }, { "sku": "B", "qty": 1 }] }))).await;
        assert_eq!(changed["items"][0]["id"], first, "{changed}");
        assert_eq!((qty(&srv, &admin, "A").await, qty(&srv, &admin, "B").await), (87.5, 99.0), "{route}");

        // The header alone: the lines did not change, so neither does the stock.
        srv.ok("PUT", &path, &admin, Some(json!({ "note": "y" }))).await;
        assert_eq!((qty(&srv, &admin, "A").await, qty(&srv, &admin, "B").await), (87.5, 99.0), "{route}");

        srv.ok("DELETE", &path, &admin, None).await;
        assert_eq!((qty(&srv, &admin, "A").await, qty(&srv, &admin, "B").await), (100.0, 100.0), "{route}");
    }
}

#[tokio::test]
async fn a_wrong_trigger_writes_nothing() {
    let on_create = |actions: Value| json!([{ "name": "t", "event": "on_create", "actions": actions }]);
    let journal = |debit: &str| {
        on_create(json!([{
            "type": "insert_batch", "target_table": "si_journal",
            "rows": [{ "debit": debit, "credit": "" }, { "debit": 0, "credit": "{parent.amount}" }],
            "validate": { "assert_balanced": { "debit_field": "debit", "credit_field": "credit" } }
        }]))
    };
    let loop_over = |expression: &str| on_create(json!([each_line(expression, json!({ "detail_table": "si_line" }))]));
    let cost = on_create(json!([{ "type": "iterate_detail", "detail_table": "si_line", "actions": [
        { "type": "lookup", "target_table": "si_stock", "as": "s", "filter": { "sku": "{item.sku}" }, "optional": true },
        { "type": "insert", "target_table": "si_journal", "fields": { "debit": "{s.cost|0}", "credit": 0 } }
    ] }]));
    let srv = TestServer::start(Spec {
        entities: vec![
            ("si_stock", stock()),
            ("si_journal", entity("si_journal", &[("debit", "decimal(18,2)"), ("credit", "decimal(18,2)")], json!({}))),
            ("si_line", line("si_line")),
            ("si_out", document("si_out", "si_line", "soft", loop_over("qty - {item.qty}"))),
            ("si_typo", document("si_typo", "si_line", "soft", loop_over("qty - {item.quantity}"))),
            ("si_gl", document("si_gl", "si_line", "soft", journal("{parent.amount}"))),
            ("si_gl_typo", document("si_gl_typo", "si_line", "soft", journal("{parent.amuont}"))),
            ("si_gl_calc", document("si_gl_calc", "si_line", "soft", journal("{calc: parent.amount / 0}"))),
            ("si_cost", document("si_cost", "si_line", "soft", cost)),
        ],
        ..Default::default()
    })
    .await;
    let admin = token("1", "admin/127", "");
    srv.ok("POST", "/si_stock", &admin, Some(json!({ "sku": "A", "qty": 3, "cost": 7 }))).await;

    // No quantity, an unknown column, more than there is: refused, and the document with it.
    for (route, item) in [("si_out", json!({ "sku": "A" })), ("si_typo", json!({ "sku": "A", "qty": 1 })), ("si_out", json!({ "sku": "A", "qty": 4 }))] {
        let (status, body) = srv.call("POST", &format!("/{route}"), &admin, Some(json!({ "note": "x", "items": [item] }))).await;
        assert!(status >= 400, "{route}: {body}");
        assert_eq!(srv.ok("GET", &format!("/{route}"), &admin, None).await, json!([]), "{route}");
    }
    assert_eq!(qty(&srv, &admin, "A").await, 3.0);

    for route in ["si_gl_typo", "si_gl_calc"] {
        let (status, body) = srv.call("POST", &format!("/{route}"), &admin, Some(json!({ "amount": 10 }))).await;
        assert!(status >= 400, "{route}: {body}");
    }
    assert_eq!(srv.ok("GET", "/si_journal", &admin, None).await, json!([]));
    srv.ok("POST", "/si_gl", &admin, Some(json!({ "amount": 10.05 }))).await;
    assert_eq!(srv.ok("GET", "/si_journal", &admin, None).await.as_array().unwrap().len(), 2);

    // A line without a match does not take the cost of the line before it.
    srv.ok("POST", "/si_cost", &admin, Some(json!({ "items": [{ "sku": "A", "qty": 1 }, { "sku": "NONE", "qty": 1 }] }))).await;
    let rows = srv.ok("GET", "/si_journal", &admin, None).await;
    let costs: Vec<f64> = rows.as_array().unwrap()[2..].iter().map(|r| r["debit"].as_f64().unwrap()).collect();
    assert_eq!(costs, [7.0, 0.0]);
}

#[tokio::test]
async fn an_imported_number_moves_the_counter() {
    let numbered = |table: &str, function: &str| {
        let mut e = entity(table, &[("no", "varchar(40)")], json!({ "indexes": [{ "name": format!("ux_{table}"), "columns": ["no"], "unique": true }] }));
        for col in e["columns"].as_array_mut().unwrap() {
            if col["name"] == "no" {
                col["function"] = json!(function);
            }
        }
        e
    };
    let srv = TestServer::start(Spec {
        entities: vec![("si_brace", numbered("si_brace", "INV-{0000ID}")), ("si_slash", numbered("si_slash", "000ID/CC"))],
        ..Default::default()
    })
    .await;
    let admin = token("1", "admin/127", "");
    for (route, first, given, next) in [("si_brace", "INV-0001", "INV-0007", "INV-0008"), ("si_slash", "001/CC", "007/CC", "008/CC")] {
        let create = async || srv.ok("POST", &format!("/{route}"), &admin, Some(json!({}))).await["no"].clone();
        assert_eq!(create().await, first);
        let (status, body) = srv.import_csv(route, &admin, &format!("no\n{given}\n")).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(create().await, next);
        // A lower number does not turn the counter back.
        let lower = given.replace('7', "3");
        let (status, body) = srv.import_csv(route, &admin, &format!("no\n{lower}\n")).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(create().await, next.replace('8', "9"));
    }
}

#[tokio::test]
async fn a_change_must_name_its_version() {
    let e = entity("si_ver", &[("name", "varchar(20)"), ("version", "int")], json!({ "put": { "require_version": true } }));
    let srv = TestServer::start(Spec { entities: vec![("si_ver", e)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    let id = srv.ok("POST", "/si_ver", &admin, Some(json!({ "name": "a", "version": 1 }))).await["id"].clone();
    let path = format!("/si_ver/{id}");
    let (status, body) = srv.call("PUT", &path, &admin, Some(json!({ "name": "b" }))).await;
    assert_eq!((status, &body["code"]), (428, &json!("version_required")), "{body}");
    let version = srv.ok("GET", &path, &admin, None).await[0]["version"].clone();
    srv.ok("PUT", &path, &admin, Some(json!({ "name": "b", "version": version }))).await;
    let (status, body) = srv.call("PUT", &path, &admin, Some(json!({ "name": "c", "version": version }))).await;
    assert_eq!(status, 409, "{body}");
}

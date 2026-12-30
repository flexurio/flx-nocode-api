//! Documents in several levels: `details[]` whose lines have `details[]`, and what happens to the
//! lines when a document is deleted and restored.

mod common;

use common::{Spec, TestServer, admin_rules, entity, exec_sql, token};
use serde_json::{Value, json};

fn admin() -> String {
    token("1", "admin/127", "")
}

/// order → items → lots. The quantity of an item is that of its lots, the total that of the items.
async fn server(strategy: &str, order: Value) -> TestServer {
    let detail = |field: &str, table: &str, key: &str| json!([{ "field": field, "target_table": table, "foreign_key_column": key, "update_strategy": strategy }]);
    let compute = |mut e: Value, column: &str, formula: &str| {
        e["columns"].as_array_mut().unwrap().iter_mut().find(|c| c["name"] == column).unwrap()["compute"] = json!(formula);
        e
    };
    let mut head = entity("doc_order", &[("code", "varchar(20)"), ("status", "varchar(20)"), ("total", "decimal(18,2)"), ("version", "int")], json!({
        "details": detail("items", "doc_item", "order_id"), "audit_trail": { "enabled": true }
    }));
    common::merge(&mut head, order);
    let item = entity("doc_item", &[("order_id", "bigint"), ("sku", "varchar(20)"), ("qty", "decimal(18,2)")], json!({
        "details": detail("lots", "doc_lot", "item_id"),
        "validations": [{ "expr": "qty <= 100", "message": "At most 100 of one item" }],
        "audit_trail": { "enabled": true }
    }));
    let lot = entity("doc_lot", &[("item_id", "bigint"), ("lot_no", "varchar(20)"), ("qty", "decimal(18,2)"), ("sku", "varchar(20)")], json!({
        "audit_trail": { "enabled": true }
    }));
    let log = entity("doc_log", &[("note", "varchar(40)")], json!({}));
    let mut rules = admin_rules(&["doc_order", "doc_item", "doc_lot", "doc_log"]);
    let allow = json!([{ "method": "POST", "permission_id": "POST", "allowed_fields": [], "if": { "eq": ["$user.role", "admin"] } }]);
    for route in ["doc_order", "doc_log"] {
        rules["rule"].as_array_mut().unwrap().push(json!({ "match": format!("/{route}/{{id}}/restore"), "allows": allow }));
    }
    let entities = vec![
        ("doc_order", compute(head, "total", "sum(items, qty)")),
        ("doc_item", compute(item, "qty", "sum(lots, qty)")),
        ("doc_lot", compute(lot, "sku", "parent.sku")),
        ("doc_log", log),
    ];
    TestServer::start(Spec { entities, rules, env: vec![("CONFIG_LINT", "strict".into())], ..Default::default() }).await
}

fn order() -> Value {
    json!({ "code": "O1", "status": "DRAFT", "items": [
        { "sku": "A", "lots": [{ "lot_no": "a1", "qty": 2 }, { "lot_no": "a2", "qty": 3.5 }] },
        { "sku": "B", "lots": [{ "lot_no": "b1", "qty": 1 }] },
        { "sku": "C" }
    ] })
}

/// `sku:qty[lot=qty,..]` of each item, and the total.
async fn shown(srv: &TestServer, id: &str) -> (Vec<String>, f64) {
    let doc = srv.ok("GET", &format!("/doc_order/{id}"), &admin(), None).await[0].clone();
    let number = |v: &Value| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())).unwrap_or(0.0);
    let items = doc["items"].as_array().unwrap_or_else(|| panic!("{doc}"));
    let line = |i: &Value| {
        let lots = i["lots"].as_array().unwrap_or_else(|| panic!("{doc}"));
        let lots: Vec<String> = lots.iter().map(|l| format!("{}={}{}", l["lot_no"].as_str().unwrap(), number(&l["qty"]), if l["sku"] == i["sku"] { "" } else { "!" })).collect();
        format!("{}:{}[{}]", i["sku"].as_str().unwrap(), number(&i["qty"]), lots.join(","))
    };
    (items.iter().map(line).collect(), number(&doc["total"]))
}

fn id_of(v: &Value) -> String {
    v.as_str().map_or_else(|| v.to_string(), str::to_string)
}

#[tokio::test]
async fn lines_have_lines() {
    let srv = server("upsert", json!({})).await;
    let made = srv.ok("POST", "/doc_order", &admin(), Some(order())).await;
    let id = id_of(&made["id"]);
    assert!(made["items"][0]["id"].is_number() && made["items"][0]["lots"][1]["item_id"] == made["items"][0]["id"], "{made}");
    assert_eq!(shown(&srv, &id).await, (vec!["A:5.5[a1=2,a2=3.5]".to_string(), "B:1[b1=1]".into(), "C:0[]".into()], 6.5));

    // Change, add and drop on both levels; a line without `lots` keeps its own.
    let doc = srv.ok("GET", &format!("/doc_order/{id}"), &admin(), None).await[0].clone();
    let (a, b) = (&doc["items"][0], &doc["items"][1]);
    let body = json!({ "items": [
        { "id": a["id"], "sku": "AA", "lots": [{ "id": a["lots"][0]["id"], "qty": 4 }, { "lot_no": "a3", "qty": 1 }] },
        { "id": b["id"] },
        { "sku": "D", "lots": [{ "lot_no": "d1", "qty": 7 }] }
    ] });
    let done = srv.ok("PUT", &format!("/doc_order/{id}"), &admin(), Some(body)).await;
    assert_eq!(done["items"][0]["lots"].as_array().map(Vec::len), Some(2), "{done}");
    assert_eq!(shown(&srv, &id).await, (vec!["AA:5[a1=4,a3=1]".to_string(), "B:1[b1=1]".into(), "D:7[d1=7]".into()], 13.0));

    // Checks of a line see its lines, and undo everything.
    let body = json!({ "items": [{ "id": b["id"], "lots": [{ "lot_no": "b2", "qty": 101 }] }] });
    let (code, e) = srv.call("PUT", &format!("/doc_order/{id}"), &admin(), Some(body)).await;
    assert!(code == 400 && e["message"].as_str().unwrap().contains("Item #1 in 'items': At most 100"), "{code} {e}");
    let (code, e) = srv.call("POST", "/doc_order", &admin(), Some(json!({ "items": [{ "sku": "X", "lots": [{ "qty": 1 }, "many"] }] }))).await;
    assert!(code == 400 && e["message"].as_str().unwrap().contains("Item #1 in 'items': Detail item #2 in 'lots'"), "{code} {e}");
    assert_eq!(shown(&srv, &id).await.1, 13.0);

    // Through its own route the lowest line counts all the way up.
    srv.ok("PUT", &format!("/doc_lot/{}", b["lots"][0]["id"]), &admin(), Some(json!({ "qty": 2 }))).await;
    assert_eq!(shown(&srv, &id).await.1, 14.0);

    let trail = srv.ok("GET", "/audit_trail?entity=doc_lot&limit=200", &admin(), None).await.to_string();
    assert!(trail.contains("DETAIL_CREATE") && trail.contains("DETAIL_UPDATE") && trail.contains("CASCADE_DELETE") | trail.contains("DETAIL_DELETE"), "{trail}");
}

#[tokio::test]
async fn replaced_lines_take_theirs_along() {
    let srv = server("replace", json!({})).await;
    let id = id_of(&srv.ok("POST", "/doc_order", &admin(), Some(order())).await["id"]);
    let body = json!({ "items": [{ "sku": "Z", "lots": [{ "lot_no": "z1", "qty": 9 }] }] });
    srv.ok("PUT", &format!("/doc_order/{id}"), &admin(), Some(body)).await;
    assert_eq!(shown(&srv, &id).await, (vec!["Z:9[z1=9]".to_string()], 9.0));
    assert_eq!(srv.ok("GET", "/doc_lot", &admin(), None).await.as_array().unwrap().len(), 1, "no lots without an item");
}

#[tokio::test]
async fn deleted_documents_come_back_with_their_lines() {
    let note = |event: &str| json!({ "name": event, "event": event, "actions": [{ "type": "insert", "target_table": "doc_log", "fields": { "note": format!("{event} {{parent.code}}") } }] });
    let srv = server("upsert", json!({
        "action_triggers": [note("on_delete"), note("on_restore")],
        "locked_when": { "status": "CLOSED" }
    }))
    .await;
    let made = srv.ok("POST", "/doc_order", &admin(), Some(order())).await;
    let id = id_of(&made["id"]);
    let path = format!("/doc_order/{id}/restore");
    assert_eq!(srv.call("POST", &path, &admin(), None).await.0, 404, "not deleted");

    // One lot was deleted before: it stays deleted.
    assert_eq!(srv.call("DELETE", "/doc_lot/abc", &admin(), None).await.0, 404);
    assert_eq!(srv.call("PUT", "/doc_lot/abc", &admin(), Some(json!({ "qty": 1 }))).await.0, 404);
    let lots = srv.ok("GET", &format!("/doc_lot?item_id.eq={}", made["items"][0]["id"]), &admin(), None).await;
    srv.ok("DELETE", &format!("/doc_lot/{}", lots[0]["id"]), &admin(), None).await;
    let before = shown(&srv, &id).await;
    assert_eq!(before.0[0], "A:3.5[a2=3.5]");
    // The clock of SQLite and MySQL counts seconds.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    srv.ok("DELETE", &format!("/doc_order/{id}"), &admin(), None).await;
    for route in ["doc_order", "doc_item", "doc_lot"] {
        assert_eq!(srv.ok("GET", &format!("/{route}"), &admin(), None).await.as_array().unwrap().len(), 0, "{route}");
    }

    assert_eq!(srv.call("POST", &path, &token("5", "sales/127", ""), None).await.0, 401);
    let done = srv.ok("POST", &path, &admin(), None).await;
    assert!(done["version"].as_i64().unwrap_or(0) >= 1 && done.get("code").is_none(), "{done}");
    assert_eq!(shown(&srv, &id).await, before);
    assert_eq!(srv.call("POST", &path, &admin(), None).await.0, 404, "only once");
    let notes = srv.ok("GET", "/doc_log", &admin(), None).await;
    let notes: Vec<&str> = notes.as_array().unwrap().iter().map(|n| n["note"].as_str().unwrap()).collect();
    assert_eq!(notes, ["on_delete O1", "on_restore O1"]);
    let trail = srv.ok("GET", "/audit_trail?entity=doc_item&action=RESTORE&limit=50", &admin(), None).await;
    assert!(!trail.as_array().unwrap().is_empty(), "{trail}");

    // `cascade_delete: false` leaves the lines alone, and an entity without soft delete has nothing to restore.
    let mut log = entity("doc_log", &[("note", "varchar(40)")], json!({}));
    log["del"]["type_delete"] = json!("hard");
    srv.write_entity("doc_log", &log);
    srv.ok("POST", "/admin/reload", &admin(), None).await;
    assert_eq!(srv.call("POST", "/doc_log/1/restore", &admin(), None).await.0, 400);
    exec_sql(&srv.db, "UPDATE doc_order SET status = 'CLOSED'").await;
    assert_eq!(srv.call("DELETE", &format!("/doc_order/{id}"), &admin(), None).await.0, 400, "locked");
}

#[tokio::test]
async fn hard_deletes_and_opt_out() {
    let srv = server("upsert", json!({ "del": { "type_delete": "hard" }, "details": [
        { "field": "items", "target_table": "doc_item", "foreign_key_column": "order_id", "cascade_delete": false }
    ] }))
    .await;
    let id = id_of(&srv.ok("POST", "/doc_order", &admin(), Some(order())).await["id"]);
    srv.ok("DELETE", &format!("/doc_order/{id}"), &admin(), None).await;
    assert_eq!(srv.ok("GET", "/doc_item", &admin(), None).await.as_array().unwrap().len(), 3);
}

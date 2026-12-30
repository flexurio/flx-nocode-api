//! Writes that used to touch the wrong record, repeat side effects or corrupt text.

mod common;

use common::{Spec, TestServer, entity, token};
use serde_json::{Value, json};

/// Entity whose string id comes from the client or from `function`.
fn with_string_id(mut e: Value, function: &str) -> Value {
    e["primary_key"] = json!({ "columns": ["id"] });
    e["columns"][0] = json!({ "name": "id", "nullable": false, "type_data": "varchar(60)", "function": function });
    if function.is_empty() {
        e["post"]["columns"].as_array_mut().unwrap().push(json!("id"));
    }
    e
}

#[tokio::test]
async fn tilde_in_a_single_column_key_is_part_of_the_value() {
    let e = with_string_id(entity("ri_docs", &[("title", "varchar(60)")], json!({})), "");
    let srv = TestServer::start(Spec { entities: vec![("ri_docs", e)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    for id in ["A~B", "A"] {
        srv.ok("POST", "/ri_docs", &admin, Some(json!({ "id": id, "title": "old" }))).await;
    }
    srv.ok("PUT", "/ri_docs/A~B", &admin, Some(json!({ "title": "new" }))).await;
    assert_eq!(srv.ok("GET", "/ri_docs/A~B", &admin, None).await[0]["title"], "new");
    assert_eq!(srv.ok("GET", "/ri_docs/A", &admin, None).await[0]["title"], "old");
    srv.ok("DELETE", "/ri_docs/A~B", &admin, None).await;
    assert_eq!(srv.ok("GET", "/ri_docs", &admin, None).await.as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn delete_runs_once() {
    let docs = entity(
        "ri_docs",
        &[("title", "varchar(60)")],
        json!({ "action_triggers": [{
            "name": "log", "event": "on_delete",
            "actions": [{ "type": "insert", "target_table": "ri_log", "values": { "title": "{parent.title}" } }]
        }] }),
    );
    let log = entity("ri_log", &[("title", "varchar(60)")], json!({}));
    let srv = TestServer::start(Spec { entities: vec![("ri_docs", docs), ("ri_log", log)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    srv.ok("POST", "/ri_docs", &admin, Some(json!({ "title": "x" }))).await;
    srv.ok("DELETE", "/ri_docs/1", &admin, None).await;
    assert_eq!(srv.call("DELETE", "/ri_docs/1", &admin, None).await.0, 404);
    assert_eq!(srv.call("DELETE", "/ri_docs/99", &admin, None).await.0, 404);
    assert_eq!(srv.call("PUT", "/ri_docs/1", &admin, Some(json!({ "title": "y" }))).await.0, 404);
    assert_eq!(srv.ok("GET", "/ri_log", &admin, None).await.as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn trigger_update_computes_each_row_and_skips_deleted_ones() {
    let stock = entity("ri_stock", &[("sku", "varchar(20)"), ("qty", "bigint"), ("version", "int")], json!({}));
    let moves = entity(
        "ri_moves",
        &[("sku", "varchar(20)"), ("qty", "bigint")],
        json!({ "action_triggers": [{
            "name": "take", "event": "on_create",
            "actions": [{ "type": "update", "target_table": "ri_stock", "filter": { "sku": "{parent.sku}" }, "set": { "qty": "qty - {parent.qty}" } }]
        }] }),
    );
    let srv = TestServer::start(Spec { entities: vec![("ri_stock", stock), ("ri_moves", moves)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    // "007" must match as text, not as the number 7.
    for (sku, qty) in [("007", 10), ("007", 100), ("7", 50), ("007", 1000)] {
        srv.ok("POST", "/ri_stock", &admin, Some(json!({ "sku": sku, "qty": qty, "version": 1 }))).await;
    }
    srv.ok("DELETE", "/ri_stock/4", &admin, None).await;
    srv.ok("POST", "/ri_moves", &admin, Some(json!({ "sku": "007", "qty": 3 }))).await;
    let rows = srv.ok("GET", "/ri_stock?sort=id&ascending=true", &admin, None).await;
    let qty: Vec<i64> = rows.as_array().unwrap().iter().map(|r| r["qty"].as_i64().unwrap()).collect();
    assert_eq!(qty, [7, 97, 50]);
    let version = |i: usize| rows[i]["version"].as_i64().unwrap();
    assert_eq!(version(0), version(2) + 1, "{rows}");
}

#[tokio::test]
async fn non_ascii_guard_text_reaches_the_database_intact() {
    let e = entity(
        "ri_docs",
        &[("title", "varchar(60)"), ("status", "varchar(20)")],
        json!({ "state_machine": { "field": "status", "initial": "OPEN", "transitions": [{
            "from": "OPEN", "to": "DONE",
            "guard": [{ "sql": "SELECT COUNT(*) > 0 FROM ri_docs WHERE id = {record.id} AND title = 'Prüfung – ß漢'", "message": "Judul salah – ß" }]
        }] } }),
    );
    let srv = TestServer::start(Spec { entities: vec![("ri_docs", e)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    for title in ["Prüfung – ß漢", "lain"] {
        srv.ok("POST", "/ri_docs", &admin, Some(json!({ "title": title }))).await;
    }
    srv.ok("PUT", "/ri_docs/1", &admin, Some(json!({ "status": "DONE" }))).await;
    let (status, body) = srv.call("PUT", "/ri_docs/2", &admin, Some(json!({ "status": "DONE" }))).await;
    assert!(status >= 400);
    assert_eq!(body["message"], "Judul salah – ß");
}

#[tokio::test]
async fn formula_parameters_are_bound_in_order_of_appearance() {
    let mut e = entity("ri_calc", &[("a", "bigint"), ("b", "bigint"), ("c", "bigint"), ("total", "bigint")], json!({}));
    e["post"]["columns"] = json!(["a", "b", "c", "total=({request.a} * 100 + {request.b} * 10 + {request.c} - {request.a})"]);
    let srv = TestServer::start(Spec { entities: vec![("ri_calc", e)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    srv.ok("POST", "/ri_calc", &admin, Some(json!({ "a": 3, "b": 5, "c": 7 }))).await;
    let v = &srv.ok("GET", "/ri_calc", &admin, None).await[0]["total"];
    assert_eq!(v.as_i64().or_else(|| v.as_str()?.parse().ok()), Some(354));
}

#[tokio::test]
async fn import_and_post_share_one_running_number() {
    let e = with_string_id(entity("ri_inv", &[("title", "varchar(60)")], json!({})), "INV/%Y/000ID");
    let srv = TestServer::start(Spec { entities: vec![("ri_inv", e)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    srv.ok("POST", "/ri_inv", &admin, Some(json!({ "title": "a" }))).await;
    let (status, body) = srv.import_csv("ri_inv", &admin, "title\nb\nc\n").await;
    assert_eq!(status, 200, "{body}");
    srv.ok("POST", "/ri_inv", &admin, Some(json!({ "title": "d" }))).await;
    let rows = srv.ok("GET", "/ri_inv", &admin, None).await;
    let ids: Vec<&str> = rows.as_array().unwrap().iter().map(|r| r["id"].as_str().unwrap()).collect();
    let year = chrono::Utc::now().format("%Y");
    let want: Vec<String> = (1..=4).map(|n| format!("INV/{year}/{n:03}")).collect();
    assert_eq!(ids, want);
}

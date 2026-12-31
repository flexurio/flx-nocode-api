//! The rules of an entity hold on every path that reads or writes it: import, export, details,
//! triggers and retries.

mod common;

use common::{Spec, TestServer, admin_rules, entity, token};
use serde_json::{Value, json};

fn admin() -> String {
    token("1", "admin/127", "")
}

fn allow(method: &str, role: &str, fields: Value) -> Value {
    json!({ "method": method, "permission_id": method, "allowed_fields": fields, "if": { "eq": ["$user.role", role] } })
}

/// `po` with `items` (`po_item`); `po` is locked once it is CLOSED.
fn purchase_order() -> [(&'static str, Value); 2] {
    let po = entity(
        "po",
        &[("title", "varchar(60)"), ("status", "varchar(20)")],
        json!({
            "state_machine": { "field": "status", "initial": "OPEN", "transitions": [{ "from": "OPEN", "to": "CLOSED" }] },
            "locked_when": { "status": "CLOSED", "except_columns": ["title"] },
            "details": [{ "field": "items", "target_table": "po_item", "foreign_key_column": "po_id", "update_strategy": "upsert" }]
        }),
    );
    let item = entity(
        "po_item",
        &[("po_id", "bigint"), ("sku", "varchar(20)"), ("cost", "bigint")],
        json!({ "get": { "columns": ["id", "po_id", "sku"] } }),
    );
    [("po", po), ("po_item", item)]
}

#[tokio::test]
async fn import_follows_the_rules_of_post() {
    let doc = entity(
        "rp_doc",
        &[("code", "varchar(20)"), ("status", "varchar(20)"), ("secret", "varchar(20)")],
        json!({
            "post": { "columns": ["code*", "status", "secret"] },
            "state_machine": { "field": "status", "initial": "DRAFT", "transitions": [{ "from": "DRAFT", "to": "DONE" }] },
            "indexes": [{ "name": "ux_rp_doc_code", "columns": ["code"], "unique": true }],
            "action_triggers": [{ "name": "log", "event": "on_create", "actions": [
                { "type": "insert", "target_table": "rp_log", "values": { "code": "{parent.code}" } }
            ] }]
        }),
    );
    let mut rules = admin_rules(&["rp_doc", "rp_log"]);
    for r in rules["rule"].as_array_mut().unwrap() {
        r["allows"].as_array_mut().unwrap().push(allow("POST", "clerk", json!(["code"])));
    }
    let spec = Spec {
        entities: vec![("rp_doc", doc), ("rp_log", entity("rp_log", &[("code", "varchar(20)")], json!({})))],
        rules,
        ..Default::default()
    };
    let srv = TestServer::start(spec).await;
    let (status, body) = srv.import_csv("rp_doc", &admin(), "code\nA\nB\n").await;
    assert_eq!(status, 200, "{body}");
    let rows = srv.ok("GET", "/rp_doc", &admin(), None).await;
    assert_eq!([&rows[0]["status"], &rows[1]["status"]], ["DRAFT", "DRAFT"]);
    assert_eq!(srv.ok("GET", "/rp_log", &admin(), None).await.as_array().unwrap().len(), 2);

    // One bad row cancels the file and is named.
    for (csv, row) in [("code\nC\nA\n", "Row 2"), ("code,secret\nC,x\n,y\n", "Row 2"), ("code,status\nC,DONE\n", "Row 1")] {
        let (status, body) = srv.import_csv("rp_doc", &admin(), csv).await;
        assert!((400..500).contains(&status), "{csv}: {status} {body}");
        assert!(body["message"].as_str().unwrap().contains(row), "{csv}: {body}");
    }
    let clerk = token("2", "clerk/1", "");
    let (status, body) = srv.import_csv("rp_doc", &clerk, "code,secret\nC,x\n").await;
    assert!(status == 401 || status == 403, "{status} {body}");
    assert_eq!(srv.import_csv("rp_doc", &clerk, "code\nC\n").await.0, 200);
    assert_eq!(srv.ok("GET", "/rp_doc", &admin(), None).await.as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn export_shows_what_get_shows() {
    let doc = entity("rp_doc", &[("title", "varchar(20)"), ("salary", "bigint")], json!({ "get": { "where_clause": ["rp_doc.salary < 100"] } }));
    let mut rules = admin_rules(&["rp_doc"]);
    for r in rules["rule"].as_array_mut().unwrap() {
        // Two entries of one method: the clerk's comes second.
        r["allows"].as_array_mut().unwrap().push(allow("GET", "clerk", json!(["title"])));
    }
    let srv = TestServer::start(Spec { entities: vec![("rp_doc", doc)], rules, ..Default::default() }).await;
    for (t, s) in [("low", 77), ("high", 555)] {
        srv.ok("POST", "/rp_doc", &admin(), Some(json!({ "title": t, "salary": s }))).await;
    }
    let export = async |tok: &str| {
        let (status, body) = srv.call("GET", "/export/rp_doc?type=csv", tok, None).await;
        assert_eq!(status, 200, "{body}");
        body.as_str().unwrap().to_string()
    };
    let all = export(&admin()).await;
    assert!(all.contains("low") && all.contains("77") && !all.contains("high"), "{all}");
    let some = export(&token("2", "clerk/1", "")).await;
    assert!(some.contains("low") && !some.contains("77") && !some.contains("salary"), "{some}");
}

#[tokio::test]
async fn details_of_a_locked_document_are_locked() {
    let srv = TestServer::start(Spec { entities: purchase_order().into(), ..Default::default() }).await;
    let tok = admin();
    srv.ok("POST", "/po", &tok, Some(json!({ "title": "a", "items": [{ "sku": "x", "cost": 5 }] }))).await;
    srv.ok("PUT", "/po/1", &tok, Some(json!({ "items": [{ "id": 1, "sku": "y" }] }))).await;
    srv.ok("PUT", "/po/1", &tok, Some(json!({ "status": "CLOSED" }))).await;

    let line = json!({ "po_id": 1, "sku": "z" });
    for (method, path, body) in [
        ("PUT", "/po/1", Some(json!({ "items": [{ "id": 1, "sku": "z" }] }))),
        ("POST", "/po_item", Some(line.clone())),
        ("PUT", "/po_item/1", Some(json!({ "sku": "z" }))),
        ("DELETE", "/po_item/1", None),
    ] {
        let (status, body) = srv.call(method, path, &tok, body).await;
        assert_eq!(status, 400, "{method} {path}: {body}");
        assert!(body["message"].as_str().unwrap().contains("locked"), "{body}");
    }
    // `except_columns` stays editable; an open document takes the line, but it cannot move into a closed one.
    srv.ok("PUT", "/po/1", &tok, Some(json!({ "title": "b" }))).await;
    srv.ok("POST", "/po", &tok, Some(json!({ "title": "open" }))).await;
    srv.ok("POST", "/po_item", &tok, Some(json!({ "po_id": 2, "sku": "z" }))).await;
    assert_eq!(srv.call("PUT", "/po_item/2", &tok, Some(json!({ "po_id": 1 }))).await.0, 400);
    assert_eq!(srv.ok("GET", "/po/1", &tok, None).await[0]["items"][0]["sku"], "y");
}

#[tokio::test]
async fn embedded_details_follow_the_rules_of_their_route() {
    let mut rules = admin_rules(&["po", "po_item"]);
    for r in rules["rule"].as_array_mut().unwrap() {
        if r["match"].as_str().unwrap().starts_with("/po_item") {
            r["allows"].as_array_mut().unwrap().push(allow("GET", "buyer", json!(["po_id"])));
        } else {
            for role in ["buyer", "viewer"] {
                r["allows"].as_array_mut().unwrap().push(allow("GET", role, json!([])));
            }
        }
    }
    let mut entities = purchase_order();
    entities[0].1["redis"] = json!({ "ttl": 60 });
    let srv = TestServer::start(Spec { entities: entities.into(), rules, ..Default::default() }).await;
    srv.ok("POST", "/po", &admin(), Some(json!({ "title": "a", "items": [{ "sku": "x", "cost": 5 }] }))).await;
    // The page is cached; each caller still gets their own view of it.
    for _ in 0..2 {
        let row = srv.ok("GET", "/po", &admin(), None).await[0].clone();
        assert_eq!(row["items"], json!([{ "id": 1, "po_id": 1, "sku": "x" }]), "get.columns of po_item");
        let row = srv.ok("GET", "/po", &token("2", "buyer/1", ""), None).await[0].clone();
        assert_eq!(row["items"], json!([{ "id": 1, "po_id": 1 }]));
        let row = srv.ok("GET", "/po", &token("3", "viewer/1", ""), None).await[0].clone();
        assert!(row.get("items").is_none(), "{row}");
    }
    // A line written through its own route is seen in the cached document.
    srv.ok("PUT", "/po_item/1", &admin(), Some(json!({ "sku": "new" }))).await;
    assert_eq!(srv.ok("GET", "/po", &admin(), None).await[0]["items"][0]["sku"], "new");
}

#[tokio::test]
async fn trigger_updates_another_document_through_its_rules() {
    let [mut po, item] = purchase_order();
    po.1["columns"].as_array_mut().unwrap().push(json!({ "name": "version", "type_data": "int", "nullable": true }));
    let receipt = entity(
        "receipt",
        &[("po_id", "bigint"), ("po_status", "varchar(20)")],
        json!({ "action_triggers": [{ "name": "close_po", "event": "on_create", "actions": [
            { "type": "update_via_route", "route": "po", "id": "{parent.po_id}", "optional": true,
              "body": { "status": "CLOSED" }, "as": "order", "then_set_parent": { "po_status": "{order.status}" } }
        ] }] }),
    );
    let srv = TestServer::start(Spec { entities: vec![po, item, ("receipt", receipt)], ..Default::default() }).await;
    let tok = admin();
    srv.ok("POST", "/po", &tok, Some(json!({ "title": "a" }))).await;
    let created = srv.ok("POST", "/receipt", &tok, Some(json!({ "po_id": 1 }))).await;
    assert_eq!(created["po_status"], "CLOSED", "{created}");
    let order = srv.ok("GET", "/po/1", &tok, None).await[0].clone();
    assert_eq!(order["status"], "CLOSED", "{order}");
    assert_eq!(order["title"], "a");

    // The order is locked now: the second receipt fails as a whole.
    let (status, body) = srv.call("POST", "/receipt", &tok, Some(json!({ "po_id": 1 }))).await;
    assert_eq!(status, 400, "{body}");
    assert!(body["message"].as_str().unwrap().contains("locked"), "{body}");
    // `optional`: no order, or an unknown one.
    srv.ok("POST", "/receipt", &tok, Some(json!({}))).await;
    srv.ok("POST", "/receipt", &tok, Some(json!({ "po_id": 99 }))).await;
    assert_eq!(srv.ok("GET", "/receipt", &tok, None).await.as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn repeated_create_with_one_key_creates_one_record() {
    let srv = TestServer::start(Spec { entities: vec![("rp_doc", entity("rp_doc", &[("title", "varchar(20)")], json!({})))], ..Default::default() }).await;
    let tok = admin();
    let post = async |key: &str, title: &str| {
        let rb = srv.http.post(srv.url("/rp_doc")).bearer_auth(&tok).header("Idempotency-Key", key).json(&json!({ "title": title }));
        srv.send(rb).await
    };
    let (a, b, c) = tokio::join!(post("k1", "x"), post("k1", "x"), post("k1", "x"));
    for (status, body) in [&a, &b, &c] {
        assert_eq!(*status, 200, "{body}");
        assert_eq!(body["data"]["id"], a.1["data"]["id"], "{body}");
    }
    assert_eq!(post("k1", "other").await.0, 422);
    assert_eq!(post("k2", "x").await.0, 200);
    assert_eq!(srv.ok("GET", "/rp_doc", &tok, None).await.as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn delete_checks_the_version_and_references_skip_deleted_records() {
    let brand = entity("brand", &[("name", "varchar(20)"), ("version", "int")], json!({}));
    let product = entity(
        "product",
        &[("name", "varchar(20)"), ("brand_id", "bigint")],
        json!({ "foreign_keys": [{ "column": "brand_id", "reference_table": "brand", "reference_column": "id", "on_delete": "restrict", "on_update": "no action" }] }),
    );
    let srv = TestServer::start(Spec { entities: vec![("brand", brand), ("product", product)], ..Default::default() }).await;
    let tok = admin();
    for name in ["a", "b"] {
        srv.ok("POST", "/brand", &tok, Some(json!({ "name": name, "version": 1 }))).await;
    }
    srv.ok("POST", "/product", &tok, Some(json!({ "name": "p", "brand_id": 1 }))).await;
    let delete = async |version: &str| {
        srv.send(srv.http.delete(srv.url("/brand/2")).bearer_auth(&tok).header("If-Match", version)).await.0
    };
    assert_eq!(delete("7").await, 409);
    assert_eq!(delete("\"1\"").await, 200);

    let to_deleted = json!({ "name": "q", "brand_id": 2 });
    assert_eq!(srv.call("POST", "/product", &tok, Some(to_deleted.clone())).await.0, 422);
    assert_eq!(srv.call("PUT", "/product/1", &tok, Some(to_deleted)).await.0, 422);
    // In use → refused; once its only product is deleted it can go.
    assert!(srv.call("DELETE", "/brand/1", &tok, None).await.0 >= 400);
    srv.ok("DELETE", "/product/1", &tok, None).await;
    srv.ok("DELETE", "/brand/1", &tok, None).await;
}

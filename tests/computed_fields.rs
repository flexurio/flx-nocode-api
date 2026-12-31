//! `columns[].compute`, `required_when` and `validations[]`: the server decides the values,
//! whichever route writes the record or its lines.

mod common;

use common::{Spec, TestServer, entity, token};
use serde_json::{Value, json};

fn admin() -> String {
    token("1", "admin/127", "")
}

/// Set keys on a column of an [`entity`].
fn column(e: &mut Value, name: &str, with: Value) {
    let col = e["columns"].as_array_mut().unwrap().iter_mut().find(|c| c["name"] == name).unwrap();
    common::merge(col, with);
}

/// `cf_order` with `items` (`cf_item`); amounts of a line depend on the rate of the order.
async fn order_server() -> TestServer {
    let mut order = entity(
        "cf_order",
        &[
            ("customer", "varchar(20)"), ("rate", "decimal(12,4)"), ("discount", "decimal(5,2)"), ("net", "decimal(18,2)"),
            ("total", "decimal(18,2)"), ("line_count", "int"), ("status", "varchar(20)"), ("reason", "varchar(40)"), ("version", "int"),
        ],
        json!({
            "details": [{ "field": "items", "target_table": "cf_item", "foreign_key_column": "order_id", "update_strategy": "upsert" }],
            "audit_trail": { "enabled": true },
            "post": { "columns": ["customer", "rate", "discount", "status", "reason", "version"] },
            "validations": [
                { "expr": "total <= 1000", "message": "Order exceeds the limit" },
                { "expr": "count(items) > 0", "message": "An order needs lines", "when": "status == 'OPEN'" },
                { "expr": "old.status != 'CLOSED'", "message": "Closed orders stay as they are", "on": ["update"] }
            ]
        }),
    );
    column(&mut order, "rate", json!({ "default": "1" }));
    column(&mut order, "net", json!({ "compute": "coalesce(sum(items.amount), 0)" }));
    column(&mut order, "total", json!({ "compute": "net * (1 - coalesce(discount, 0) / 100)" }));
    column(&mut order, "line_count", json!({ "compute": "count(items)" }));
    column(&mut order, "reason", json!({ "required_when": "status == 'CANCELLED'" }));
    let mut item = entity("cf_item", &[("order_id", "bigint"), ("sku", "varchar(20)"), ("qty", "int"), ("price", "decimal(12,2)"), ("amount", "decimal(18,2)")], json!({
        "validations": [{ "expr": "qty > 0", "message": "Quantity must be positive" }]
    }));
    column(&mut item, "amount", json!({ "compute": "qty * price * parent.rate" }));
    TestServer::start(Spec { entities: vec![("cf_order", order), ("cf_item", item)], ..Default::default() }).await
}

fn num(v: &Value) -> f64 {
    v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())).unwrap_or(f64::NAN)
}

#[tokio::test]
async fn totals_follow_every_write() {
    let srv = order_server().await;
    let tok = admin();
    let order = async || srv.ok("GET", "/cf_order/1", &tok, None).await[0].clone();
    let made = srv
        .ok("POST", "/cf_order", &tok, Some(json!({
            "customer": "a", "discount": 10, "total": 5, "net": 7,
            "items": [{ "sku": "x", "qty": 3, "price": 33.35, "amount": 1 }, { "sku": "y", "qty": 1, "price": "0.05" }]
        })))
        .await;
    assert_eq!((num(&made["net"]), num(&made["total"]), num(&made["line_count"])), (100.1, 90.09, 2.0), "{made}");
    let o = order().await;
    assert_eq!((num(&o["net"]), num(&o["total"]), num(&o["items"][0]["amount"])), (100.1, 90.09, 100.05), "{o}");

    // Through the document: a line that sends only its change, one that is new, one left out.
    let put = srv
        .ok("PUT", "/cf_order/1", &tok, Some(json!({ "total": 1, "items": [{ "id": 1, "qty": 1, "amount": 9 }, { "sku": "z", "qty": 2, "price": 10 }] })))
        .await;
    assert_eq!((num(&put["net"]), num(&put["total"])), (53.35, 48.02), "{put}");
    // A header column the lines depend on, without sending the lines.
    srv.ok("PUT", "/cf_order/1", &tok, Some(json!({ "rate": 2 }))).await;
    let o = order().await;
    assert_eq!((num(&o["items"][0]["amount"]), num(&o["net"]), num(&o["total"])), (66.7, 106.7, 96.03), "{o}");
    let version = num(&o["version"]);

    // Through the route of the line.
    srv.ok("POST", "/cf_item", &tok, Some(json!({ "order_id": 1, "sku": "w", "qty": 1, "price": 1 }))).await;
    assert_eq!(num(&order().await["net"]), 108.7);
    let id = order().await["items"].as_array().unwrap().iter().find(|i| i["sku"] == "w").unwrap()["id"].clone();
    srv.ok("PUT", &format!("/cf_item/{id}"), &tok, Some(json!({ "qty": 5, "amount": 1 }))).await;
    assert_eq!(num(&order().await["net"]), 116.7);
    srv.ok("DELETE", &format!("/cf_item/{id}"), &tok, None).await;
    let o = order().await;
    assert_eq!((num(&o["net"]), num(&o["line_count"]), num(&o["version"])), (106.7, 2.0, version + 3.0), "{o}");
    let trail = srv.ok("GET", "/audit_trail?entity.eq=cf_order&column_name.eq=net&limit=50", &tok, None).await;
    assert!(trail.as_array().unwrap().len() >= 5, "{trail}");

    // Moving a line updates both documents.
    srv.ok("POST", "/cf_order", &tok, Some(json!({ "customer": "b" }))).await;
    let line = o["items"][0]["id"].clone();
    srv.ok("PUT", &format!("/cf_item/{line}"), &tok, Some(json!({ "order_id": 2 }))).await;
    assert_eq!(num(&order().await["net"]), 40.0);
    assert_eq!(num(&srv.ok("GET", "/cf_order/2", &tok, None).await[0]["net"]), 33.35);
}

#[tokio::test]
async fn checks_reject_on_every_route() {
    let srv = order_server().await;
    let tok = admin();
    let refused = async |method: &str, path: &str, body: Value, text: &str| {
        let (status, answer) = srv.call(method, path, &tok, Some(body.clone())).await;
        assert_eq!(status, 400, "{method} {path} {body}: {answer}");
        let message = answer["message"].as_str().unwrap();
        assert!(message.contains(text) && !message.starts_with("Bad request"), "{answer}");
    };
    let line = |qty: i64, price: i64| json!([{ "sku": "x", "qty": qty, "price": price }]);
    refused("POST", "/cf_order", json!({ "status": "OPEN" }), "needs lines").await;
    refused("POST", "/cf_order", json!({ "items": line(2, 900) }), "exceeds the limit").await;
    refused("POST", "/cf_order", json!({ "items": line(0, 1) }), "Item #1 in 'items': Quantity must be positive").await;
    refused("POST", "/cf_order", json!({ "items": [{ "qty": "abc", "price": 1 }] }), "is not a number").await;
    refused("POST", "/cf_order", json!({ "status": "CANCELLED" }), "Missing required field: reason").await;
    srv.ok("POST", "/cf_order", &tok, Some(json!({ "status": "OPEN", "items": line(1, 900) }))).await;

    refused("PUT", "/cf_order/1", json!({ "items": [] }), "needs lines").await;
    refused("PUT", "/cf_order/1", json!({ "items": [{ "id": 1, "qty": 0 }] }), "Quantity must be positive").await;
    refused("PUT", "/cf_order/1", json!({ "status": "CANCELLED" }), "reason").await;
    refused("POST", "/cf_item", json!({ "order_id": 1, "qty": 1, "price": 200 }), "exceeds the limit").await;
    refused("PUT", "/cf_item/1", json!({ "qty": 2 }), "exceeds the limit").await;
    assert_eq!(srv.call("DELETE", "/cf_item/1", &tok, None).await.0, 400);
    let (status, body) = srv.import_csv("cf_item", &tok, "order_id,qty,price\n1,1,50\n1,1,60\n").await;
    assert_eq!(status, 400, "{body}");
    let o = srv.ok("GET", "/cf_order/1", &tok, None).await;
    assert_eq!((num(&o[0]["net"]), num(&o[0]["line_count"])), (900.0, 1.0), "{o}");

    srv.ok("PUT", "/cf_order/1", &tok, Some(json!({ "status": "CLOSED" }))).await;
    refused("PUT", "/cf_order/1", json!({ "customer": "x" }), "stay as they are").await;
}

#[tokio::test]
async fn long_amounts_stay_exact() {
    let mut e = entity("cf_big", &[("a", "decimal(24,2)"), ("b", "decimal(24,2)")], json!({}));
    column(&mut e, "b", json!({ "compute": "a * 1" }));
    let srv = TestServer::start(Spec { entities: vec![("cf_big", e)], ..Default::default() }).await;
    let made = srv.ok("POST", "/cf_big", &admin(), Some(json!({ "a": "12345678901234567.89" }))).await;
    assert_eq!((&made["a"], &made["b"]), (&json!("12345678901234567.89"), &json!("12345678901234567.89")));
    srv.ok("PUT", "/cf_big/1", &admin(), Some(json!({ "a": "22345678901234567.89" }))).await;
    if common::db_type() != "sqlite" {
        let found = srv.ok("GET", "/cf_big?a.eq=22345678901234567.89", &admin(), None).await;
        assert_eq!(found.as_array().unwrap().len(), 1, "{found}");
    }
}

#[tokio::test]
async fn wrong_expressions_stop_the_boot() {
    let mut e = entity("cf_bad", &[("a", "int"), ("b", "int")], json!({ "validations": [{ "expr": "nope > 1", "message": "" }] }));
    column(&mut e, "a", json!({ "compute": "b + 1" }));
    column(&mut e, "b", json!({ "compute": "a + parent.x" }));
    let log = TestServer::try_start(Spec { entities: vec![("cf_bad", e)], ..Default::default() }).await.err().expect("must not boot");
    for text in ["depends on itself", "unknown name 'nope'", "needs a message", "there is no parent"] {
        assert!(log.contains(text), "{text}: {log}");
    }
}

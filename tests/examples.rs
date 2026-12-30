//! `examples/config` boots with the strict config lint, and its purchasing flow
//! works end to end: PO -> submit -> approve -> goods receipt -> stock.

mod common;

use common::{Spec, TestServer, token};
use serde_json::{Value, json};

fn example_spec() -> Spec {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/config");
    let read = |p: &str| -> Value { serde_json::from_str(&std::fs::read_to_string(dir.join(p)).unwrap()).unwrap() };
    let routes = read("routes.json");
    let entities = routes["routes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_str().unwrap().to_string())
        // flx_users / flx_roles come from the binary.
        .filter(|r| !r.starts_with("flx_"))
        .map(|r| (&*Box::leak(r.clone().into_boxed_str()), read(&format!("entity/{r}.json"))))
        .collect();
    Spec {
        entities,
        rules: read("rules.json"),
        env: vec![("CONFIG_LINT", "strict".into())],
        ..Default::default()
    }
}

#[tokio::test]
async fn purchasing_flow() {
    let srv = TestServer::start(example_spec()).await;
    let (buyer, manager, wh) = (token("11", "buyer/127", ""), token("12", "manager/127", ""), token("13", "warehouse/127", ""));

    let sup = srv.ok("POST", "/supplier", &buyer, Some(json!({ "code": "S1", "name": "Café Zürich" }))).await;
    let prod = srv.ok("POST", "/product", &buyer, Some(json!({ "sku": "P1", "name": "Bolt" }))).await;
    let po = srv
        .ok("POST", "/purchase_order", &buyer, Some(json!({
            "supplier_id": sup["id"], "order_date": "2026-01-31",
            "items": [{ "product_id": prod["id"], "qty": 10, "unit_price": 2.5 }]
        })))
        .await;
    let po_id = po["id"].as_str().unwrap().to_string();
    assert!(po_id.starts_with("PO-"), "{po}");
    let path = format!("/purchase_order/{po_id}");

    let (s, v) = srv.call("PATCH", &path, &buyer, Some(json!({ "status": "APPROVED" }))).await;
    assert!(s == 400 || s == 403, "DRAFT -> APPROVED must be rejected: {s} {v}");
    srv.ok("PATCH", &path, &buyer, Some(json!({ "status": "SUBMITTED" }))).await;
    srv.ok("PATCH", &path, &manager, Some(json!({ "status": "APPROVED" }))).await;
    let (s, _) = srv.call("PATCH", &path, &manager, Some(json!({ "notes": "x" }))).await;
    assert_eq!(s, 400, "approved order is locked");

    let gr = srv
        .ok("POST", "/goods_receipt", &wh, Some(json!({
            "purchase_order_id": po_id, "received_date": "2026-02-01",
            "items": [{ "product_id": prod["id"], "qty": 4 }]
        })))
        .await;
    assert!(gr["id"].as_str().unwrap().starts_with("GR-"));
    let p = srv.ok("GET", &format!("/product/{}", prod["id"]), &buyer, None).await;
    assert_eq!(p[0]["qty_on_hand"].as_f64(), Some(4.0), "{p}");
    assert_eq!(p[0]["name"], "Bolt");
}

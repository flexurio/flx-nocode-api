//! `function` on a column other than the id.

mod common;

use common::{Spec, TestServer, entity, token};
use serde_json::json;

#[tokio::test]
async fn any_text_column_can_be_numbered() {
    let mut order = entity("gn_order", &[("no", "varchar(40)"), ("kind", "varchar(10)")], json!({}));
    for col in order["columns"].as_array_mut().unwrap() {
        if col["name"] == "no" {
            col["function"] = json!("{request.kind}-{000ID}");
        }
    }
    let srv = TestServer::start(Spec { entities: vec![("gn_order", order)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    let create = async |body| srv.ok("POST", "/gn_order", &admin, Some(body)).await["no"].clone();
    assert_eq!(create(json!({ "kind": "SO" })).await, "SO-001");
    // A client cannot choose the number.
    assert_eq!(create(json!({ "kind": "SO", "no": "SO-900" })).await, "SO-002");
    assert_eq!(create(json!({ "kind": "PO" })).await, "PO-001");

    // Concurrent creates never share one.
    let many = futures_util::future::join_all((0..8).map(|_| create(json!({ "kind": "CC" })))).await;
    let distinct: std::collections::HashSet<String> = many.iter().map(|v| v.to_string()).collect();
    assert_eq!(distinct.len(), 8, "{many:?}");

    // An import keeps the numbers of existing documents and numbers the rest.
    let (status, body) = srv.import_csv("gn_order", &admin, "kind,no\nOLD,OLD-041\nNEW,\n").await;
    assert_eq!(status, 200, "{body}");
    let rows = srv.ok("GET", "/gn_order", &admin, None).await;
    let has = |no: &str| rows.as_array().unwrap().iter().any(|r| r["no"] == no);
    assert!(has("OLD-041") && has("NEW-001"), "{rows}");
}

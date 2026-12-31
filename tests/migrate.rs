//! `POST /admin/migrate`: an existing table follows its entity file.

mod common;

use common::{Spec, TestServer, admin_rules, db_type, entity, token};
use serde_json::{Value, json};

fn kinds(steps: &Value) -> Vec<String> {
    let mut v: Vec<String> = steps.as_array().unwrap().iter().map(|s| format!("{} {}", s["kind"].as_str().unwrap(), s["name"].as_str().unwrap())).collect();
    v.sort();
    v
}

#[tokio::test]
async fn additions_are_applied_and_losses_need_a_flag() {
    let before = entity("mg_item", &[("code", "varchar(20)"), ("gone", "varchar(20)")], json!({}));
    let rules = admin_rules(&["mg_item"]);
    let srv = TestServer::start(Spec { entities: vec![("mg_item", before)], rules, ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    srv.ok("POST", "/mg_item", &admin, Some(json!({ "code": "a", "gone": "x" }))).await;
    let migrate = async |query: &str| {
        let (status, body) = srv.call("POST", &format!("/admin/migrate{query}"), &admin, None).await;
        assert_eq!(status, 200, "{body}");
        body["data"].clone()
    };
    assert_eq!(migrate("").await["pending"], json!([]), "a fresh database matches");
    assert_eq!(srv.call("POST", "/admin/migrate", &token("2", "clerk/1", ""), None).await.0, 403);

    // The new entity file arrives by hot reload; the reload itself alters nothing.
    let mut after = entity("mg_item", &[("code", "varchar(60)"), ("qty", "int"), ("kind", "varchar(10)"), ("label", "varchar(10)")], json!({}));
    for col in after["columns"].as_array_mut().unwrap() {
        match col["name"].as_str().unwrap() {
            "kind" => common::merge(col, json!({ "nullable": false, "default": "'STD'" })),
            "label" => common::merge(col, json!({ "nullable": false })),
            _ => {}
        }
    }
    after["auto_generate"] = json!(true);
    srv.write_entity("mg_item", &after);
    let (status, body) = srv.call("POST", "/admin/reload", &admin, None).await;
    assert_eq!(status, 200, "{body}");

    let additions = vec!["add_column kind", "add_column label", "add_column qty"];
    let mut losses = vec!["drop_column gone"];
    if db_type() != "sqlite" {
        losses.insert(0, "alter_column code");
    }
    let plan = migrate("").await;
    let mut all: Vec<&str> = additions.iter().chain(&losses).copied().collect();
    all.sort();
    assert_eq!(kinds(&plan["pending"]), all, "{plan}");
    let done = migrate("?dry_run=false").await;
    assert_eq!(kinds(&done["applied"]), additions, "{done}");
    assert_eq!(kinds(&done["pending"]), losses, "{done}");
    let row = srv.ok("GET", "/mg_item/1", &admin, None).await;
    assert_eq!((&row[0]["code"], &row[0]["kind"], &row[0]["qty"]), (&json!("a"), &json!("STD"), &Value::Null), "{row}");

    // `label` had no default, so it stays nullable until its rows are filled.
    srv.ok("PUT", "/mg_item/1", &admin, Some(json!({ "label": "L", "qty": 3 }))).await;
    let done = migrate("?dry_run=false&allow_destructive=true").await;
    if db_type() != "sqlite" {
        losses.insert(1, "alter_column label");
    }
    assert_eq!(kinds(&done["applied"]), losses, "{done}");
    assert_eq!(migrate("").await["pending"], json!([]));
    srv.ok("POST", "/mg_item", &admin, Some(json!({ "code": "b".repeat(50), "label": "M" }))).await;
}

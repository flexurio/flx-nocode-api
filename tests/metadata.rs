//! `GET /meta`, `GET /openapi.json` and `/admin/config`.

mod common;

use common::{Spec, TestServer, admin_rules, entity, token};
use serde_json::{Value, json};

fn order() -> Value {
    let mut e = entity(
        "mt_order",
        &[("status", "varchar(20)"), ("order_date", "date"), ("total", "decimal(18,2)"), ("customer_id", "bigint"), ("secret", "varchar(20)"), ("double_total", "decimal(18,2)")],
        json!({
            "label": "Sales order",
            "ui": { "group": "Sales" },
            "foreign_keys": [{ "column": "customer_id", "reference_table": "mt_customer", "reference_column": "id" }],
            "details": [{ "field": "items", "target_table": "mt_item", "foreign_key_column": "order_id" }],
            "post": { "columns": ["status", "order_date*", "total", "customer_id", "secret", "double_total"] },
            "put": { "columns": ["status", "total"] },
            "get": { "aggregate": { "group_by": ["status"], "measures": ["total"] } },
            "state_machine": { "field": "status", "initial": "DRAFT", "transitions": [{ "from": "DRAFT", "to": "SENT", "require_reason": true }] },
            "validations": [{ "expr": "total >= 0", "message": "Total is negative" }]
        }),
    );
    for c in e["columns"].as_array_mut().unwrap() {
        match c["name"].as_str().unwrap() {
            "status" => c["enum"] = json!(["DRAFT", "SENT"]),
            "total" => {
                c["label"] = json!("Amount");
                c["ui"] = json!({ "help": "Without tax" });
            }
            "double_total" => c["compute"] = json!("total * 2"),
            _ => {}
        }
    }
    e
}

fn customer() -> Value {
    entity("mt_customer", &[("name", "varchar(50)")], json!({}))
}

async fn server(write: bool) -> TestServer {
    let names = ["mt_order", "mt_item", "mt_customer"];
    let mut rules = admin_rules(&names);
    for rule in rules["rule"].as_array_mut().unwrap() {
        if rule["match"] == "/mt_order" {
            let allow = |m: &str, fields: Value| json!({ "method": m, "permission_id": m, "allowed_fields": fields, "if": { "eq": ["$user.role", "sales"] } });
            let list = rule["allows"].as_array_mut().unwrap();
            list.push(allow("GET", json!(["id", "status", "total", "order_date"])));
            list.push(allow("POST", json!(["order_date", "total"])));
        }
    }
    let mut env = vec![("CONFIG_LINT", "strict".to_string())];
    if write {
        env.push(("CONFIG_API_WRITE", "true".into()));
    }
    let item = entity("mt_item", &[("order_id", "bigint"), ("sku", "varchar(20)")], json!({}));
    TestServer::start(Spec { entities: vec![("mt_order", order()), ("mt_item", item), ("mt_customer", customer())], rules, env, ..Default::default() }).await
}

fn admin() -> String {
    token("1", "admin/127", "")
}

fn column<'a>(meta: &'a Value, name: &str) -> &'a Value {
    meta["columns"].as_array().unwrap().iter().find(|c| c["name"] == name).unwrap_or(&Value::Null)
}

#[tokio::test]
async fn metadata_follows_the_caller() {
    let srv = server(false).await;
    let sales = token("5", "sales/127", "");
    let meta = srv.ok("GET", "/meta/mt_order", &admin(), None).await;
    assert_eq!((meta["label"].as_str(), meta["ui"]["group"].as_str(), &meta["primary_key"]), (Some("Sales order"), Some("Sales"), &json!(["id"])));
    assert_eq!(meta["operations"], json!(["list", "create", "update", "delete", "export", "import"]));
    let total = column(&meta, "total");
    assert_eq!((total["label"].as_str(), total["type"].as_str(), &total["ui"]), (Some("Amount"), Some("decimal"), &json!({ "help": "Without tax", "widget": "number" })));
    let status = column(&meta, "status");
    assert_eq!((status["ui"]["widget"].as_str(), status["max_length"].as_i64(), &status["enum"]), (Some("select"), Some(20), &json!(["DRAFT", "SENT"])));
    let date = column(&meta, "order_date");
    assert_eq!((date["label"].as_str(), date["required"].as_bool(), date["create"].as_bool(), date["update"].as_bool()), (Some("Order date"), Some(true), Some(true), Some(false)), "{date}");
    assert_eq!(column(&meta, "customer_id")["reference"], json!({ "route": "mt_customer", "column": "id" }));
    let computed = column(&meta, "double_total");
    assert_eq!((computed["create"].as_bool(), computed["compute"].as_str()), (Some(false), Some("total * 2")));
    assert_eq!(meta["details"][0]["route"], "mt_item");
    let step = &meta["state_machine"]["transitions"][0];
    assert_eq!((step["to"].as_str(), step["require_reason"].as_bool(), step["approval"].as_bool()), (Some("SENT"), Some(true), Some(false)), "{step}");
    assert_eq!(meta["validations"][0]["message"], "Total is negative");

    // Sales see their routes, methods and fields.
    let routes = srv.ok("GET", "/meta", &sales, None).await;
    assert_eq!((routes.as_array().unwrap().len(), &routes[0]["route"], &routes[0]["operations"]), (1, &json!("mt_order"), &json!(["list", "create"])), "{routes}");
    let meta = srv.ok("GET", "/meta/mt_order", &sales, None).await;
    let names: Vec<&str> = meta["columns"].as_array().unwrap().iter().map(|c| c["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["id", "status", "order_date", "total"]);
    assert_eq!((column(&meta, "status")["create"].as_bool(), column(&meta, "total")["create"].as_bool()), (Some(false), Some(true)));
    assert_eq!(srv.call("GET", "/meta/mt_item", &sales, None).await.0, 404);
    // What they cannot read they cannot probe either.
    assert_eq!(srv.call("GET", "/mt_order?status.eq=DRAFT&sort=-total", &sales, None).await.0, 200);
    for query in ["secret.eq=x", "sort=secret", "filter=%7B%22secret.like%22%3A%22a%25%22%7D"] {
        assert_eq!(srv.call("GET", &format!("/mt_order?{query}"), &sales, None).await.0, 403, "{query}");
    }
    assert_eq!(srv.call("GET", "/meta", "", None).await.0, 401);

    let (code, api) = srv.call("GET", "/openapi.json", &admin(), None).await;
    assert_eq!((code, api["openapi"].as_str()), (200, Some("3.1.0")));
    let create = &api["components"]["schemas"]["mt_order.create"];
    assert_eq!((&create["required"], &create["properties"]["items"]["items"]["$ref"]), (&json!(["order_date"]), &json!("#/components/schemas/mt_item.create")), "{create}");
    assert!(api["paths"]["/mt_order/{id}"]["put"].is_object() && create["properties"].get("double_total").is_none());
    let filters = api["paths"]["/mt_order"]["get"]["parameters"].to_string();
    assert!(filters.contains("status.eq") && filters.contains("with_count"), "{filters}");
    let api = srv.call("GET", "/openapi.json", &sales, None).await.1;
    assert_eq!(api["paths"].as_object().unwrap().keys().collect::<Vec<_>>(), ["/mt_order", "/mt_order/{id}"]);
    assert!(!api.to_string().contains("secret") && api["paths"]["/mt_order/{id}"].get("put").is_none());
}

#[tokio::test]
async fn configuration_is_changed_checked_and_rolled_back() {
    let srv = server(true).await;
    let root = admin();
    let file = |name: &str| std::fs::read_to_string(srv.dir.join("config").join(name));
    let routes_before = file("routes.json").unwrap();
    let start = srv.ok("GET", "/admin/config", &root, None).await;
    assert!(start["documents"].as_array().unwrap().contains(&json!("entity/mt_order")) && start["last_change"] == 0, "{start}");
    assert_eq!(srv.ok("GET", "/admin/config/doc/entity/mt_customer", &root, None).await["table"], "mt_customer");
    for bad in ["entity/none", "../server", "entity/..%2f..%2fserver"] {
        assert!(srv.call("GET", &format!("/admin/config/doc/{bad}"), &root, None).await.0 >= 400, "{bad}");
    }

    // A new entity with its access rule and an e-mail template, in one step.
    let mut rules: Value = serde_json::from_str(&file("rules.json").unwrap()).unwrap();
    let extra = admin_rules(&["mt_note"])["rule"].as_array().unwrap().clone();
    rules["rule"].as_array_mut().unwrap().extend(extra);
    let note = entity("mt_note", &[("text", "varchar(50)")], json!({ "action_triggers": [
        { "name": "t", "event": "on_create", "actions": [{ "type": "email", "to": "a@x.id", "subject": "s", "template": "note" }] }
    ] }));
    let set = json!({ "changes": { "entity/mt_note": note, "rules": rules, "email/note": "<p>{parent.text}</p>" }, "note": "notes" });
    let mut trial = set.clone();
    trial["dry_run"] = json!(true);
    let done = srv.ok("POST", "/admin/config", &root, Some(trial)).await;
    assert!(done["dry_run"] == true && file("entity/mt_note.json").is_err(), "{done}");
    let done = srv.ok("POST", "/admin/config", &root, Some(set)).await;
    assert_eq!((done["change"].as_i64(), &done["reload"]["added"]), (Some(1), &json!(["mt_note"])), "{done}");
    srv.ok("POST", "/mt_note", &root, Some(json!({ "text": "hello" }))).await;

    // A change that does not hold together leaves everything alone.
    let mut broken = note_with(json!({ "get": { "columns": ["id", "nope"] } }));
    for (set, why) in [
        (json!({ "changes": { "entity/mt_note": broken.clone() } }), "nope"),
        (json!({ "changes": { "email/note": null } }), "email/note.html"),
        (json!({ "changes": { "entity/mt_customer": null, "routes": serde_json::from_str::<Value>(&routes_before).unwrap() } }), "mt_customer"),
    ] {
        let (code, reply) = srv.call("POST", "/admin/config", &root, Some(set)).await;
        assert!(code == 422 && reply.to_string().contains(why), "{code} {reply}");
    }
    broken = note_with(json!({ "label": "Notes" }));
    let (code, reply) = srv.call("POST", "/admin/config", &root, Some(json!({ "changes": { "entity/mt_note": broken.clone() }, "base": 0 }))).await;
    assert_eq!((code, reply["code"].as_str()), (409, Some("version_conflict")), "{reply}");
    for bad in [json!({ "changes": { "entity/../x": {} } }), json!({ "changes": { "rules": null } }), json!({ "changes": { "entity/a": "text" } }), json!({ "changes": {} })] {
        assert_eq!(srv.call("POST", "/admin/config", &root, Some(bad.clone())).await.0, 400, "{bad}");
    }
    let done = srv.ok("POST", "/admin/config", &root, Some(json!({ "changes": { "entity/mt_note": broken }, "base": 1 }))).await;
    assert_eq!(done["change"], 2);
    assert_eq!(srv.ok("GET", "/meta/mt_note", &root, None).await["label"], "Notes");

    let list = srv.ok("GET", "/admin/config/history", &root, None).await;
    assert_eq!((list.as_array().unwrap().len(), list[1]["note"].as_str(), list[1]["actor_id"].as_str()), (2, Some("notes"), Some("1")), "{list}");
    let one = srv.ok("GET", "/admin/config/history/2", &root, None).await;
    assert_eq!(one["changes"]["entity/mt_note"]["after"]["label"], "Notes", "{one}");

    // Back to change 1, then to the beginning.
    srv.ok("POST", "/admin/config/rollback", &root, Some(json!({ "to": 1 }))).await;
    assert_eq!(srv.ok("GET", "/meta/mt_note", &root, None).await["label"], "Mt note");
    let done = srv.ok("POST", "/admin/config/rollback", &root, Some(json!({ "to": 0 }))).await;
    assert_eq!((&done["reload"]["removed"], file("routes.json").unwrap()), (&json!(["mt_note"]), routes_before), "{done}");
    assert!(file("entity/mt_note.json").is_err() && file("email/note.html").is_err());
    assert_eq!(srv.call("GET", "/mt_note", &root, None).await.0, 404);

    let sales = token("5", "sales/127", "");
    for (method, path) in [("GET", "/admin/config"), ("GET", "/admin/config/doc/rules"), ("GET", "/admin/config/history"), ("POST", "/admin/config")] {
        let body = (method == "POST").then(|| json!({ "changes": { "email/x": "y" } }));
        assert_eq!(srv.call(method, path, &sales, body).await.0, 403, "{method} {path}");
    }
}

fn note_with(extra: Value) -> Value {
    entity("mt_note", &[("text", "varchar(50)")], extra)
}

#[tokio::test]
async fn configuration_is_read_only_by_default() {
    let srv = server(false).await;
    let set = json!({ "changes": { "email/x": "<p>x</p>" } });
    let (code, reply) = srv.call("POST", "/admin/config", &admin(), Some(set)).await;
    assert!(code == 403 && reply.to_string().contains("CONFIG_API_WRITE"), "{code} {reply}");
}

//! `row_scope`: a caller reads and writes only its own rows, on every path.

mod common;

use common::{Spec, TestServer, admin_rules, entity, token, token_with};
use serde_json::{Value, json};

fn admin() -> String {
    token("1", "admin/127", "")
}

fn sales(id: &str, branch: Value) -> String {
    token_with(id, "sales/127", "", json!({ "branch_id": branch }))
}

/// Give `role` every method of every route, optionally limited to some rows.
fn grant(rules: &mut Value, role: &str, only: impl Fn(&str, &str) -> Option<Value>) {
    for rule in rules["rule"].as_array_mut().unwrap() {
        let path = rule["match"].as_str().unwrap().to_string();
        for method in ["GET", "POST", "PUT", "PATCH", "DELETE", "TRACE"] {
            let mut allow = json!({ "method": method, "permission_id": method, "allowed_fields": [], "if": { "eq": ["$user.role", role] } });
            if let Some(filter) = only(&path, method) {
                allow["row_scope"] = filter;
            }
            rule["allows"].as_array_mut().unwrap().push(allow);
        }
    }
}

fn names(rows: &Value, field: &str) -> Vec<String> {
    let mut v: Vec<String> = rows.as_array().unwrap().iter().map(|r| r[field].as_str().unwrap().to_string()).collect();
    v.sort();
    v
}

async fn branch_server() -> TestServer {
    let order = entity(
        "rs_order",
        &[("branch_id", "bigint"), ("name", "varchar(20)")],
        json!({
            "redis": { "ttl": 60 },
            "row_scope": { "filter": { "branch_id": "{user.branch_id}" }, "except_roles": ["admin"] },
            "details": [{ "field": "lines", "target_table": "rs_line", "foreign_key_column": "order_id", "update_strategy": "replace" }],
            "trace": { "enable_method": true, "insert_into": "rs_line", "column_inserts": ["sku"], "column_selects": ["name"], "column_conflicts": ["id"] },
            "audit_trail": { "enabled": true, "readers": ["sales"] }
        }),
    );
    let line = entity("rs_line", &[("order_id", "bigint"), ("sku", "varchar(20)")], json!({}));
    let copy = entity("rs_copy", &[("order_id", "bigint")], json!({
        "action_triggers": [{ "name": "touch", "event": "on_create", "actions": [
            { "type": "update_via_route", "route": "rs_order", "as_caller": true, "id": "{parent.order_id}", "body": { "name": "touched" } }
        ] }]
    }));
    let mut rules = admin_rules(&["rs_order", "rs_line", "rs_copy"]);
    grant(&mut rules, "sales", |_, _| None);
    TestServer::start(Spec { entities: vec![("rs_order", order), ("rs_line", line), ("rs_copy", copy)], rules, ..Default::default() }).await
}

#[tokio::test]
async fn entity_scope_holds_on_every_path() {
    let srv = branch_server().await;
    let (one, two) = (sales("11", json!(1)), sales("12", json!("2")));
    // The column is set for the caller; another branch is refused.
    let a = srv.ok("POST", "/rs_order", &one, Some(json!({ "name": "a", "lines": [{ "sku": "x" }] }))).await;
    assert_eq!(a["branch_id"], 1, "{a}");
    srv.ok("POST", "/rs_order", &two, Some(json!({ "name": "b" }))).await;
    assert_eq!(srv.call("POST", "/rs_order", &one, Some(json!({ "name": "x", "branch_id": 2 }))).await.0, 403);

    // List (cached per scope), count, one record, export.
    for _ in 0..2 {
        assert_eq!(names(&srv.ok("GET", "/rs_order", &one, None).await, "name"), ["a"]);
        assert_eq!(names(&srv.ok("GET", "/rs_order", &two, None).await, "name"), ["b"]);
        assert_eq!(names(&srv.ok("GET", "/rs_order", &admin(), None).await, "name"), ["a", "b"]);
    }
    let (_, page) = srv.call("GET", "/rs_order?limit=1&count=true", &one, None).await;
    assert_eq!(page["total_data"], 1, "{page}");
    assert_eq!(srv.call("GET", "/rs_order/1", &one, None).await.0, 200);
    assert_eq!(srv.call("GET", "/rs_order/2", &one, None).await.0, 404);
    let (_, csv) = srv.call("GET", "/export/rs_order?type=csv", &two, None).await;
    let csv = csv.as_str().unwrap();
    assert!(csv.contains(",b") && !csv.contains(",a"), "{csv}");

    // Writes: a foreign record does not exist, an own one cannot be given away.
    assert_eq!(srv.call("PUT", "/rs_order/2", &one, Some(json!({ "name": "x" }))).await.0, 404);
    assert_eq!(srv.call("DELETE", "/rs_order/2", &one, None).await.0, 404);
    assert_eq!(srv.call("PUT", "/rs_order/1", &one, Some(json!({ "branch_id": 2 }))).await.0, 403);
    srv.ok("PUT", "/rs_order/1", &one, Some(json!({ "name": "a2" }))).await;
    let (status, body) = srv.import_csv("rs_order", &one, "name\nimported\n").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(names(&srv.ok("GET", "/rs_order", &one, None).await, "name"), ["a2", "imported"]);
    let (status, body) = srv.import_csv("rs_order", &one, "name,branch_id\nz,2\n").await;
    assert_eq!(status, 403, "{body}");
    assert_eq!(srv.call("TRACE", "/rs_order", &one, None).await.0, 403);

    // A route action run as the caller stays within its rows.
    assert!(srv.call("POST", "/rs_copy", &one, Some(json!({ "order_id": 2 }))).await.0 >= 400);
    srv.ok("POST", "/rs_copy", &one, Some(json!({ "order_id": 1 }))).await;
    assert_eq!(names(&srv.ok("GET", "/rs_order", &admin(), None).await, "name"), ["b", "imported", "touched"]);

    // Audit rows of own records only.
    assert_eq!(srv.call("GET", "/audit_trail", &one, None).await.0, 403);
    assert_eq!(srv.call("GET", "/audit_trail?entity.eq=rs_order&record_id.eq=2", &one, None).await.0, 403);
    assert_eq!(srv.call("GET", "/audit_trail?entity.eq=rs_order&record_id.eq=1", &one, None).await.0, 200);

    // No claim: no rows, whatever the token's roles.
    let nobody = token("13", "sales/127", "");
    assert_eq!(srv.ok("GET", "/rs_order", &nobody, None).await, json!([]));
    assert_eq!(srv.call("POST", "/rs_order", &nobody, Some(json!({ "name": "x" }))).await.0, 403);
    // Several values: nothing to fill in, any of them accepted.
    let both = sales("14", json!([1, 2]));
    assert_eq!(srv.ok("GET", "/rs_order", &both, None).await.as_array().unwrap().len(), 3);
    assert_eq!(srv.call("POST", "/rs_order", &both, Some(json!({ "name": "x" }))).await.0, 403);
    srv.ok("POST", "/rs_order", &both, Some(json!({ "name": "x", "branch_id": 2 }))).await;
}

#[tokio::test]
async fn rule_scopes_add_up() {
    let doc = entity("rs_doc", &[("dept", "varchar(20)"), ("name", "varchar(20)")], json!({}));
    let mut rules = admin_rules(&["rs_doc"]);
    grant(&mut rules, "staff", |_, m| (m != "POST").then(|| json!({ "created_by_id": "{user.id}" })));
    grant(&mut rules, "head", |_, m| (m == "GET").then(|| json!([{ "dept": { "in": "{user.custom}" } }, { "dept": null }])));
    let srv = TestServer::start(Spec { entities: vec![("rs_doc", doc)], rules, ..Default::default() }).await;
    let (ann, bob) = (token("21", "staff/127", ""), token("22", "staff/127", ""));
    srv.ok("POST", "/rs_doc", &ann, Some(json!({ "name": "ann", "dept": "0010" }))).await;
    srv.ok("POST", "/rs_doc", &bob, Some(json!({ "name": "bob", "dept": "20" }))).await;
    srv.ok("POST", "/rs_doc", &bob, Some(json!({ "name": "free" }))).await;

    let seen = async |tok: &str| names(&srv.ok("GET", "/rs_doc", tok, None).await, "name");
    assert_eq!(seen(&ann).await, ["ann"]);
    assert_eq!(seen(&bob).await, ["bob", "free"]);
    assert_eq!(seen(&token("23", "head/127", "0010, 30")).await, ["ann", "free"]);
    assert_eq!(seen(&token("23", "head/127", "10")).await, ["free"]);
    // Both roles: the rows of either; one entry without a scope opens all.
    assert_eq!(seen(&token("22", "staff/127,head/127", "0010")).await, ["ann", "bob", "free"]);
    assert_eq!(seen(&token("21", "staff/127,admin/127", "")).await, ["ann", "bob", "free"]);
    assert_eq!(srv.call("PUT", "/rs_doc/1", &bob, Some(json!({ "name": "x" }))).await.0, 404);
    srv.ok("PUT", "/rs_doc/1", &ann, Some(json!({ "name": "ann2" }))).await;
}

#[tokio::test]
async fn hidden_lines_survive_a_save_of_the_document() {
    let doc = entity("rs_doc", &[("name", "varchar(20)")], json!({
        "details": [{ "field": "lines", "target_table": "rs_line", "foreign_key_column": "doc_id", "update_strategy": "replace" }]
    }));
    let line = entity("rs_line", &[("doc_id", "bigint"), ("dept", "varchar(20)")], json!({
        "row_scope": { "filter": { "dept": "{user.custom}" }, "except_roles": ["admin"] }
    }));
    let mut rules = admin_rules(&["rs_doc", "rs_line"]);
    grant(&mut rules, "staff", |_, _| None);
    let srv = TestServer::start(Spec { entities: vec![("rs_doc", doc), ("rs_line", line)], rules, ..Default::default() }).await;
    let a = token("31", "staff/127", "A");
    srv.ok("POST", "/rs_doc", &admin(), Some(json!({ "name": "d", "lines": [{ "dept": "A" }, { "dept": "B" }] }))).await;
    srv.ok("POST", "/rs_doc", &a, Some(json!({ "name": "own", "lines": [{ "dept": "A" }] }))).await;
    assert_eq!(srv.call("POST", "/rs_doc", &a, Some(json!({ "name": "own", "lines": [{ "dept": "B" }] }))).await.0, 403);

    assert_eq!(names(&srv.ok("GET", "/rs_doc/1", &a, None).await[0]["lines"], "dept"), ["A"]);
    assert_eq!(srv.call("PUT", "/rs_doc/1", &a, Some(json!({ "lines": [{ "dept": "A" }] }))).await.0, 403);
    srv.ok("PUT", "/rs_doc/1", &a, Some(json!({ "name": "d2" }))).await;
    srv.ok("PUT", "/rs_doc/2", &a, Some(json!({ "lines": [{ "dept": "A" }, { "dept": "A" }] }))).await;
    assert_eq!(names(&srv.ok("GET", "/rs_doc/1", &admin(), None).await[0]["lines"], "dept"), ["A", "B"]);
}

#[tokio::test]
async fn a_wrong_scope_stops_the_boot() {
    let doc = entity("rs_doc", &[("name", "varchar(20)")], json!({ "row_scope": { "filter": { "nope": "{user.id}" } } }));
    let mut rules = admin_rules(&["rs_doc"]);
    grant(&mut rules, "staff", |_, _| Some(json!({ "name": "{record.name}" })));
    let log = TestServer::try_start(Spec { entities: vec![("rs_doc", doc)], rules, ..Default::default() }).await.err().expect("must not boot");
    assert!(log.contains("'nope' is not a column") && log.contains("unknown placeholder {record.name}"), "{log}");
}

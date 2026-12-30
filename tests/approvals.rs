//! `state_machine.transitions[].approval`, `/tasks`, `/<route>/{id}/transitions`.

mod common;

use common::{Spec, TestServer, admin_rules, entity, token};
use serde_json::{Value, json};

const ROLES: [&str; 4] = ["buyer", "manager", "finance", "viewer"];

async fn server() -> TestServer {
    let order = entity(
        "ap_order",
        &[("status", "varchar(20)"), ("total", "decimal(18,2)"), ("notes", "varchar(100)"), ("version", "bigint"), ("region", "varchar(10)")],
        json!({
            "details": [{ "field": "items", "target_table": "ap_item", "foreign_key_column": "order_id", "update_strategy": "upsert" }],
            "row_scope": { "filter": [{ "region": "{user.custom}" }, { "region": null }], "except_roles": ["admin"] },
            "audit_trail": { "enabled": true },
            "put": { "columns": ["status", "total*", "notes"] },
            "action_triggers": [{ "name": "log", "event": "on_update", "condition": { "field": "status", "to": "APPROVED" }, "actions": [
                { "type": "insert", "target_table": "ap_log", "values": { "order_id": "{parent.id}", "by_id": "{user.id}" } }
            ] }],
            "state_machine": { "field": "status", "initial": "DRAFT", "transitions": [
                { "from": "DRAFT", "to": "SUBMITTED", "roles": ["buyer"], "require_columns": ["total"] },
                { "from": "SUBMITTED", "to": "APPROVED", "roles": ["nobody"], "not_same_as": ["created_by_id"], "approval": {
                    "reject_to": "DRAFT",
                    "ignore_columns": ["notes"],
                    "steps": [
                        { "name": "manager", "roles": ["manager"], "due_hours": 24 },
                        { "name": "finance", "roles": ["finance"], "when": "total > 1000", "min": 2 }
                    ]
                } },
                { "from": "SUBMITTED", "to": "DRAFT", "roles": ["buyer"], "require_reason": true }
            ] }
        }),
    );
    let item = entity("ap_item", &[("order_id", "bigint"), ("sku", "varchar(20)"), ("qty", "int")], json!({}));
    let log = entity("ap_log", &[("order_id", "bigint"), ("by_id", "bigint")], json!({}));
    let mut rules = admin_rules(&["ap_order", "ap_item", "ap_log"]);
    for rule in rules["rule"].as_array_mut().unwrap() {
        for role in ROLES {
            for method in ["GET", "POST", "PUT", "DELETE"] {
                if role != "buyer" && method != "GET" {
                    continue;
                }
                rule["allows"].as_array_mut().unwrap().push(
                    json!({ "method": method, "permission_id": method, "allowed_fields": [], "if": { "eq": ["$user.role", role] } }),
                );
            }
        }
    }
    TestServer::start(Spec { entities: vec![("ap_order", order), ("ap_item", item), ("ap_log", log)], rules, ..Default::default() }).await
}

async fn submit(srv: &TestServer, buyer: &str, total: f64) -> String {
    let body = json!({ "total": total, "region": "W", "items": [{ "sku": "a", "qty": 1 }] });
    let id = srv.ok("POST", "/ap_order", buyer, Some(body)).await["id"].to_string().trim_matches('"').to_string();
    srv.ok("PUT", &format!("/ap_order/{id}"), buyer, Some(json!({ "status": "SUBMITTED", "total": total }))).await;
    id
}

async fn tasks(srv: &TestServer, tok: &str) -> Vec<Value> {
    srv.ok("GET", "/tasks", tok, None).await.as_array().unwrap().clone()
}

async fn answer(srv: &TestServer, tok: &str, task: &Value, decision: &str, note: Option<&str>) -> (u16, Value) {
    srv.call("POST", &format!("/tasks/{}", task["id"]), tok, Some(json!({ "decision": decision, "note": note }))).await
}

async fn status(srv: &TestServer, id: &str) -> String {
    let rows = srv.ok("GET", &format!("/ap_order/{id}"), &token("1", "admin/127", ""), None).await;
    rows[0]["status"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn steps_run_in_order_and_the_last_one_moves_the_record() {
    let srv = server().await;
    let buyer = token("10", "buyer/127", "W");
    let manager = token("20", "manager/127", "W");
    let small = submit(&srv, &buyer, 500.0).await;
    let large = submit(&srv, &buyer, 5000.0).await;

    // Nobody walks around it, not even a role that may take the transition.
    let (code, body) = srv.call("PUT", &format!("/ap_order/{small}"), &token("1", "admin/127,nobody/127,buyer/127", "W"), Some(json!({ "status": "APPROVED", "total": 1 }))).await;
    assert_eq!(code, 403, "{body}");
    assert!(body["message"].as_str().unwrap().contains("needs an approval"), "{body}");

    let mine = tasks(&srv, &manager).await;
    assert_eq!(mine.len(), 2, "{mine:?}");
    assert_eq!((mine[0]["record_id"].as_str(), mine[0]["step"].as_str(), mine[0]["overdue"].as_bool()), (Some(small.as_str()), Some("manager"), Some(false)));
    assert!(!mine[0]["due_at"].is_null() && mine[0]["record"]["region"] == "W", "{}", mine[0]);
    // Not for other roles, other regions, or the person who made the order.
    assert!(tasks(&srv, &token("30", "finance/127", "W")).await.is_empty());
    assert!(tasks(&srv, &token("21", "manager/127", "E")).await.is_empty());
    assert!(tasks(&srv, &token("10", "manager/127", "W")).await.is_empty());
    assert_eq!(answer(&srv, &token("21", "manager/127", "E"), &mine[0], "approve", None).await.0, 404);
    assert_eq!(answer(&srv, &token("10", "manager/127", "W"), &mine[0], "approve", None).await.0, 403);
    assert_eq!(answer(&srv, &token("31", "viewer/127", "W"), &mine[0], "approve", None).await.0, 403);

    let (code, body) = answer(&srv, &manager, &mine[0], "approve", Some("fine")).await;
    assert_eq!((code, body["data"]["record_status"].as_str()), (200, Some("APPROVED")), "{body}");
    let (code, body) = answer(&srv, &manager, &mine[0], "approve", None).await;
    assert!((code, body["code"].as_str()) == (409, Some("task_closed")), "{body}");

    let (code, body) = answer(&srv, &manager, &mine[1], "approve", None).await;
    assert_eq!((code, body["data"]["record_status"].as_str()), (200, Some("SUBMITTED")), "{body}");
    // The second step asks two people of finance; the manager has answered already.
    let both = token("20", "manager/127,finance/127", "W");
    assert!(tasks(&srv, &both).await.is_empty());
    let (f1, f2) = (token("30", "finance/127", "W"), token("31", "finance/127", "W"));
    let task = tasks(&srv, &f1).await.remove(0);
    assert_eq!(answer(&srv, &f1, &task, "approve", None).await.1["data"]["task_status"], "pending");
    assert_eq!(answer(&srv, &f1, &task, "approve", None).await.0, 403);
    // Two answers at once count once each.
    let f3 = token("32", "finance/127", "W");
    let (a, b) = tokio::join!(answer(&srv, &f2, &task, "approve", None), answer(&srv, &f3, &task, "approve", None));
    let mut codes = [a.0, b.0];
    codes.sort();
    assert_eq!(codes, [200, 409], "{a:?} {b:?}");
    assert_eq!(status(&srv, &large).await, "APPROVED");

    // Triggers ran once per order, as the last approver; the history names everybody.
    let log = srv.ok("GET", "/ap_log", &buyer, None).await;
    assert_eq!(log.as_array().unwrap().len(), 2, "{log}");
    assert_eq!(log[0]["by_id"], 20, "{log}");
    let history = srv.ok("GET", &format!("/ap_order/{large}/approvals"), &buyer, None).await;
    let answers: Vec<usize> = history[0]["tasks"].as_array().unwrap().iter().map(|t| t["answers"].as_array().unwrap().len()).collect();
    assert_eq!(answers, [1, 2], "{history}");
    let audit = srv.ok("GET", "/audit_trail?entity.eq=ap_order&action.eq=APPROVE", &token("1", "admin/127", ""), None).await;
    assert!(audit.as_array().unwrap().iter().any(|r| r["reason"] == "fine" && r["new_value"] == "APPROVED"), "{audit}");
}

#[tokio::test]
async fn a_changed_document_starts_again() {
    let srv = server().await;
    let (buyer, manager) = (token("10", "buyer/127", "W"), token("20", "manager/127", "W"));
    let id = submit(&srv, &buyer, 500.0).await;
    let path = format!("/ap_order/{id}");
    let first = tasks(&srv, &manager).await.remove(0);
    // An ignored column changes nothing; a business column opens new tasks.
    srv.ok("PUT", &path, &buyer, Some(json!({ "notes": "n", "total": 500.0 }))).await;
    assert_eq!(tasks(&srv, &manager).await[0]["id"], first["id"]);
    srv.ok("PUT", &path, &buyer, Some(json!({ "total": 900.0 }))).await;
    let second = tasks(&srv, &manager).await.remove(0);
    assert_ne!(second["id"], first["id"]);
    assert_eq!(answer(&srv, &manager, &first, "approve", None).await.0, 409);

    // A line changed behind the document's back is found when somebody answers.
    let line = srv.ok("GET", "/ap_item", &buyer, None).await[0]["id"].to_string();
    srv.ok("PUT", &format!("/ap_item/{line}"), &buyer, Some(json!({ "qty": 99 }))).await;
    let (code, body) = answer(&srv, &manager, &second, "approve", None).await;
    assert_eq!((code, body["code"].as_str()), (409, Some("document_changed")), "{body}");
    assert_eq!(status(&srv, &id).await, "SUBMITTED");
    let third = tasks(&srv, &manager).await.remove(0);

    // Rejection needs a note and sends the record back; submitting again opens a new round.
    assert_eq!(answer(&srv, &manager, &third, "reject", None).await.0, 400);
    let (code, body) = answer(&srv, &manager, &third, "reject", Some("too many")).await;
    assert_eq!((code, body["data"]["record_status"].as_str()), (200, Some("DRAFT")), "{body}");
    assert!(tasks(&srv, &manager).await.is_empty());
    srv.ok("PUT", &path, &buyer, Some(json!({ "status": "SUBMITTED", "total": 900.0 }))).await;
    assert_eq!(tasks(&srv, &manager).await.len(), 1);
    let history = srv.ok("GET", &format!("{path}/approvals"), &buyer, None).await;
    assert_eq!(history.as_array().unwrap().len(), 4, "{history}");
    assert_eq!(history[1]["tasks"][0]["answers"][0]["note"], "too many", "{history}");

    // Starting twice changes nothing; deleting the record closes its tasks.
    srv.ok("POST", &format!("{path}/approvals"), &buyer, None).await;
    assert_eq!(tasks(&srv, &manager).await.len(), 1);
    srv.ok("DELETE", &path, &buyer, None).await;
    assert!(tasks(&srv, &manager).await.is_empty());
}

#[tokio::test]
async fn a_delegate_answers_for_somebody() {
    let srv = server().await;
    let (buyer, manager) = (token("10", "buyer/127", "W"), token("20", "manager/127", "W"));
    let stand_in = token("40", "viewer/127", "W");
    let id = submit(&srv, &buyer, 500.0).await;
    assert!(tasks(&srv, &stand_in).await.is_empty());
    let bad = json!({ "delegate_id": 20, "until": "2999-01-01" });
    assert_eq!(srv.call("POST", "/tasks/delegations", &manager, Some(bad)).await.0, 400);
    for (who, until) in [(40, "2999-01-01"), (10, "2999-01-01")] {
        srv.ok("POST", "/tasks/delegations", &manager, Some(json!({ "delegate_id": who, "until": until }))).await;
    }
    // The person who made the order stays excluded, also as a stand-in.
    assert!(tasks(&srv, &buyer).await.is_empty());
    let task = tasks(&srv, &stand_in).await.remove(0);
    assert_eq!(task["on_behalf_of"], "20", "{task}");

    let given = srv.ok("GET", "/tasks/delegations", &manager, None).await;
    assert_eq!(given.as_array().unwrap().len(), 2, "{given}");
    let end = format!("/tasks/delegations/{}", given[0]["id"]);
    assert_eq!(srv.call("DELETE", &end, &stand_in, None).await.0, 404);
    srv.ok("DELETE", &end, &manager, None).await;
    assert!(tasks(&srv, &stand_in).await.is_empty());
    assert_eq!(answer(&srv, &stand_in, &task, "approve", None).await.0, 403);

    srv.ok("POST", "/tasks/delegations", &manager, Some(json!({ "delegate_id": "40", "until": "2999-01-01" }))).await;
    assert_eq!(answer(&srv, &stand_in, &task, "approve", None).await.0, 200);
    let history = srv.ok("GET", &format!("/ap_order/{id}/approvals"), &buyer, None).await;
    let reply = &history[0]["tasks"][0]["answers"][0];
    assert_eq!((reply["actor_id"].as_str(), reply["on_behalf_of"].as_str()), (Some("40"), Some("20")), "{history}");
}

#[tokio::test]
async fn transitions_tell_what_the_caller_can_do() {
    let srv = server().await;
    let (buyer, manager) = (token("10", "buyer/127", "W"), token("20", "manager/127", "W"));
    let draft = srv.ok("POST", "/ap_order", &buyer, Some(json!({ "region": "W" }))).await["id"].to_string();
    let draft = draft.trim_matches('"');
    let got = srv.ok("GET", &format!("/ap_order/{draft}/transitions"), &buyer, None).await;
    assert_eq!(got["current"], "DRAFT", "{got}");
    assert_eq!(got["transitions"], json!([{ "to": "SUBMITTED", "allowed": true, "missing_columns": ["total"] }]));
    let got = srv.ok("GET", &format!("/ap_order/{draft}/transitions"), &manager, None).await;
    assert_eq!(got["transitions"][0]["allowed"], false, "{got}");

    let id = submit(&srv, &buyer, 5000.0).await;
    let got = srv.ok("GET", &format!("/ap_order/{id}/transitions"), &buyer, None).await;
    let by_target = |to: &str| got["transitions"].as_array().unwrap().iter().find(|t| t["to"] == to).unwrap().clone();
    assert_eq!(by_target("APPROVED")["allowed"], false, "{got}");
    assert_eq!(by_target("APPROVED")["approval"].as_array().unwrap().len(), 2, "{got}");
    assert!(by_target("DRAFT")["allowed"] == true && by_target("DRAFT")["require_reason"].is_object(), "{got}");
    assert_eq!(srv.call("GET", &format!("/ap_order/{id}/transitions"), &token("5", "buyer/127", "E"), None).await.0, 404);
}

#[tokio::test]
async fn an_entity_named_tasks_keeps_its_route() {
    let tasks = entity("ap_tasks", &[("name", "varchar(20)")], json!({}));
    let srv = TestServer::start(Spec { entities: vec![("tasks", tasks)], ..Default::default() }).await;
    let admin = token("1", "admin/127", "");
    srv.ok("POST", "/tasks", &admin, Some(json!({ "name": "mine" }))).await;
    assert_eq!(srv.ok("GET", "/tasks/1", &admin, None).await[0]["name"], "mine");
    assert_eq!(srv.ok("GET", "/approvals", &admin, None).await, json!([]));
}

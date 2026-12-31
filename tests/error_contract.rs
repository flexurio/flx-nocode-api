//! One error shape with a stable `code`, whoever answered.

mod common;

use common::{Spec, TestServer, admin_rules, entity, token};
use serde_json::{Value, json};

#[tokio::test]
async fn every_error_has_the_same_shape() {
    let item = entity("ec_item", &[("code", "varchar(20)"), ("parent_id", "bigint"), ("version", "bigint")], json!({
        "indexes": [{ "name": "uq_ec_item_code", "columns": ["code"], "unique": true }],
        "validations": [{ "expr": "code != 'bad'", "message": "bad code" }]
    }));
    let srv = TestServer::start(Spec {
        entities: vec![("ec_item", item)],
        rules: admin_rules(&["ec_item"]),
        env: vec![("RATE_LIMIT_ALL_PER_SEC", "40".to_string())],
        ..Default::default()
    })
    .await;
    let admin = token("1", "admin/127", "");
    let create = |code: &str| Some(json!({ "code": code }));
    srv.ok("POST", "/ec_item", &admin, create("a")).await;

    let check = |what: &str, (status, body): (u16, Value), want: u16, code: &str| {
        assert_eq!((status, body["code"].as_str()), (want, Some(code)), "{what}: {body}");
        assert_eq!(body["success"], false, "{what}: {body}");
        assert!(body["message"].as_str().is_some_and(|m| !m.is_empty()), "{what}: {body}");
        assert!(body["request_id"].as_str().is_some_and(|m| !m.is_empty()), "{what}: {body}");
        assert!(body.get("data").is_some() && body.get("total_data").is_some(), "{what}: {body}");
    };
    check("no token", srv.call("GET", "/ec_item", "", None).await, 401, "unauthenticated");
    check("bad token", srv.call("GET", "/ec_item", "nonsense", None).await, 401, "unauthenticated");
    let clerk = token("2", "clerk/1", "");
    let (status, body) = srv.call("GET", "/ec_item", &clerk, None).await;
    let code = body["code"].as_str().unwrap_or_default().to_string();
    assert!(matches!((status, code.as_str()), (401, "access_denied") | (403, "forbidden")), "{body}");
    check("admin only", srv.call("POST", "/admin/reload", &clerk, None).await, 403, "forbidden");
    check("missing record", srv.call("PUT", "/ec_item/99", &admin, create("x")).await, 404, "not_found");
    check("missing route", srv.call("GET", "/ec_nothing", &admin, None).await, 404, "not_found");
    check("validation", srv.call("POST", "/ec_item", &admin, create("bad")).await, 400, "validation_failed");
    check("duplicate", srv.call("POST", "/ec_item", &admin, create("a")).await, 409, "duplicate");
    let broken = srv.http.post(srv.url("/ec_item")).bearer_auth(&admin).header("content-type", "application/json").body("{ nope");
    check("broken JSON", srv.send(broken).await, 400, "bad_request");
    let stale = srv.http.put(srv.url("/ec_item/1")).bearer_auth(&admin).header("If-Match", "77").json(&json!({ "code": "b" }));
    check("stale version", srv.send(stale).await, 409, "version_conflict");

    let mut limited = None;
    for _ in 0..400 {
        let res = srv.call("POST", "/ec_item", &admin, create("a")).await;
        if res.0 == 429 {
            limited = Some(res);
            break;
        }
    }
    check("rate limit", limited.expect("the limit was never reached"), 429, "rate_limited");
}

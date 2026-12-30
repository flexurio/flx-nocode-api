//! `get.aggregate` (`?group_by=&agg=`) and report routes.

mod common;

use common::{Spec, TestServer, admin_rules, entity, token};
use serde_json::{Value, json};

fn report() -> Value {
    json!({
        "columns": [
            { "name": "region", "type_data": "varchar(10)" },
            { "name": "orders", "type_data": "bigint" },
            { "name": "amount", "type_data": "decimal(18,2)" }
        ],
        "get": { "parameters": ["region.eq", "amount.gte"], "order_by": ["region"], "aggregate": { "measures": ["amount"] } },
        "report": {
            "sql": "SELECT region, COUNT(*) AS orders, SUM(total) AS amount FROM rp_sale WHERE deleted_at IS NULL AND order_date >= {param.from} AND ({param.status} IS NULL OR status = {param.status}) GROUP BY region",
            "parameters": [{ "name": "from", "type": "date", "required": true }, { "name": "status" }]
        }
    })
}

async fn server() -> TestServer {
    let sale = entity(
        "rp_sale",
        &[("region", "varchar(10)"), ("status", "varchar(10)"), ("order_date", "date"), ("total", "decimal(18,2)"), ("cost", "decimal(18,2)")],
        json!({
            "row_scope": { "filter": { "region": "{user.custom}" }, "except_roles": ["admin"] },
            "get": { "aggregate": { "group_by": ["status", "region", "month(order_date)"], "measures": ["total", "cost"] } }
        }),
    );
    let mine = json!({
        "columns": [{ "name": "region", "type_data": "varchar(10)" }, { "name": "total", "type_data": "decimal(18,2)" }],
        "get": { "order_by": ["total"] },
        "report": {
            "sql": "SELECT region, total FROM rp_sale WHERE region = {user.custom} AND status = {param.status}",
            "parameters": [{ "name": "status", "default_expr": "if(user.custom = 'E', 'OPEN', 'PAID')" }]
        }
    });
    let scoped = json!({
        "columns": [{ "name": "region", "type_data": "varchar(10)" }, { "name": "total", "type_data": "decimal(18,2)" }],
        "row_scope": { "filter": { "region": "{user.custom}" } },
        "report": { "sql": "SELECT region, total FROM rp_sale" }
    });
    let mut rules = admin_rules(&["rp_sale", "rp_by_region", "rp_mine", "rp_scoped"]);
    for rule in rules["rule"].as_array_mut().unwrap() {
        rule["allows"].as_array_mut().unwrap().push(json!({
            "method": "GET", "permission_id": "GET", "allowed_fields": ["id", "region", "status", "order_date", "total", "amount", "orders"],
            "if": { "eq": ["$user.role", "sales"] }
        }));
    }
    let validate = rules["rule"][0]["allows"].clone();
    rules["rule"].as_array_mut().unwrap().push(json!({ "match": "/validate/rp_by_region", "allows": validate }));
    let srv = TestServer::start(Spec {
        entities: vec![("rp_sale", sale), ("rp_by_region", report()), ("rp_mine", mine), ("rp_scoped", scoped)],
        rules,
        env: vec![("CONFIG_LINT", "strict".into())],
        ..Default::default()
    })
    .await;
    let root = admin();
    for (region, status, date, total) in [
        ("W", "OPEN", "2026-01-05", 10.5),
        ("W", "PAID", "2026-01-20", 20.0),
        ("W", "PAID", "2026-02-02", 5.25),
        ("E", "OPEN", "2026-02-10", 100.0),
    ] {
        srv.ok("POST", "/rp_sale", &root, Some(json!({ "region": region, "status": status, "order_date": date, "total": total, "cost": 1 }))).await;
    }
    srv
}

fn admin() -> String {
    token("1", "admin/127", "")
}

fn num(v: &Value) -> f64 {
    v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())).unwrap_or_else(|| panic!("not a number: {v}"))
}

#[tokio::test]
async fn totals_of_a_table() {
    let srv = server().await;
    let (root, west) = (admin(), token("7", "sales/127", "W"));

    let rows = srv.ok("GET", "/rp_sale?group_by=status&agg=sum(total),count,avg(total)&sort=-sum_total", &root, None).await;
    assert_eq!(rows.as_array().unwrap().len(), 2, "{rows}");
    assert_eq!((rows[0]["status"].as_str(), num(&rows[0]["sum_total"]), num(&rows[0]["count"])), (Some("OPEN"), 110.5, 2.0), "{rows}");
    assert_eq!((num(&rows[1]["sum_total"]), num(&rows[1]["avg_total"])), (25.25, 12.625), "{rows}");

    // Periods, filters and the row scope of the caller.
    let rows = srv.ok("GET", "/rp_sale?group_by=month(order_date)&agg=sum(total)", &west, None).await;
    let got: Vec<(&str, f64)> = rows.as_array().unwrap().iter().map(|r| (r["order_date_month"].as_str().unwrap(), num(&r["sum_total"]))).collect();
    assert_eq!(got, [("2026-01", 30.5), ("2026-02", 5.25)]);
    let rows = srv.ok("GET", "/rp_sale?agg=count,max(total),count_distinct(status)&status.eq=PAID", &west, None).await;
    assert_eq!((num(&rows[0]["count"]), num(&rows[0]["max_total"]), num(&rows[0]["count_distinct_status"])), (2.0, 20.0, 1.0), "{rows}");
    let rows = srv.ok("GET", "/rp_sale?group_by=month(order_date)&agg=count&limit=1&page=2", &root, None).await;
    assert_eq!((rows.as_array().unwrap().len(), rows[0]["order_date_month"].as_str()), (1, Some("2026-02")), "{rows}");

    // A deleted row does not count.
    let id = srv.ok("GET", "/rp_sale?region.eq=E", &root, None).await[0]["id"].to_string();
    srv.ok("DELETE", &format!("/rp_sale/{}", id.trim_matches('"')), &root, None).await;
    assert_eq!(num(&srv.ok("GET", "/rp_sale?agg=count", &root, None).await[0]["count"]), 3.0);

    let (code, csv) = srv.call("GET", "/export/rp_sale?type=csv&group_by=status&agg=sum(total)", &west, None).await;
    let csv = csv.as_str().unwrap().to_string();
    assert!(code == 200 && csv.contains("sum_total") && csv.contains("25.25") && !csv.contains("2026-"), "{csv}");

    // Only what is listed, and only what the role may read.
    for (path, tok, want) in [
        ("/rp_sale?group_by=total&agg=count", &root, 400),
        ("/rp_sale?agg=sum(id)", &root, 400),
        ("/rp_sale?agg=sum(total)&sort=total", &root, 400),
        ("/rp_scoped?agg=count", &root, 400),
        ("/rp_sale?agg=sum(cost)", &west, 403),
        ("/export/rp_sale?type=csv&agg=sum(cost)", &west, 403),
    ] {
        let (code, body) = srv.call("GET", path, tok, None).await;
        assert_eq!(code, want, "{path}: {body}");
    }
}

#[tokio::test]
async fn report_routes() {
    let srv = server().await;
    let root = admin();
    let (code, body) = srv.call("GET", "/rp_by_region?from=2026-01-01&with_count=true", &root, None).await;
    assert_eq!((code, body["total_data"].as_i64()), (200, Some(2)), "{body}");
    let rows = &body["data"];
    assert_eq!((rows[0]["region"].as_str(), num(&rows[1]["orders"]), num(&rows[1]["amount"])), (Some("E"), 3.0, 35.75), "{body}");

    // Parameters go into the query, filters and paging apply to its result.
    let rows = srv.ok("GET", "/rp_by_region?from=2026-02-01&status=PAID", &root, None).await;
    assert_eq!((rows.as_array().unwrap().len(), num(&rows[0]["amount"])), (1, 5.25), "{rows}");
    let rows = srv.ok("GET", "/rp_by_region?from=2026-01-01&amount.gte=50&sort=-amount&limit=1", &root, None).await;
    assert_eq!((rows.as_array().unwrap().len(), rows[0]["region"].as_str()), (1, Some("E")), "{rows}");
    let rows = srv.ok("GET", "/rp_by_region?from=2026-01-01&agg=sum(amount)", &root, None).await;
    assert_eq!(num(&rows[0]["sum_amount"]), 135.75);
    let (_, csv) = srv.call("GET", "/export/rp_by_region?type=csv&from=2026-01-01&region.eq=W", &root, None).await;
    assert!(csv.as_str().is_some_and(|c| c.contains("35.75") && !c.contains("100")), "{csv}");

    for (path, why) in [
        ("/rp_by_region", "from"),
        ("/rp_by_region?from=soon", "type date"),
        ("/rp_by_region?from=2026-01-01&statuss=PAID", "statuss"),
        ("/export/rp_by_region?type=csv", "from"),
    ] {
        let (code, body) = srv.call("GET", path, &root, None).await;
        assert!(code == 400 && body.to_string().contains(why), "{path}: {code} {body}");
    }

    // The caller's own claims, in the query, in a default and in the row scope.
    let totals = async |path: &str, custom: &str| -> Vec<f64> {
        let rows = srv.ok("GET", path, &token("7", "sales/127", custom), None).await;
        rows.as_array().unwrap().iter().map(|r| num(&r["total"])).collect()
    };
    assert_eq!(totals("/rp_mine", "W").await, [5.25, 20.0]);
    assert_eq!(totals("/rp_mine", "E").await, [100.0]);
    assert_eq!(totals("/rp_mine?status=OPEN", "W").await, [10.5]);
    assert_eq!(totals("/rp_scoped", "E").await, [100.0]);

    // Read-only, and nobody reads it without a rule.
    for method in ["POST", "PUT", "DELETE"] {
        let path = if method == "POST" { "/rp_by_region" } else { "/rp_by_region/1" };
        let (code, body) = srv.call(method, path, &root, Some(json!({ "region": "X" }))).await;
        assert_eq!(code, 405, "{method}: {body}");
    }
    assert_eq!(srv.call("GET", "/rp_mine", &token("9", "guest/127", "W"), None).await.0, 401);
}

#[tokio::test]
async fn a_report_is_checked_and_reloaded() {
    let srv = server().await;
    let root = admin();
    let (code, body) = srv.call("GET", "/validate/rp_by_region", &root, None).await;
    assert_eq!(code, 200, "{body}");

    // The database knows better than the file.
    let mut wrong = report();
    wrong["columns"][2]["name"] = json!("revenue");
    wrong["get"] = json!({});
    srv.write_entity("rp_by_region", &wrong);
    srv.ok("POST", "/admin/reload", &root, None).await;
    let (code, body) = srv.call("GET", "/validate/rp_by_region", &root, None).await;
    assert!(code >= 400 && body.to_string().contains("revenue"), "{code} {body}");

    // A statement that writes never goes into service.
    let mut bad = report();
    bad["report"]["sql"] = json!("DELETE FROM rp_sale");
    srv.write_entity("rp_by_region", &bad);
    let (code, body) = srv.call("POST", "/admin/reload", &root, None).await;
    assert!(code >= 400, "{code} {body}");

    let mut good = report();
    good["report"]["parameters"][0] = json!({ "name": "from", "type": "date", "default": "2026-02-01" });
    srv.write_entity("rp_by_region", &good);
    srv.ok("POST", "/admin/reload", &root, None).await;
    let rows = srv.ok("GET", "/rp_by_region", &root, None).await;
    assert_eq!(num(&rows[1]["amount"]), 5.25, "{rows}");
}

//! What a client reads: pages without gaps, filters by the type of the column, caches that follow
//! every write, files that are complete.

mod common;

use common::{Spec, TestServer, admin_rules, entity, token};
use serde_json::{Value, json};

async fn server() -> TestServer {
    let mut partner = entity("rd_partner", &[("code", "varchar(20)"), ("name", "varchar(60)"), ("due", "date"), ("credit", "decimal(18,2)")], json!({
        "get": { "parameters": ["code.eq", "name.eq", "code.in"] },
        "redis": { "keys": [], "ttl": 300 }
    }));
    partner["columns"][2]["nullable"] = json!(false);
    let order = entity("rd_order", &[("partner_id", "int"), ("qty", "int")], json!({
        "redis": { "keys": [], "ttl": 300 },
        "get": {
            "order_by": ["rd_order.id"],
            "columns": ["rd_order.id", "rd_order.qty", "rd_partner.name AS partner_name"],
            "join_tables": [{ "table": "rd_partner", "columns": ["name"], "logical": "rd_order.partner_id = rd_partner.id", "type_join": "left" }]
        },
        "action_triggers": [{
            "name": "count orders", "event": "on_create",
            "actions": [{ "type": "update", "target_table": "rd_partner", "filter": { "id": "{parent.partner_id}" }, "set": { "credit": "{current} - {parent.qty}" } }]
        }]
    }));
    let report = json!({
        "columns": [{ "name": "total", "type_data": "int" }],
        "redis": { "keys": [], "ttl": 300 },
        "report": { "sql": "SELECT SUM(qty) AS total FROM rd_order WHERE deleted_at IS NULL" }
    });
    TestServer::start(Spec {
        entities: vec![("rd_partner", partner), ("rd_order", order), ("rd_total", report)],
        rules: admin_rules(&["rd_partner", "rd_order", "rd_total"]),
        env: vec![("EXPORT_LIMIT_DEFAULT", "5".into()), ("EXPORT_LIMIT_MAX", "8".into())],
        ..Default::default()
    })
    .await
}

async fn partner(srv: &TestServer, t: &str, code: &str, name: &str, due: Value) {
    srv.ok("POST", "/rd_partner", t, Some(json!({ "code": code, "name": name, "due": due, "credit": 100 }))).await;
}

#[actix_web::test]
async fn pages_have_no_gaps_and_filters_follow_the_column() {
    let srv = server().await;
    let t = token("1", "admin", "A");
    let due = [json!("2026-01-01"), Value::Null, json!("2026-01-01"), json!("2026-01-01"), Value::Null, json!("2026-02-01"), Value::Null];
    for (i, due) in due.iter().enumerate() {
        partner(&srv, &t, &format!("{:04}", i + 1), "PT Maju, Tbk", due.clone()).await;
    }
    partner(&srv, &t, "1", "true", json!("2026-03-01")).await;

    for sort in ["due", "-due", "-name", ""] {
        let mut seen: Vec<i64> = Vec::new();
        let mut after = String::new();
        for _ in 0..10 {
            let url = srv.url(&format!("/rd_partner?limit=2&sort={sort}&after={after}"));
            let res = reqwest::Client::new().get(url).bearer_auth(&t).send().await.unwrap();
            assert_eq!(res.status(), 200, "{sort}");
            let next = res.headers().get("x-next-cursor").map(|v| v.to_str().unwrap().to_string());
            let page: Value = res.json().await.unwrap();
            seen.extend(page["data"].as_array().unwrap().iter().map(|r| r["id"].as_i64().unwrap()));
            match next {
                Some(next) => after = next,
                None => break,
            }
        }
        seen.sort();
        assert_eq!(seen, [1, 2, 3, 4, 5, 6, 7, 8], "sort={sort}");
    }

    let count = async |query: &str| srv.ok("GET", &format!("/rd_partner?{query}"), &t, None).await.as_array().unwrap().len();
    assert_eq!(count("code.eq=1").await, 1, "0001 is another code");
    assert_eq!(count("code.eq=0001").await, 1);
    assert_eq!(count("name.eq=true").await, 1);
    assert_eq!(count("name.eq=PT%20Maju,%20Tbk").await, 7);
    assert_eq!(count("code.eq=0001,0002").await, 2);
    assert_eq!(count("page=2147483647&limit=2000").await, 0);
}

#[actix_web::test]
async fn cached_pages_follow_every_write() {
    let srv = server().await;
    let t = token("1", "admin", "A");
    partner(&srv, &t, "A", "Old name", Value::Null).await;
    srv.ok("POST", "/rd_order", &t, Some(json!({ "partner_id": 1, "qty": 3 }))).await;
    let read = async |path: &str| srv.ok("GET", path, &t, None).await[0].clone();

    assert_eq!(read("/rd_order").await["partner_name"], "Old name");
    assert_eq!(read("/rd_total").await["total"], 3);
    assert_eq!(read("/rd_partner").await["credit"], 97);

    // A joined table, the source of a report and the table a trigger writes to.
    srv.ok("PUT", "/rd_partner/1", &t, Some(json!({ "name": "New name" }))).await;
    assert_eq!(read("/rd_order").await["partner_name"], "New name");
    srv.ok("POST", "/rd_order", &t, Some(json!({ "partner_id": 1, "qty": 4 }))).await;
    assert_eq!(read("/rd_total").await["total"], 7);
    assert_eq!(read("/rd_partner").await["credit"], 93);
}

#[actix_web::test]
async fn files_are_complete_or_refused() {
    let srv = server().await;
    let t = token("1", "admin", "A");
    let (code, body) = srv.import_csv("rd_partner", &t, "code;name;colour\n01;A;red\n02;B;blue\n").await;
    assert_eq!((code, &body["data"]["ignored_columns"]), (200, &json!(["colour"])), "{body}");
    for (csv, reason) in [
        ("code,name\n03,C,x\n", "row 1 has 3 cells"),
        ("code,code\n03,C\n", "more than once"),
        ("kode,nama\n03,C\n", "No column of the file"),
    ] {
        let (code, body) = srv.import_csv("rd_partner", &t, csv).await;
        assert!(code == 400 && body["message"].as_str().unwrap().contains(reason), "{code} {body}");
    }
    // Every bad row is named, not only the first.
    let (code, body) = srv.import_csv("rd_partner", &t, "code,name\n03,C\n04,\n05,\n").await;
    assert_eq!(code, 400, "{body}");
    let message = body["message"].as_str().unwrap();
    assert!(message.starts_with("2 rows are refused. Row 2:") && message.contains("; Row 3:"), "{body}");

    let export = async |query: &str| {
        let res = reqwest::Client::new().get(srv.url(&format!("/export/rd_partner?{query}"))).bearer_auth(&t).send().await.unwrap();
        let cut = res.headers().get("x-export-truncated").map(|v| v.to_str().unwrap().to_string());
        (res.status().as_u16(), cut, res.text().await.unwrap())
    };
    let (code, cut, csv) = export("").await;
    assert_eq!((code, cut.as_deref(), csv.lines().count()), (200, Some("false"), 3), "{csv}");
    for i in 3..=10 {
        partner(&srv, &t, &format!("{i:02}"), "X", Value::Null).await;
    }
    let (code, _, message) = export("").await;
    assert!(code == 400 && message.contains("More than 5 rows"), "{code} {message}");
    let (code, cut, csv) = export("limit=100").await;
    assert_eq!((code, cut.as_deref(), csv.lines().count()), (200, Some("true"), 9));
}

/// MySQL marks most columns as binary, which must not hide what they hold.
#[actix_web::test]
async fn mysql_columns_of_every_type_are_read() {
    if common::db_type() != "mysql" {
        return;
    }
    let cases = [
        ("tinyint", "-5", json!(-5)),
        ("smallint", "300", json!(300)),
        ("smallint unsigned", "60000", json!(60000)),
        ("mediumint", "70000", json!(70000)),
        ("int unsigned", "4000000000", json!(4_000_000_000_u64)),
        ("bigint", "-9000000000", json!(-9_000_000_000_i64)),
        ("double", "1.5", json!(1.5)),
        ("decimal(12,2)", "1.50", json!(1.5)),
        ("date", "'2026-01-31'", json!("2026-01-31")),
        ("datetime", "'2026-01-31 08:00:00'", json!("2026-01-31 08:00:00")),
        ("time", "'08:30:00'", json!("08:30:00")),
        ("year", "2026", json!(2026)),
        ("char(3)", "'IDR'", json!("IDR")),
        ("char(3) character set utf8mb4 collate utf8mb4_bin", "'IDR'", json!("IDR")),
        ("binary(3)", "'IDR'", json!("SURS")),
        ("text", "'long'", json!("long")),
        ("json", "'{\"a\": 1}'", json!({ "a": 1 })),
    ];
    let names: Vec<String> = (0..cases.len()).map(|i| format!("c{i}")).collect();
    let columns: Vec<(&str, &str)> = names.iter().zip(&cases).map(|(n, c)| (n.as_str(), c.0)).collect();
    let srv = TestServer::start(Spec { entities: vec![("rd_types", entity("rd_types", &columns, json!({})))], ..Default::default() }).await;
    let values: Vec<&str> = cases.iter().map(|c| c.1).collect();
    // The first row is empty: the types come from the columns, not from the values.
    for values in [vec!["NULL"; cases.len()], values] {
        common::exec_sql(&srv.db, &format!("INSERT INTO rd_types ({}) VALUES ({})", names.join(","), values.join(","))).await;
    }
    let rows = srv.ok("GET", "/rd_types", &token("1", "admin", "A"), None).await;
    let wrong: Vec<String> = names
        .iter()
        .zip(&cases)
        .filter(|(n, c)| rows[1][n.as_str()] != c.2 || !rows[0][n.as_str()].is_null())
        .map(|(n, c)| format!("{}: {} and {}", c.0, rows[0][n.as_str()], rows[1][n.as_str()]))
        .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

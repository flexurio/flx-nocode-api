//! DECIMAL(10,2) must survive write -> read unchanged and never come back `null`.
//!
//! Needs a live database, so each test is skipped unless its URL is set:
//!   FLX_TEST_MYSQL_URL=mysql://user:pass@host:3306/db
//!   FLX_TEST_POSTGRES_URL=postgres://user:pass@host:5432/db
//! Values are bound as `DbParam::F64`, exactly like the no-code write path does
//! for `decimal(...)` columns.

use flx_nocode_api::database::state::{DbParam, DbRepository};
use serde_json::Value;

const CASES: &[(f64, &str)] = &[
    (0.01, "0.01"),
    (0.1, "0.1"),
    (0.3, "0.3"),
    (1.15, "1.15"),
    (4.35, "4.35"),
    (19.99, "19.99"),
    (98.79, "98.79"),
    (12.5, "12.5"),
    (100.0, "100"),
    (-0.07, "-0.07"),
    (99999999.99, "99999999.99"),
    (-99999999.99, "-99999999.99"),
];

async fn roundtrip(repo: &dyn DbRepository, table: &str, placeholder: &str) {
    let _ = repo.query(&format!("DROP TABLE IF EXISTS {table}")).await;
    repo.query(&format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY, amount DECIMAL(10,2) NULL, qty REAL NULL)"
    ))
    .await
    .expect("create table");

    for (i, (v, _)) in CASES.iter().enumerate() {
        repo.query_with_params(
            &format!("INSERT INTO {table} (id, amount, qty) VALUES ({i}, {placeholder}, 0.5)"),
            vec![DbParam::F64(*v)],
        )
        .await
        .expect("insert");
    }
    repo.query(&format!("INSERT INTO {table} (id, amount, qty) VALUES (999, NULL, NULL)"))
        .await
        .expect("insert null");

    let rows = repo
        .query(&format!("SELECT id, amount, qty FROM {table} ORDER BY id"))
        .await
        .expect("select");
    assert_eq!(rows.len(), CASES.len() + 1);
    for (row, (_, expected)) in rows.iter().zip(CASES) {
        let amount = &row["amount"];
        assert!(amount.is_number(), "amount must be a number, got {amount} (expected {expected})");
        assert_eq!(&serde_json::to_string(amount).unwrap(), expected);
        assert_eq!(serde_json::to_string(&row["qty"]).unwrap(), "0.5");
    }
    assert_eq!(rows.last().unwrap()["amount"], Value::Null);

    // Aggregates are DECIMAL too and used to come back null.
    let agg = repo
        .query(&format!("SELECT SUM(amount) AS total FROM {table} WHERE id IN (0, 1, 2)"))
        .await
        .expect("sum");
    assert_eq!(serde_json::to_string(&agg[0]["total"]).unwrap(), "0.41");

    // A decimal value must also be findable by equality.
    let hit = repo
        .query_with_params(
            &format!("SELECT id FROM {table} WHERE amount = {placeholder}"),
            vec![DbParam::F64(98.79)],
        )
        .await
        .expect("filter");
    assert_eq!(hit.len(), 1, "filter by decimal value");

    repo.query(&format!("DROP TABLE {table}")).await.expect("drop table");
}

#[cfg(feature = "mysql")]
#[tokio::test]
async fn mysql_decimal_roundtrip() {
    let Some(url) = std::env::var("FLX_TEST_MYSQL_URL").ok().filter(|v| !v.is_empty()) else {
        eprintln!("skipped: FLX_TEST_MYSQL_URL not set");
        return;
    };
    let pool = sqlx::MySqlPool::connect(&url).await.expect("connect mysql");
    let repo = flx_nocode_api::database::mysql::MySqlRepo { pool };
    roundtrip(&repo, "flx_decimal_roundtrip_test", "?").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_decimal_roundtrip() {
    let Some(url) = std::env::var("FLX_TEST_POSTGRES_URL").ok().filter(|v| !v.is_empty()) else {
        eprintln!("skipped: FLX_TEST_POSTGRES_URL not set");
        return;
    };
    let pool = sqlx::PgPool::connect(&url).await.expect("connect postgres");
    let repo = flx_nocode_api::database::postgres::PostgresRepo::new(pool);
    roundtrip(&repo, "flx_decimal_roundtrip_test", "$1").await;
}

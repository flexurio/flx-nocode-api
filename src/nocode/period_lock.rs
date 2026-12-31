//! `period_lock`: records dated in a closed period can neither be made, changed nor deleted.
//!
//! ```json
//! "period_lock": {
//!   "date": "posting_date",
//!   "table": "fiscal_periods", "from": "start_date", "to": "end_date",
//!   "closed_when": { "status": "CLOSED" },
//!   "match": { "company_id": "company_id" },
//!   "except_columns": ["paid_amount"]
//! }
//! ```
//!
//! The period row is share-locked until the write commits, so a period is closed either before a
//! posting, which is then refused, or after it.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::model::{TableSchema, condition_matches};
use crate::nocode::pk_utils::dbparam_from_value_and_type;
use crate::nocode::repositories::data_update_repo::BAD_REQUEST_PREFIX;
use crate::storage::traits::TxStore;

type Record = Map<String, Value>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PeriodLock {
    /// Column of this entity that decides the period.
    pub date: String,
    /// Table of the periods, with their first and last day.
    pub table: String,
    pub from: String,
    pub to: String,
    /// Column values of a closed period.
    pub closed_when: Map<String, Value>,
    /// Column of the period table -> column of this entity, for periods per company.
    #[serde(default, rename = "match")]
    pub matching: std::collections::BTreeMap<String, String>,
    /// Columns and `details[]` fields that may still change in a closed period.
    #[serde(default)]
    pub except_columns: Vec<String>,
    /// Accept a date for which there is no period.
    #[serde(default)]
    pub allow_missing: bool,
}

/// Columns the server maintains itself.
const BOOKKEEPING: [&str; 3] = ["updated_at", "updated_by_id", "version"];

/// The day that decides the period of `record`. A column left to its database default is today.
fn day(schema: &TableSchema, lock: &PeriodLock, record: &Record) -> Result<Option<String>, String> {
    let text = match record.get(&lock.date) {
        None if schema.columns.iter().any(|c| c.name == lock.date && c.default.as_ref().is_some_and(|d| !d.trim().is_empty())) => {
            return Ok(Some(crate::clock::business_now().format("%Y-%m-%d").to_string()));
        }
        None | Some(Value::Null) => return Ok(None),
        Some(Value::String(s)) if s.trim().is_empty() => return Ok(None),
        Some(Value::String(s)) => s.trim().to_string(),
        Some(other) => other.to_string(),
    };
    text.get(..10)
        .and_then(|d| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok())
        .map(|d| Some(d.format("%Y-%m-%d").to_string()))
        .ok_or_else(|| format!("{}'{}' is not a date: '{}'", BAD_REQUEST_PREFIX, lock.date, text))
}

fn share_lock_sql(table: &str, where_sql: &str, dialect: &str) -> String {
    let sql = match dialect {
        "postgres" => format!("SELECT * FROM {} WHERE {} FOR SHARE", table, where_sql),
        "mysql" => format!("SELECT * FROM {} WHERE {} LOCK IN SHARE MODE", table, where_sql),
        "mssql" => format!("SELECT * FROM {} WITH (HOLDLOCK, ROWLOCK) WHERE {}", table, where_sql),
        _ => format!("SELECT * FROM {} WHERE {}", table, where_sql),
    };
    crate::database::state::rehydrate_placeholders(&sql, dialect)
}

/// `Err` when the period of one of `records`, states of one record, is closed.
pub async fn check(tx: &mut (dyn TxStore + '_), dialect: &str, schema: &TableSchema, records: &[&Record]) -> Result<(), String> {
    let Some(lock) = &schema.period_lock else { return Ok(()) };
    let periods = crate::registry::schema_of_table(&lock.table);
    let type_of = |column: &str| {
        periods.as_ref().and_then(|p| p.columns.iter().find(|c| c.name == column)).map_or("date", |c| c.type_data.as_str()).to_string()
    };
    let mut done: Vec<(String, Vec<Value>)> = Vec::new();
    for record in records {
        let Some(day) = day(schema, lock, record)? else { continue };
        let owner: Vec<Value> = lock.matching.values().map(|c| record.get(c).cloned().unwrap_or(Value::Null)).collect();
        if done.iter().any(|(d, o)| *d == day && *o == owner) {
            continue;
        }
        let mut clauses = vec![format!("{} <= ?", lock.from), format!("{} >= ?", lock.to)];
        let date = Value::String(day.clone());
        let mut params = vec![dbparam_from_value_and_type(&date, &type_of(&lock.from)), dbparam_from_value_and_type(&date, &type_of(&lock.to))];
        for (column, value) in lock.matching.keys().zip(&owner) {
            clauses.push(format!("{} = ?", column));
            params.push(dbparam_from_value_and_type(value, &type_of(column)));
        }
        if periods.as_ref().is_some_and(|p| p.columns.iter().any(|c| c.name == "deleted_at")) {
            clauses.push("deleted_at IS NULL".into());
        }
        let rows = tx
            .raw_sql(&share_lock_sql(&lock.table, &clauses.join(" AND "), dialect), params)
            .await
            .map_err(|e| format!("Error executing database query: {}", e))?;
        if rows.is_empty() && !lock.allow_missing {
            return Err(format!("{}There is no period for {} {}", BAD_REQUEST_PREFIX, lock.date, day));
        }
        let closed = |row: &Value| lock.closed_when.iter().any(|(c, wanted)| condition_matches(wanted, row.get(c)));
        if rows.iter().any(closed) {
            return Err(format!("{}The period of {} {} is closed", BAD_REQUEST_PREFIX, lock.date, day));
        }
        done.push((day, owner));
    }
    Ok(())
}

/// [`check`] for a change: only columns and `lines` (names of `details[]`) outside
/// `except_columns` count.
pub async fn check_change(
    tx: &mut (dyn TxStore + '_),
    dialect: &str,
    schema: &TableSchema,
    old: &Record,
    new: &Record,
    lines: &[&str],
) -> Result<(), String> {
    let Some(lock) = &schema.period_lock else { return Ok(()) };
    let free = |name: &str| lock.except_columns.iter().any(|c| c == name);
    let changed = schema.columns.iter().map(|c| c.name.as_str()).any(|c| {
        !free(c) && !BOOKKEEPING.contains(&c) && !crate::nocode::audit_trail::values_equal(old.get(c), new.get(c))
    });
    if !changed && lines.iter().all(|l| free(l)) {
        return Ok(());
    }
    check(tx, dialect, schema, &[old, new]).await
}

pub fn lint(schema: &TableSchema, periods: Option<&TableSchema>) -> Vec<String> {
    let Some(lock) = &schema.period_lock else { return Vec::new() };
    let mut out = Vec::new();
    let mut own = |what: &str, name: &str, lines: bool| {
        if !schema.columns.iter().any(|c| c.name == *name) && !(lines && schema.details.iter().any(|d| d.field == *name)) {
            out.push(format!("period_lock.{} '{}' is not a column of this entity", what, name));
        }
    };
    own("date", &lock.date, false);
    lock.matching.values().for_each(|c| own("match", c, false));
    lock.except_columns.iter().for_each(|c| own("except_columns", c, true));
    if lock.closed_when.is_empty() {
        out.push("period_lock.closed_when is empty: no period would ever be closed".into());
    }
    match periods {
        None => out.push(format!("period_lock.table '{}' is not the table of a loaded entity", lock.table)),
        Some(p) => {
            for c in [&lock.from, &lock.to].into_iter().chain(lock.closed_when.keys()).chain(lock.matching.keys()) {
                if !p.columns.iter().any(|col| col.name == *c) {
                    out.push(format!("period_lock: '{}' is not a column of '{}'", c, lock.table));
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn finds_the_day_of_a_record() {
        let mut s: TableSchema = serde_json::from_value(json!({
            "table": "j", "columns": [{ "name": "d", "type_data": "date" }],
            "period_lock": { "date": "d", "table": "p", "from": "a", "to": "b", "closed_when": { "status": "CLOSED" } }
        }))
        .unwrap();
        let lock = s.period_lock.clone().unwrap();
        let of = |s: &TableSchema, v: Value| day(s, &lock, v.as_object().unwrap());
        assert_eq!(of(&s, json!({ "d": "2026-01-31T08:00:00Z" })), Ok(Some("2026-01-31".into())));
        assert_eq!(of(&s, json!({ "d": null })), Ok(None));
        assert_eq!(of(&s, json!({})), Ok(None));
        assert!(of(&s, json!({ "d": "31/01/2026" })).is_err());
        s.columns[0].default = Some("CURRENT_DATE".into());
        assert!(of(&s, json!({})).unwrap().is_some());
        assert_eq!(lint(&s, None).len(), 1);
    }
}

//! `details[].lock_with_parent`: the lines of a document locked by `locked_when`, or by its
//! `period_lock`, are locked too,
//! whether they are written through the document or through their own route.

use serde_json::{Map, Value};

use crate::model::{DetailSchema, TableSchema};
use crate::nocode::pk_utils::{dbparam_from_value_and_type, select_for_update_sql};
use crate::nocode::repositories::data_update_repo::BAD_REQUEST_PREFIX;
use crate::storage::traits::TxStore;

fn applies(parent: &TableSchema, detail: &DetailSchema) -> bool {
    detail.lock_with_parent != Some(false) && !parent.locked_when.is_empty() && !detail.foreign_key_column.is_empty()
}

/// Does the period of the document decide about its lines?
fn dated(parent: &TableSchema, detail: &DetailSchema) -> bool {
    !detail.foreign_key_column.is_empty() && parent.period_lock.as_ref().is_some_and(|l| !l.except_columns.contains(&detail.field))
}

/// `Err` when `record` is locked and the deciding rule does not list the detail field in
/// `except_columns`. As for the record itself, the first matching rule decides.
pub fn check(parent: &TableSchema, detail: &DetailSchema, record: &Map<String, Value>) -> Result<(), String> {
    if !applies(parent, detail) {
        return Ok(());
    }
    let Some((rule, (field, actual))) =
        parent.locked_when.iter().find_map(|r| r.matched_condition(record).map(|m| (r, m)))
    else {
        return Ok(());
    };
    if rule.get_except_columns().contains(&detail.field) {
        return Ok(());
    }
    Err(format!(
        "Cannot modify '{}' of a locked record: field '{}' is currently '{}'",
        detail.field,
        field,
        actual.as_str().unwrap_or("locked")
    ))
}

/// Check every document that owns one of `records`, rows of `child` before and after a change.
/// Locks the documents, so none can be closed while its lines are being changed.
pub async fn check_owners(
    tx: &mut (dyn TxStore + '_),
    dialect: &str,
    child: &TableSchema,
    records: &[&Map<String, Value>],
) -> Result<(), String> {
    let registry = crate::registry::snapshot();
    let mut owners: Vec<(&TableSchema, &DetailSchema)> = registry
        .schemas
        .values()
        .flat_map(|p| p.details.iter().map(move |d| (p.as_ref(), d)))
        .filter(|(p, d)| (applies(p, d) || dated(p, d)) && d.target_table.eq_ignore_ascii_case(&child.table))
        .collect();
    // Same lock order in every transaction.
    owners.sort_by(|a, b| (&a.0.table, &a.1.field).cmp(&(&b.0.table, &b.1.field)));
    for (parent, detail) in owners {
        let key = detail.parent_key_column.as_deref().filter(|s| !s.is_empty()).unwrap_or("id");
        let type_data = parent.columns.iter().find(|c| c.name == key).map_or("", |c| c.type_data.as_str());
        let mut seen: Vec<&Value> = Vec::new();
        for value in records.iter().filter_map(|r| r.get(&detail.foreign_key_column)) {
            if value.is_null() || seen.contains(&value) {
                continue;
            }
            seen.push(value);
            let sql = select_for_update_sql(&parent.table, &format!("{} = ?", key), dialect);
            let rows = tx
                .raw_sql(&sql, vec![dbparam_from_value_and_type(value, type_data)])
                .await
                .map_err(|e| format!("Error executing database query: {}", e))?;
            for row in rows.iter().filter_map(Value::as_object) {
                check(parent, detail, row).map_err(|e| format!("{}{}", BAD_REQUEST_PREFIX, e))?;
                if dated(parent, detail) {
                    crate::nocode::period_lock::check(&mut *tx, dialect, parent, &[row]).await?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn first_matching_rule_decides() {
        let parent: TableSchema = serde_json::from_value(json!({
            "table": "po",
            "locked_when": [
                { "status": "SHIPPED", "except_columns": ["notes"] },
                { "status": ["SHIPPED", "PAID"], "except_columns": ["items"] }
            ]
        }))
        .unwrap();
        let detail = |lock: Option<bool>| DetailSchema {
            field: "items".into(),
            target_table: "po_item".into(),
            foreign_key_column: "po_id".into(),
            lock_with_parent: lock,
            ..Default::default()
        };
        let rec = |s: &str| json!({ "status": s }).as_object().cloned().unwrap();
        assert!(check(&parent, &detail(None), &rec("DRAFT")).is_ok());
        assert!(check(&parent, &detail(None), &rec("PAID")).is_ok());
        assert!(check(&parent, &detail(None), &rec("SHIPPED")).unwrap_err().contains("locked"));
        assert!(check(&parent, &detail(Some(false)), &rec("SHIPPED")).is_ok());
    }
}

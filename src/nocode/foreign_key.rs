use crate::{
    database::state::{AppState, DbParam},
    model::ReferenceForeignKey,
    storage::sql_store::SqlStore, // Restore SqlStore import
};
use crate::storage::sql_store::InsertValue as IV;
use crate::storage::ast::{Query as Q, Filter as F, Val as V};


/// `*_by_id` value of the acting user; NULL without authentication.
fn actor_param(id_user: &str) -> DbParam {
    match id_user.parse::<i64>() {
        Ok(n) => DbParam::I64(n),
        Err(_) if id_user.is_empty() => DbParam::Null,
        Err(_) => DbParam::Str(id_user.to_string()),
    }
}

/// `id` as the type of the column that refers to it. By its look `0012` would be the number 12, and
/// MySQL then finds the rows of `12`, `012` and `12abc` as well.
fn key_param(table: &str, column: &str, id: &str) -> DbParam {
    let type_data = crate::registry::schema_of_table(table)
        .and_then(|s| s.columns.iter().find(|c| c.name.eq_ignore_ascii_case(column)).map(|c| c.type_data.clone()));
    match type_data {
        Some(t) => crate::nocode::pk_utils::dbparam_from_str_and_type(id, &t),
        None => id.parse().map_or_else(|_| DbParam::Str(id.to_string()), DbParam::I64),
    }
}

/// Active rows of `table` that reference the parent `id`.
fn child_filter(table: &str, column: &str, id: &str) -> F {
    let value = match key_param(table, column, id) {
        DbParam::I64(n) => V::I64(n),
        DbParam::F64(n) => V::F64(n),
        DbParam::Bool(b) => V::Bool(b),
        DbParam::Str(s) => V::Str(s),
        DbParam::Null => V::Null,
    };
    let by_key = F::Eq(column.to_string(), value);
    if crate::registry::is_soft_deletable(table) {
        return F::And(vec![by_key, F::IsNull("deleted_at".to_string())]);
    }
    by_key
}

// TxStore variant to support new generic transaction path
#[allow(clippy::too_many_arguments)]
pub async fn process_foreign_keys_delete_update_txstore(
    type_process: &str, // "DELETE" or "UPDATE"
    state: &AppState,
    route: String,
    tx: &mut (dyn crate::storage::traits::TxStore + '_),
    reference_foreign_keys: &[ReferenceForeignKey],
    id_user: String,
    id_data: String,
    id_new: String, // for UPDATE
) -> (bool, String) {
    let mut status_executed = true;
    let mut error_message = String::new();
    let ds = SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());

    for fk in reference_foreign_keys.iter() {
        if route == fk.table {
            if type_process == "DELETE" {
                let data_table = fk.on_delete_action.clone();
                if data_table.action == "cascade" {
                    if data_table.type_delete == "soft" {
                        let now_fn = state.query_converter.datetime_now.clone();
                        let mut fields: Vec<(String, IV)> = vec![("deleted_at".into(), IV::Raw(now_fn))];
                        fields.push(("deleted_by_id".into(), IV::Param(actor_param(&id_user))));
                        let filter = child_filter(&data_table.table, &data_table.column, &id_data);
                        match ds.preview_update_with(&data_table.table, Some(&filter), &fields) {
                            Ok((sql_u, params_u)) => {
                                let built = crate::database::state::rehydrate_placeholders(&sql_u, state.db_type.as_str());
                                if let Err(err) = tx.raw_sql(&built, params_u).await { status_executed = false; error_message = err.to_string(); break; }
                            }
                            Err(err) => { status_executed = false; error_message = err.to_string(); break; }
                        }
                    } else if data_table.type_delete == "hard" {
                        let filter = child_filter(&data_table.table, &data_table.column, &id_data);
                        match ds.preview_delete(&data_table.table, Some(&filter)) {
                            Ok((sql_d, params_d)) => {
                                let built = crate::database::state::rehydrate_placeholders(&sql_d, state.db_type.as_str());
                                if let Err(err) = tx.raw_sql(&built, params_d).await { status_executed = false; error_message = err.to_string(); break; }
                            }
                            Err(err) => { status_executed = false; error_message = err.to_string(); break; }
                        }
                    } else { continue; }
                } else if data_table.action == "set null" {
                    let now_fn = state.query_converter.datetime_now.clone();
                    let mut fields: Vec<(String, IV)> = vec![(data_table.column.clone(), IV::Raw("NULL".into())), ("updated_at".into(), IV::Raw(now_fn))];
                    fields.push(("updated_by_id".into(), IV::Param(actor_param(&id_user))));
                    let filter = child_filter(&data_table.table, &data_table.column, &id_data);
                    match ds.preview_update_with(&data_table.table, Some(&filter), &fields) {
                        Ok((sql_u, params_u)) => {
                            let built = crate::database::state::rehydrate_placeholders(&sql_u, state.db_type.as_str());
                            if let Err(err) = tx.raw_sql(&built, params_u).await { status_executed = false; error_message = err.to_string(); break; }
                        }
                        Err(err) => { status_executed = false; error_message = err.to_string(); break; }
                    }
                } else if data_table.action == "restrict" {
                    let filter = child_filter(&data_table.table, &data_table.column, &id_data);
                    let q = Q::from(data_table.table.clone()).select(["1"]).r#where(filter).limit(1);
                    let (sql_q, params_q) = ds.preview_sql(&q);
                    let built = crate::database::state::rehydrate_placeholders(&sql_q, state.db_type.as_str());
                    match tx.raw_sql(&built, params_q).await {
                        Ok(rows) => {
                            if !rows.is_empty() { status_executed = false; error_message = format!("Cannot delete data because it is referenced in table {}", data_table.table); break; }
                        }
                        Err(err) => { status_executed = false; error_message = err.to_string(); break; }
                    }
                } else { continue; }
            } else if type_process == "UPDATE" {
                let data_table = fk.on_update_action.clone();
                if data_table.action == "cascade" {
                    let now_fn = state.query_converter.datetime_now.clone();
                    let fields: Vec<(String, IV)> = vec![
                        (data_table.column.clone(), IV::Param(key_param(&data_table.table, &data_table.column, &id_new))),
                        ("updated_at".into(), IV::Raw(now_fn)),
                        ("updated_by_id".into(), IV::Param(actor_param(&id_user))),
                    ];
                    let filter = child_filter(&data_table.table, &data_table.column, &id_data);
                    match ds.preview_update_with(&data_table.table, Some(&filter), &fields) {
                        Ok((sql_u, params_u)) => {
                            let built = crate::database::state::rehydrate_placeholders(&sql_u, state.db_type.as_str());
                            if let Err(err) = tx.raw_sql(&built, params_u).await { status_executed = false; error_message = err.to_string(); break; }
                        }
                        Err(err) => { status_executed = false; error_message = err.to_string(); break; }
                    }
                } else if data_table.action == "set null" {
                    let now_fn = state.query_converter.datetime_now.clone();
                    let mut fields: Vec<(String, IV)> = vec![(data_table.column.clone(), IV::Raw("NULL".into())), ("updated_at".into(), IV::Raw(now_fn))];
                    fields.push(("updated_by_id".into(), IV::Param(actor_param(&id_user))));
                    let filter = child_filter(&data_table.table, &data_table.column, &id_data);
                    match ds.preview_update_with(&data_table.table, Some(&filter), &fields) {
                        Ok((sql_u, params_u)) => {
                            let built = crate::database::state::rehydrate_placeholders(&sql_u, state.db_type.as_str());
                            if let Err(err) = tx.raw_sql(&built, params_u).await { status_executed = false; error_message = err.to_string(); break; }
                        }
                        Err(err) => { status_executed = false; error_message = err.to_string(); break; }
                    }
                } else if data_table.action == "restrict" {
                    let filter = child_filter(&data_table.table, &data_table.column, &id_data);
                    let q = Q::from(data_table.table.clone()).select(["1"]).r#where(filter).limit(1);
                    let (sql_q, params_q) = ds.preview_sql(&q);
                    let built = crate::database::state::rehydrate_placeholders(&sql_q, state.db_type.as_str());
                    match tx.raw_sql(&built, params_q).await {
                        Ok(rows) => {
                            if !rows.is_empty() { status_executed = false; error_message = format!("Cannot delete data because it is referenced in table {}", data_table.table); break; }
                        }
                        Err(err) => { status_executed = false; error_message = err.to_string(); break; }
                    }
                } else { continue; }
            } else { continue; }
        }
    }

    (status_executed, error_message)
}

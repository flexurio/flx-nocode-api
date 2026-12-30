//! `state_machine.transitions[].guard`: business rules that depend on other rows
//! or on record values, checked for one specific transition.
//!
//! Shared by `PUT`/`PATCH` (`data_update_repo::perform_update`) and the cron
//! scheduler. Guards run inside the write transaction, after the record and its
//! `details[]` are written and before `action_triggers`.

use anyhow::anyhow;
use serde_json::{Map, Value};

use crate::auth::Claims;
use crate::database::state::{DbParam, RecordToken, build_sql_and_params_from_record_formula};
use crate::model::{TableSchema, TransitionGuard};
use crate::nocode::pk_utils::{bool_kind, dbparam_from_value_and_type, mysql_temporal_text, BoolKind};
use crate::nocode::scheduler::{extract_read_only_sql, strip_sql_string_literals};
use crate::storage::traits::TxStore;

/// Joins the messages of several failing guards into one response message.
pub const MESSAGE_SEPARATOR: &str = "; ";

fn is_temporal(type_lower: &str) -> bool {
    type_lower.starts_with("date") || type_lower.starts_with("time")
}

/// PostgreSQL type of a value read from a column declared as `type_data`.
fn pg_type(type_data: &str) -> &'static str {
    let td = type_data.trim().to_ascii_lowercase();
    match bool_kind(&td) {
        Some(BoolKind::Native) => return "BOOLEAN",
        Some(BoolKind::Int01) => return "BIGINT",
        None => {}
    }
    if td.starts_with("timestamptz") || td.contains("with time zone") {
        "TIMESTAMPTZ"
    } else if td.starts_with("datetime") || td.starts_with("timestamp") {
        "TIMESTAMP"
    } else if td.starts_with("date") {
        "DATE"
    } else if td.starts_with("time") {
        "TIME"
    } else if td.contains("int") {
        "BIGINT"
    } else if ["float", "double", "decimal", "numeric", "money", "real"].iter().any(|t| td.contains(t)) {
        "NUMERIC"
    } else {
        "TEXT"
    }
}

/// SQL text + bound value for `{record.<col>}`, typed from the column definition.
///
/// NULL is written as a literal, because the drivers bind NULL as an integer and
/// `{record.is_effective} = 'Tidak'` would then be a type error on PostgreSQL.
pub(crate) fn record_token(dialect: &str, schema: &TableSchema, record: &Map<String, Value>, col: &str) -> anyhow::Result<RecordToken> {
    let type_data = match schema.columns.iter().find(|c| c.name == col) {
        Some(c) => c.type_data.as_str(),
        None if record.contains_key(col) => "",
        None => return Err(anyhow!("{{record.{}}} is not a column of '{}'", col, schema.table)),
    };
    let temporal = is_temporal(&type_data.trim().to_ascii_lowercase());
    let postgres = dialect == "postgres";
    let param = match record.get(col) {
        None | Some(Value::Null) => DbParam::Null,
        Some(Value::String(s)) if temporal && s.trim().is_empty() => DbParam::Null,
        Some(Value::String(s)) if temporal => DbParam::Str(mysql_temporal_text(s.trim(), type_data, !postgres)),
        Some(v) => dbparam_from_value_and_type(v, type_data),
    };
    Ok(match param {
        DbParam::Null if postgres => (format!("CAST(NULL AS {})", pg_type(type_data)), None),
        DbParam::Null => ("NULL".to_string(), None),
        p if postgres && temporal => (format!("CAST(? AS {})", pg_type(type_data)), Some(p)),
        p => ("?".to_string(), Some(p)),
    })
}

fn build_sql(
    dialect: &str,
    schema: &TableSchema,
    guard: &TransitionGuard,
    record: &Map<String, Value>,
    body: &Value,
    claims: Option<&Claims>,
) -> Result<(String, Vec<DbParam>), String> {
    let sql = extract_read_only_sql(&guard.sql, "guard")?.ok_or("guard SQL is empty")?;
    build_sql_and_params_from_record_formula(&sql, body, claims, &|col| record_token(dialect, schema, record, col))
        .map_err(|e| e.to_string())
}

/// Evaluate every guard and return the messages of those that are not met
/// (empty = transition allowed).
///
/// * `record`: the row as it is after the patch.
/// * `body` / `claims`: source of `{request.*}` / `{user.*}`.
///
/// A guard passes only when the first column of its first row is truthy: no row,
/// `NULL` and unreadable values all fail. `Err` is a configuration or database
/// error, never a rule violation; the caller must roll back in both cases.
pub async fn failed_messages(
    tx: &mut (dyn TxStore + '_),
    dialect: &str,
    schema: &TableSchema,
    guards: &[TransitionGuard],
    record: &Map<String, Value>,
    body: &Value,
    claims: Option<&Claims>,
) -> Result<Vec<String>, String> {
    let mut failed = Vec::new();
    for (i, guard) in guards.iter().enumerate() {
        let wrap = |e: String| format!("Error evaluating state_machine guard[{}] of '{}': {}", i, schema.table, e);
        let (sql, params) = build_sql(dialect, schema, guard, record, body, claims).map_err(wrap)?;
        let rows = tx.raw_sql(&sql, params).await.map_err(|e| wrap(e.to_string()))?;
        let met = rows
            .first()
            .and_then(crate::helpers::validation_row_is_truthy)
            .unwrap_or(false);
        if !met {
            let msg = guard.message.trim();
            failed.push(if msg.is_empty() {
                format!("Guard {} of this status change is not met", i + 1)
            } else {
                msg.to_string()
            });
        }
    }
    Ok(failed)
}

fn lint_guard(schema: &TableSchema, guard: &TransitionGuard) -> Vec<String> {
    let mut errors = Vec::new();
    if guard.message.trim().is_empty() {
        errors.push("message is empty".to_string());
    }
    // An empty record is enough here: unknown columns and placeholders are errors
    // whatever the values are.
    if let Err(e) = build_sql("", schema, guard, &Map::new(), &Value::Null, None) {
        errors.push(format!("sql: {}", e));
        return errors;
    }
    let bare = strip_sql_string_literals(&guard.sql);
    if bare.matches('{').count() != guard.sql.matches('{').count() {
        errors.push("sql: placeholders must not be inside quotes (they are bound as parameters)".to_string());
    }
    if bare.contains('?') {
        errors.push("sql: '?' is reserved for bound parameters".to_string());
    }
    errors
}

/// Every guard of `schema` with its config path, e.g. `transitions[0].guard[1]`.
fn guards_with_path(schema: &TableSchema) -> impl Iterator<Item = (String, &TransitionGuard)> {
    schema.state_machine.iter().flat_map(|sm| {
        sm.transitions.iter().enumerate().flat_map(|(t, tr)| {
            tr.guard
                .iter()
                .enumerate()
                .map(move |(g, guard)| (format!("state_machine.transitions[{}].guard[{}]", t, g), guard))
        })
    })
}

/// Static checks (no database): startup lint and `/validate`.
pub fn lint(schema: &TableSchema) -> Vec<String> {
    guards_with_path(schema)
        .flat_map(|(path, guard)| lint_guard(schema, guard).into_iter().map(move |e| format!("{}.{}", path, e)))
        .collect()
}

/// Let the database compile each guard without running it, so syntax errors and
/// missing tables or columns are reported. Used by `GET /validate/<route>`.
pub async fn check_against_database(
    db: &dyn crate::database::state::DbRepository,
    dialect: &str,
    schema: &TableSchema,
) -> Vec<String> {
    let mut errors = Vec::new();
    for (path, guard) in guards_with_path(schema) {
        // Already reported by `lint`.
        if !lint_guard(schema, guard).is_empty() {
            continue;
        }
        let Ok((sql, params)) = build_sql(dialect, schema, guard, &Map::new(), &Value::Null, None) else {
            continue;
        };
        let (probe, params) = match dialect {
            "mssql" => (
                "EXEC sp_describe_first_result_set @tsql = ?".to_string(),
                vec![DbParam::Str(mssql_inline_params(&sql, &params))],
            ),
            _ => (format!("EXPLAIN {}", sql), params),
        };
        if let Err(e) = db.query_with_params(&probe, params).await {
            errors.push(format!("{}.sql: {}", path, e));
        }
    }
    errors
}

/// `sp_describe_first_result_set` takes the statement as text. With an empty record
/// the only bound values left are caller-independent constants (`{user.roles}`,
/// `{user.has_role:x}`, `{table[1].col}`), so they are written as literals.
fn mssql_inline_params(sql: &str, params: &[DbParam]) -> String {
    let mut values = params.iter();
    let mut in_quote = false;
    let mut out = String::with_capacity(sql.len());
    for c in sql.chars() {
        if c == '\'' {
            in_quote = !in_quote;
        }
        if c != '?' || in_quote {
            out.push(c);
            continue;
        }
        match values.next() {
            Some(DbParam::I64(n)) => out.push_str(&n.to_string()),
            Some(DbParam::F64(n)) => out.push_str(&n.to_string()),
            Some(DbParam::Bool(b)) => out.push(if *b { '1' } else { '0' }),
            Some(DbParam::Str(s)) => out.push_str(&format!("'{}'", s.replace('\'', "''"))),
            Some(DbParam::Null) | None => out.push_str("NULL"),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema(guard: Value) -> TableSchema {
        serde_json::from_value(json!({
            "table": "plant_capas",
            "columns": [
                {"name": "id", "type_data": "int"},
                {"name": "code", "type_data": "varchar(40)"},
                {"name": "status", "type_data": "varchar(40)"},
                {"name": "is_effective", "type_data": "varchar(10)"},
                {"name": "due", "type_data": "date"},
                {"name": "extension_no", "type_data": "int"}
            ],
            "state_machine": {"field": "status", "transitions": [{"from": "A", "to": "B", "guard": guard}]}
        }))
        .unwrap()
    }

    fn build(dialect: &str, sql: &str, record: Value, body: Value) -> (String, String) {
        let g = TransitionGuard { sql: sql.into(), message: "m".into() };
        let (sql, params) =
            build_sql(dialect, &schema(json!([])), &g, record.as_object().unwrap(), &body, None).unwrap();
        (sql, format!("{:?}", params))
    }

    #[test]
    fn record_values_are_bound_with_the_column_type() {
        // "0123" in a varchar stays text; "3" sent for an int column becomes a number.
        let (sql, params) = build(
            "postgres",
            "SELECT {record.code} = 'x' AND {record.extension_no} < 3 AND {request.n} = 1",
            json!({"code": "0123", "extension_no": "2"}),
            json!({"n": 1}),
        );
        assert_eq!(sql, "SELECT ? = 'x' AND ? < 3 AND ? = 1");
        assert_eq!(params, r#"[Str("0123"), I64(2), I64(1)]"#);
    }

    #[test]
    fn nulls_are_literals_and_postgres_dates_are_cast() {
        let q = "SELECT {record.is_effective} = 'Tidak' AND {record.due} > CURRENT_DATE AND {request.x} IS NULL";
        let (sql, params) = build("postgres", q, json!({"due": "2026-12-30"}), json!({}));
        assert_eq!(sql, "SELECT CAST(NULL AS TEXT) = 'Tidak' AND CAST(? AS DATE) > CURRENT_DATE AND NULL IS NULL");
        assert_eq!(params, r#"[Str("2026-12-30")]"#);
        let (sql, _) = build("mysql", q, json!({"due": null}), json!({}));
        assert_eq!(sql, "SELECT NULL = 'Tidak' AND NULL > CURRENT_DATE AND NULL IS NULL");
    }

    #[test]
    fn nested_lookup_accepts_record_columns() {
        let (sql, params) = build("sqlite", "SELECT {plant_capas[{record.id}].status} = 'X'", json!({"id": 7}), json!({}));
        assert_eq!(sql, "SELECT (SELECT status FROM plant_capas WHERE id = ?) = 'X'");
        assert_eq!(params, "[I64(7)]");
    }

    #[test]
    fn lint_reports_bad_guards_and_accepts_valid_ones() {
        let ok = schema(json!([{
            "sql": "SELECT COUNT(*) > 0 FROM plant_capa_actions WHERE capa_id = {record.id} AND status <> 'REPLACED' AND deleted_at IS NULL AND {user.has_role:qa} = 1",
            "message": "Minimal satu Tindakan Perbaikan wajib diisi"
        }]));
        assert_eq!(lint(&ok), Vec::<String>::new());

        for (guard, expected) in [
            (json!({"sql": "SELECT 1"}), "guard[0].message is empty"),
            (json!({"message": "m"}), "guard SQL is empty"),
            (json!({"sql": "SELECT {record.nope}", "message": "m"}), "{record.nope} is not a column"),
            (json!({"sql": "SELECT {parent.id}", "message": "m"}), "Unresolved placeholder"),
            (json!({"sql": "SELECT {user.e-mail}", "message": "m"}), "Unknown user placeholder"),
            (json!({"sql": "SELECT '{record.code}' = 'x'", "message": "m"}), "inside quotes"),
            (json!({"sql": "SELECT id = ? FROM t", "message": "m"}), "'?' is reserved"),
            (json!({"sql": "DELETE FROM t", "message": "m"}), "read-only SELECT"),
            (json!({"sql": "SELECT 1; DROP TABLE t", "message": "m"}), "must not contain ';'"),
        ] {
            let errors = lint(&schema(json!([guard])));
            assert!(errors.iter().any(|e| e.contains(expected)), "expected '{}' in {:?}", expected, errors);
        }
    }

    #[test]
    fn mssql_probe_inlines_constants_outside_quotes() {
        assert_eq!(
            mssql_inline_params("SELECT '?' , ?, ?", &[DbParam::I64(1), DbParam::Str("a'b".into())]),
            "SELECT '?' , 1, 'a''b'"
        );
    }
}

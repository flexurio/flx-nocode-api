//! Reading totals: `?group_by=&agg=` on any route (`get.aggregate`), and routes that are a query
//! instead of a table (`report`).

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::auth::Claims;
use crate::database::state::build_sql_and_params_from_record_formula;
use crate::model::{Column, TableSchema};
use crate::nocode::expr::{RecordScope, eval_value};
use crate::nocode::repositories::data_read_repo::is_reserved;
use crate::nocode::scheduler::extract_read_only_sql;
use crate::nocode::transition_guard::record_token;
use crate::nocode::validate::is_valid_identifier;
use crate::storage::ast::{Query, With};

// ── Reports ───────────────────────────────────────────────────────────────────

/// `report` of an entity file: its rows come from `sql`. `columns` describes the result.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ReportDef {
    /// One `SELECT` with `{param.<name>}` and `{user.<claim>}`, bound as parameters.
    pub sql: String,
    #[serde(default)]
    pub parameters: Vec<ReportParam>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ReportParam {
    pub name: String,
    #[serde(rename = "type", default = "text_type")]
    pub type_data: String,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub default: Value,
    /// Expression for a default that depends on the day or the caller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_expr: Option<String>,
}

fn text_type() -> String {
    "varchar".into()
}

/// Name under which the pipeline of `GET` reads the query.
const PREFIX: &str = "rpt_";

/// Complete a freshly loaded report schema so that the read pipeline can serve it.
pub fn prepare(route: &str, schema: &mut TableSchema) {
    if schema.report.is_none() {
        return;
    }
    let safe: String = route.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    schema.table = format!("{}{}", PREFIX, safe);
    schema.auto_generate = false;
    schema.get.enable_method = true;
    if schema.get.columns.is_empty() {
        schema.get.columns = schema.columns.iter().map(|c| c.name.clone()).collect();
    }
}

fn typed(param: &ReportParam, raw: &Value) -> Result<Value, String> {
    let text = match raw {
        Value::Null => return Ok(Value::Null),
        Value::String(s) if s.trim().is_empty() => return Ok(Value::Null),
        Value::String(s) => s.trim().to_string(),
        other => other.to_string(),
    };
    let ty = param.type_data.trim().to_ascii_lowercase();
    let wrong = || format!("Parameter '{}' must be of type {}, got '{}'", param.name, param.type_data, text);
    if crate::nocode::pk_utils::is_bool_type(&ty) {
        return match text.to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(true.into()),
            "false" | "0" | "no" => Ok(false.into()),
            _ => Err(wrong()),
        };
    }
    if ty.contains("int") {
        return text.parse::<i64>().map(Value::from).map_err(|_| wrong());
    }
    if ["decimal", "numeric", "float", "double", "real"].iter().any(|t| ty.starts_with(t)) {
        text.parse::<Decimal>().map_err(|_| wrong())?;
    } else if ty.starts_with("date") || ty.starts_with("timestamp") {
        let day = text.get(..10).unwrap_or("");
        let full = |t: &str| {
            chrono::DateTime::parse_from_rfc3339(t).is_ok()
                || ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M"]
                    .iter()
                    .any(|f| chrono::NaiveDateTime::parse_from_str(t, f).is_ok())
        };
        if chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").is_err() || (text.len() > 10 && !full(&text)) {
            return Err(wrong());
        }
    }
    Ok(text.into())
}

/// Values of the declared parameters. A key that is neither a parameter nor known to `GET` is an
/// error: a misspelt parameter would otherwise return the wrong figures.
fn values(schema: &TableSchema, def: &ReportDef, params: &Map<String, Value>, claims: Option<&Claims>) -> Result<Map<String, Value>, String> {
    let declared = |k: &str| def.parameters.iter().any(|p| p.name == k);
    let filter = |k: &str| k.contains('.') || schema.get.parameters.iter().any(|p| p.trim_start_matches('*') == k);
    if let Some(key) = params.keys().find(|k| !declared(k) && !is_reserved(k) && !filter(k)) {
        return Err(format!("Unknown parameter '{}'", key));
    }
    let mut out = Map::new();
    for p in &def.parameters {
        let mut value = typed(p, params.get(&p.name).unwrap_or(&Value::Null))?;
        if value.is_null() {
            value = match &p.default_expr {
                Some(e) => typed(p, &eval_value(e, &RecordScope { record: &Map::new(), old: None, claims })?)?,
                None => typed(p, &p.default)?,
            };
        }
        if value.is_null() && p.required {
            return Err(format!("Required parameters missing: {}", p.name));
        }
        out.insert(p.name.clone(), value);
    }
    Ok(out)
}

fn bind(schema: &TableSchema, def: &ReportDef, values: &Map<String, Value>, claims: Option<&Claims>, dialect: &str) -> Result<With, String> {
    let sql = extract_read_only_sql(&def.sql, "report")?.ok_or("report.sql is empty")?;
    let types = TableSchema {
        table: schema.table.clone(),
        columns: def.parameters.iter().map(|p| Column { name: p.name.clone(), type_data: p.type_data.clone(), ..Default::default() }).collect(),
        ..Default::default()
    };
    let (sql, params) = build_sql_and_params_from_record_formula(&sql.replace("{param.", "{record."), &Value::Null, claims, &|name| {
        record_token(dialect, &types, values, name)
    })
    .map_err(|e| e.to_string().replace("{record.", "{param."))?;
    let sql = crate::database::state::rehydrate_placeholders(&sql, dialect);
    Ok(With { name: schema.table.clone(), sql, params })
}

/// The query behind a report route with the parameters of this request; `None` for a table.
pub fn source(schema: &TableSchema, params: &Map<String, Value>, claims: Option<&Claims>, dialect: &str) -> Result<Option<With>, String> {
    let Some(def) = &schema.report else { return Ok(None) };
    let rejected = |e: String| format!("{}{}", crate::nocode::repositories::data_update_repo::BAD_REQUEST_PREFIX, e);
    let values = values(schema, def, params, claims).map_err(rejected)?;
    bind(schema, def, &values, claims, dialect).map(Some)
}

/// Is `key` a parameter of this report?
pub fn is_parameter(schema: &TableSchema, key: &str) -> bool {
    schema.report.as_ref().is_some_and(|r| r.parameters.iter().any(|p| p.name == key))
}

/// Does the result depend on who asks (beyond `row_scope`)?
pub fn is_personal(schema: &TableSchema) -> bool {
    schema.report.as_ref().is_some_and(|r| {
        r.sql.contains("{user.") || r.parameters.iter().any(|p| p.default_expr.as_deref().is_some_and(|e| e.contains("user.") || e.contains("has_role")))
    })
}

/// Let the database compile the query and compare its columns. Used by `GET /validate/<route>`.
pub async fn check_against_database(db: &dyn crate::database::state::DbRepository, dialect: &str, schema: &TableSchema) -> Vec<String> {
    let Some(def) = &schema.report else { return Vec::new() };
    let empty = def.parameters.iter().map(|p| (p.name.clone(), Value::Null)).collect();
    let with = match bind(schema, def, &empty, None, dialect) {
        Ok(w) => w,
        Err(e) => return vec![format!("report.sql: {}", e)],
    };
    let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    let probe = format!("WITH {} AS ({}) SELECT {} FROM {} WHERE 1 = 0", with.name, with.sql, names.join(", "), with.name);
    match db.query_with_params(&probe, with.params).await {
        Ok(_) => Vec::new(),
        Err(e) => vec![format!("report.sql: {}", e)],
    }
}

// ── Aggregates ────────────────────────────────────────────────────────────────

/// `get.aggregate`: what `?group_by=` and `?agg=` may use.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AggregateDef {
    /// Columns, `table.column` of a join, or `year(c)`, `month(c)`, `day(c)`.
    #[serde(default)]
    pub group_by: Vec<String>,
    /// Columns that may be summed, averaged, ...
    #[serde(default)]
    pub measures: Vec<String>,
}

pub fn is_requested(params: &Map<String, Value>) -> bool {
    params.contains_key("agg") || params.contains_key("group_by")
}

/// `f(column)`, or `("", column)`.
fn call(term: &str) -> Option<(String, String)> {
    let term = term.trim();
    let (f, column) = match term.split_once('(') {
        Some((f, rest)) => (f.trim().to_ascii_lowercase(), rest.strip_suffix(')')?.trim()),
        None => (String::new(), term),
    };
    column.split('.').all(is_valid_identifier).then(|| (f, column.to_string()))
}

fn terms(params: &Map<String, Value>, key: &str) -> Vec<String> {
    let text = params.get(key).and_then(Value::as_str).unwrap_or("");
    text.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect()
}

fn period(dialect: &str, unit: &str, column: &str) -> Option<String> {
    let (pg, my, lite, ms) = match unit {
        "year" => ("YYYY", "%Y", "%Y", "yyyy"),
        "month" => ("YYYY-MM", "%Y-%m", "%Y-%m", "yyyy-MM"),
        "day" => ("YYYY-MM-DD", "%Y-%m-%d", "%Y-%m-%d", "yyyy-MM-dd"),
        _ => return None,
    };
    Some(match dialect {
        "postgres" => format!("TO_CHAR({}, '{}')", column, pg),
        "mysql" => format!("DATE_FORMAT({}, '{}')", column, my),
        "mssql" => format!("FORMAT({}, '{}')", column, ms),
        _ => format!("STRFTIME('{}', {})", lite, column),
    })
}

/// Turn the list query of `GET /<route>` into totals. Filters, joins, `where_clause` and row scope
/// stay, so the totals are those of the rows the caller would see.
pub fn aggregate(schema: &TableSchema, params: &Map<String, Value>, dialect: &str, q: &mut Query) -> Result<(), String> {
    let def = schema.get.aggregate.as_ref().ok_or("Aggregation is not enabled for this route (get.aggregate)")?;
    if !q.group_by.is_empty() {
        return Err("Aggregation is not available: get.column_groups already groups this route".into());
    }
    if params.contains_key("after") {
        return Err("'after' does not apply to totals; use page and limit".into());
    }
    let same = |a: &str, b: &str| call(a).is_some_and(|x| call(b) == Some(x));
    let full = |c: &str| if c.contains('.') { c.to_string() } else { format!("{}.{}", schema.table, c) };
    let (mut select, mut groups, mut names) = (Vec::new(), Vec::new(), Vec::new());
    for term in terms(params, "group_by") {
        let listed = def.group_by.iter().any(|g| same(g, &term));
        let (unit, column) = call(&term).filter(|_| listed).ok_or_else(|| format!("group_by '{}' is not allowed; choose from: {}", term, def.group_by.join(", ")))?;
        let mut name = column.replace('.', "_");
        let mut sql = full(&column);
        if !unit.is_empty() {
            sql = period(dialect, &unit, &sql).ok_or_else(|| format!("group_by '{}': unknown function", term))?;
            name = format!("{}_{}", name, unit);
        }
        if names.contains(&name) {
            continue;
        }
        select.push(format!("{} AS {}", sql, name));
        groups.push(sql);
        names.push(name);
    }
    let group_names = names.clone();
    let mut wanted = terms(params, "agg");
    if wanted.is_empty() {
        wanted.push("count".into());
    }
    for term in wanted {
        let (sql, name) = if matches!(term.to_ascii_lowercase().as_str(), "count" | "count(*)") {
            ("COUNT(*)".to_string(), "count".to_string())
        } else {
            let (f, column) = call(&term).ok_or_else(|| format!("agg '{}' is not valid", term))?;
            let listed = def.measures.iter().any(|m| m == &column) || (f == "count_distinct" && def.group_by.iter().any(|g| g == &column));
            if !listed {
                return Err(format!("agg '{}' is not allowed; columns: {}", term, def.measures.join(", ")));
            }
            let c = full(&column);
            let sql = match f.as_str() {
                "sum" => format!("SUM({})", c),
                // Some databases average integers as integers.
                "avg" => format!("AVG({} * 1.0)", c),
                "min" => format!("MIN({})", c),
                "max" => format!("MAX({})", c),
                "count" => format!("COUNT({})", c),
                "count_distinct" => format!("COUNT(DISTINCT {})", c),
                _ => return Err(format!("agg '{}': use count, count_distinct, sum, avg, min or max", term)),
            };
            (sql, format!("{}_{}", f, column.replace('.', "_")))
        };
        if !names.contains(&name) {
            select.push(format!("{} AS {}", sql, name));
            names.push(name);
        }
    }
    q.projection = select;
    q.group_by = groups;
    q.having_exprs.clear();
    q.sort.clear();
    for token in terms(params, "sort") {
        let (name, asc) = token.strip_prefix('-').map_or((token.as_str(), true), |n| (n, false));
        if !names.iter().any(|n| n == name) {
            return Err(format!("sort '{}' is not a column of the result: {}", name, names.join(", ")));
        }
        *q = std::mem::take(q).order_by(name, asc);
    }
    if q.sort.is_empty() {
        for name in group_names {
            *q = std::mem::take(q).order_by(name, true);
        }
    }
    Ok(())
}

/// `allowed_fields` of the caller: totals over a hidden column would reveal it.
pub fn check_fields(params: &Map<String, Value>, allowed: Option<&[String]>) -> Result<(), String> {
    let Some(allowed) = allowed else { return Ok(()) };
    let used = terms(params, "group_by").into_iter().chain(terms(params, "agg"));
    for (_, column) in used.filter(|t| !matches!(t.to_ascii_lowercase().as_str(), "count" | "count(*)")).filter_map(|t| call(&t)) {
        let bare = column.rsplit('.').next().unwrap_or(&column);
        if !allowed.iter().any(|a| a == bare || *a == column) {
            return Err(format!("Forbidden: field '{}' is not allowed for this role", column));
        }
    }
    Ok(())
}

// ── Lint ──────────────────────────────────────────────────────────────────────

pub fn lint(schema: &TableSchema) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(a) = &schema.get.aggregate {
        let mut check = |what: &str, term: &str, periods: bool| {
            let Some((f, column)) = call(term) else {
                return out.push(format!("get.aggregate.{} '{}' is not a column", what, term));
            };
            let known = f.is_empty() || (periods && period("", &f, "").is_some());
            if !known {
                out.push(format!("get.aggregate.{} '{}': only year(), month() and day() of group_by are functions", what, term));
            }
            let (table, bare) = column.rsplit_once('.').unwrap_or((&schema.table, &column));
            if table == schema.table {
                match schema.columns.iter().find(|c| c.name == bare) {
                    None => out.push(format!("get.aggregate.{} '{}' is not a column of this entity", what, term)),
                    Some(c) if c.encrypt => out.push(format!("get.aggregate.{} '{}' is encrypted", what, term)),
                    _ => {}
                }
            } else if !schema.get.join_tables.iter().any(|j| j.table == table) {
                out.push(format!("get.aggregate.{} '{}': '{}' is not in get.join_tables", what, term, table));
            }
        };
        a.group_by.iter().for_each(|t| check("group_by", t, true));
        a.measures.iter().for_each(|t| check("measures", t, false));
    }
    let Some(def) = &schema.report else { return out };
    if schema.columns.is_empty() {
        out.push("report: 'columns' must describe the result".into());
    }
    for (on, name) in [(schema.post.enable_method, "post"), (schema.put.enable_method, "put"), (schema.del.enable_method, "del"), (schema.patch.enable_method, "patch"), (schema.trace.enable_method, "trace")] {
        if on {
            out.push(format!("report: '{}' cannot be enabled, a report is read-only", name));
        }
    }
    for p in &def.parameters {
        if !is_valid_identifier(&p.name) || is_reserved(&p.name) || matches!(p.name.as_str(), "type" | "filename") {
            out.push(format!("report.parameters '{}' is not a usable name", p.name));
        }
        if let Err(e) = typed(p, &p.default) {
            out.push(format!("report.parameters default: {}", e));
        }
        if let Some(e) = &p.default_expr
            && let Err(e) = crate::nocode::expr::Expr::parse(e)
        {
            out.push(format!("report.parameters '{}' default_expr: {}", p.name, e));
        }
    }
    let nothing = def.parameters.iter().map(|p| (p.name.clone(), Value::Null)).collect();
    if let Err(e) = bind(schema, def, &nothing, None, "sqlite") {
        out.push(format!("report.sql: {}", e));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema(v: Value) -> TableSchema {
        let mut s: TableSchema = serde_json::from_value(v).unwrap();
        prepare("sales", &mut s);
        s
    }

    fn map(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap()
    }

    #[test]
    fn parameters_are_typed_and_bound() {
        let s = schema(json!({
            "columns": [{ "name": "total", "type_data": "decimal(18,2)" }],
            "report": { "sql": "SELECT SUM(x) AS total FROM t WHERE d >= {param.from} AND ({param.kind} IS NULL OR kind = {param.kind})",
                "parameters": [{ "name": "from", "type": "date", "required": true }, { "name": "kind" }] }
        }));
        assert!(lint(&s).is_empty(), "{:?}", lint(&s));
        let with = source(&s, &map(json!({ "from": "2026-01-01" })), None, "postgres").unwrap().unwrap();
        assert_eq!(with.sql, "SELECT SUM(x) AS total FROM t WHERE d >= CAST($1 AS DATE) AND (CAST(NULL AS TEXT) IS NULL OR kind = CAST(NULL AS TEXT))");
        assert_eq!(with.params.len(), 1);
        for (bad, why) in [(json!({}), "missing: from"), (json!({ "from": "yesterday" }), "type date"), (json!({ "from": "2026-01-01", "kindd": "x" }), "'kindd'")] {
            let e = source(&s, &map(bad), None, "sqlite").unwrap_err();
            assert!(e.contains(why), "{e}");
        }
    }

    #[test]
    fn totals_use_listed_columns_only() {
        let s: TableSchema = serde_json::from_value(json!({
            "table": "so", "columns": [{ "name": "status", "type_data": "varchar(9)" }, { "name": "at", "type_data": "date" }, { "name": "total", "type_data": "int" }, { "name": "cost", "type_data": "int" }],
            "get": { "aggregate": { "group_by": ["status", "month(at)"], "measures": ["total"] } }
        }))
        .unwrap();
        let run = |v: Value| {
            let mut q = Query::from("so");
            aggregate(&s, &map(v), "sqlite", &mut q).map(|()| (q.projection.join(", "), q.group_by.join(", "), q.sort.iter().map(|s| (s.field.clone(), s.asc)).collect::<Vec<_>>()))
        };
        let (select, group, sort) = run(json!({ "group_by": "status, Month( at )", "agg": "sum(total),count" })).unwrap();
        assert_eq!(select, "so.status AS status, STRFTIME('%Y-%m', so.at) AS at_month, SUM(so.total) AS sum_total, COUNT(*) AS count");
        assert_eq!(group, "so.status, STRFTIME('%Y-%m', so.at)");
        assert_eq!(sort, [("status".to_string(), true), ("at_month".to_string(), true)]);
        for bad in [
            json!({ "group_by": "cost" }), json!({ "agg": "sum(cost)" }), json!({ "agg": "sum(total) FROM x" }), json!({ "group_by": "day(at)" }),
            json!({ "agg": "count", "sort": "total" }), json!({ "agg": "pg_sleep(total)" }), json!({ "agg": "count", "after": "x" }),
        ] {
            assert!(run(bad.clone()).is_err(), "{bad}");
        }
        assert!(check_fields(&map(json!({ "agg": "sum(total)" })), Some(&["status".into()])).is_err());
        assert!(check_fields(&map(json!({ "agg": "count", "group_by": "status" })), Some(&["status".into()])).is_ok());
    }
}

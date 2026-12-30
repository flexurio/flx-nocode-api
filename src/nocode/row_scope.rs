//! Row-level security. `row_scope` of an entity, and of `allows[]` entries in `rules.json`, limits
//! which rows a caller reads and writes:
//!
//! ```json
//! "row_scope": { "filter": { "branch_id": "{user.branch_id}" }, "except_roles": ["auditor"] }
//! ```
//!
//! A filter maps columns to a value, a list of values or `{"in": "{user.branches}"}` (comma-separated
//! claim); all columns must match, and a list of filters matches when one of them does. A claim the
//! caller does not have matches nothing, so a missing identity shows no rows instead of all.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::AppState;
use crate::auth::Claims;
use crate::database::state::DbParam;
use crate::model::TableSchema;
use crate::nocode::pk_utils::dbparam_from_value_and_type;
use crate::nocode::repositories::data_read_repo::is_text_type;
use crate::storage::ast::{Filter, Query, Val};

/// `row_scope` of an entity.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RowScopeDef {
    pub filter: Value,
    /// Roles that see and write every row.
    #[serde(default)]
    pub except_roles: Vec<String>,
}

/// The rows one caller may touch, with the claims filled in.
#[derive(Debug, Clone, PartialEq)]
pub enum Scope {
    All(Vec<Scope>),
    Any(Vec<Scope>),
    OneOf { column: String, values: Vec<Value>, or_null: bool, text: bool },
}

/// Placeholders of a template, without braces.
fn placeholders(s: &str) -> Vec<String> {
    crate::helpers::extract_expressions(s)
}

/// Value(s) of one filter entry. A placeholder without a value contributes nothing.
fn resolve(value: &Value, split: bool, claims: Option<&Claims>, out: &mut Vec<Value>) {
    match value {
        Value::Array(items) => items.iter().for_each(|v| resolve(v, split, claims, out)),
        Value::String(s) => {
            let names = placeholders(s);
            let mut text = s.clone();
            if let [name] = names.as_slice()
                && *s == format!("{{{}}}", name)
            {
                let Some(key) = name.strip_prefix("user.") else { return };
                if let Some(Value::Array(items)) = claims.and_then(|c| c.extra(key)) {
                    out.extend(items.iter().filter(|v| !v.is_null()).cloned());
                    return;
                }
                match crate::nocode::expr::user_value(claims, key) {
                    Value::Null => return,
                    Value::String(v) => text = v,
                    other => {
                        out.push(other);
                        return;
                    }
                }
            } else {
                for name in names {
                    let claim = name.strip_prefix("user.").map(|key| crate::nocode::expr::user_value(claims, key));
                    let Some(claim) = claim.filter(|v| !v.is_null()) else { return };
                    text = text.replace(&format!("{{{}}}", name), &crate::database::state::claim_text(&claim));
                }
            }
            if split {
                out.extend(text.split(',').map(str::trim).filter(|v| !v.is_empty()).map(Value::from));
            } else if !text.is_empty() {
                out.push(Value::String(text));
            }
        }
        Value::Null | Value::Object(_) => {}
        other => out.push(other.clone()),
    }
}

/// A claim that cannot be a value of the column (text on a number) matches nothing.
fn fits(value: &Value, type_data: &str) -> bool {
    match dbparam_from_value_and_type(value, type_data) {
        DbParam::Null => false,
        DbParam::Str(_) => is_text_type(type_data) || !is_number_type(type_data),
        _ => true,
    }
}

fn is_number_type(t: &str) -> bool {
    let t = t.to_ascii_lowercase();
    ["int", "serial", "dec", "num", "float", "double", "real", "money", "bool", "bit"].iter().any(|k| t.contains(k))
}

fn compile(schema: &TableSchema, filter: &Value, claims: Option<&Claims>) -> Scope {
    match filter {
        Value::Array(options) => Scope::Any(options.iter().map(|f| compile(schema, f, claims)).collect()),
        Value::Object(map) if !map.is_empty() => Scope::All(
            map.iter()
                .map(|(column, wanted)| {
                    let type_data = schema.columns.iter().find(|c| c.name == *column).map_or("", |c| c.type_data.as_str());
                    let (source, split) = match wanted.as_object().and_then(|o| o.get("in")) {
                        Some(list) => (list, true),
                        None => (wanted, false),
                    };
                    let mut values = Vec::new();
                    resolve(source, split, claims, &mut values);
                    values.retain(|v| fits(v, type_data));
                    let or_null = source.is_null() || source.as_array().is_some_and(|a| a.iter().any(Value::is_null));
                    Scope::OneOf { column: column.clone(), values, or_null, text: is_text_type(type_data) }
                })
                .collect(),
        ),
        // Not a filter (reported by the lint): no rows rather than all.
        _ => Scope::Any(Vec::new()),
    }
}

/// Text of a stored or claimed value, the same for `1`, `"1"`, `1.00` and `true` unless the
/// column is text. CHAR columns come back padded.
fn comparable(v: &Value, text: bool) -> String {
    let s = match v {
        Value::String(s) => s.trim_end().to_string(),
        other => other.to_string(),
    };
    if text {
        return s;
    }
    match s.to_ascii_lowercase().as_str() {
        "true" => "1".into(),
        "false" => "0".into(),
        _ => s.parse::<rust_decimal::Decimal>().map_or(s, |d| d.normalize().to_string()),
    }
}

impl Scope {
    /// Scope of `route` for one request; `None` = every row.
    ///
    /// `endpoints` are the `(path, method)` pairs whose `rules.json` entries apply: an export, for
    /// example, stays within the rows of `GET /<route>`.
    pub fn of(schema: &TableSchema, claims: Option<&Claims>, endpoints: &[(&str, &str)]) -> Option<Scope> {
        let mut parts = Vec::new();
        if let Some(def) = &schema.row_scope
            && !def.except_roles.iter().any(|r| claims.is_some_and(|c| c.has_role(r)))
        {
            parts.push(compile(schema, &def.filter, claims));
        }
        for (path, method) in endpoints {
            if let Some(claims) = claims
                && let Some(filters) = crate::auth::row_scopes_at(claims, path, method)
            {
                parts.push(Scope::Any(filters.iter().map(|f| compile(schema, f, Some(claims))).collect()));
            }
        }
        match parts.len() {
            0 => None,
            1 => parts.pop(),
            _ => Some(Scope::All(parts)),
        }
    }

    pub fn to_filter(&self, schema: &TableSchema) -> Filter {
        match self {
            Scope::All(parts) => Filter::And(parts.iter().map(|p| p.to_filter(schema)).collect()),
            // No option left: matches nothing.
            Scope::Any(parts) if parts.is_empty() => Filter::In("1".into(), Vec::new()),
            Scope::Any(parts) => Filter::Or(parts.iter().map(|p| p.to_filter(schema)).collect()),
            Scope::OneOf { column, values, or_null, .. } => {
                let type_data = schema.columns.iter().find(|c| c.name == *column).map_or("", |c| c.type_data.as_str());
                let name = format!("{}.{}", schema.table, column);
                let values = values
                    .iter()
                    .map(|v| match dbparam_from_value_and_type(v, type_data) {
                        DbParam::I64(i) => Val::I64(i),
                        DbParam::F64(f) => Val::F64(f),
                        DbParam::Bool(b) => Val::Bool(b),
                        DbParam::Str(s) => Val::Str(s),
                        DbParam::Null => Val::Null,
                    })
                    .collect();
                let one_of = Filter::In(name.clone(), values);
                if *or_null { Filter::Or(vec![one_of, Filter::IsNull(name)]) } else { one_of }
            }
        }
    }

    /// Is `record` one of the caller's rows? A column missing from it counts as NULL.
    pub fn allows(&self, record: &Map<String, Value>) -> bool {
        match self {
            Scope::All(parts) => parts.iter().all(|p| p.allows(record)),
            Scope::Any(parts) => parts.iter().any(|p| p.allows(record)),
            Scope::OneOf { column, values, or_null, text } => match record.get(column) {
                None | Some(Value::Null) => *or_null,
                Some(actual) => {
                    let actual = comparable(actual, *text);
                    values.iter().any(|v| comparable(v, *text) == actual)
                }
            },
        }
    }

    /// Set the scope's columns the body leaves out, where only one value is possible.
    pub fn fill(&self, body: &mut Map<String, Value>) {
        match self {
            Scope::All(parts) => parts.iter().for_each(|p| p.fill(body)),
            Scope::Any(parts) => {
                if let [only] = parts.as_slice() {
                    only.fill(body);
                }
            }
            Scope::OneOf { column, values, or_null: false, .. } => {
                if let [only] = values.as_slice()
                    && body.get(column).is_none_or(Value::is_null)
                {
                    body.insert(column.clone(), only.clone());
                }
            }
            Scope::OneOf { .. } => {}
        }
    }

    /// Limit a query on `schema.table` to the scope.
    pub fn restrict(&self, schema: &TableSchema, query: &mut Query) {
        let own = self.to_filter(schema);
        query.filter = Some(match query.filter.take() {
            Some(f) => Filter::And(vec![f, own]),
            None => own,
        });
    }
}

/// Error of a write that would leave the caller's rows (403).
pub fn outside(what: &str) -> String {
    format!("Forbidden: {} is outside the rows this caller may write", what)
}

/// Scopes that apply to a write: of the record and of its `details[]` lines.
#[derive(Debug, Clone, Default)]
pub struct WriteScope {
    pub own: Option<Scope>,
    lines: HashMap<String, Scope>,
    /// The lines of the lines of each detail.
    below: HashMap<String, WriteScope>,
}

static UNLIMITED: once_cell::sync::Lazy<WriteScope> = once_cell::sync::Lazy::new(WriteScope::default);

impl WriteScope {
    pub fn of(state: &AppState, schema: &TableSchema, claims: Option<&Claims>, endpoints: &[(&str, &str)]) -> WriteScope {
        let mut path = vec![schema.table.clone()];
        WriteScope { own: Scope::of(schema, claims, endpoints), ..Self::of_lines(state, schema, claims, &mut path) }
    }

    fn of_lines(state: &AppState, schema: &TableSchema, claims: Option<&Claims>, path: &mut Vec<String>) -> WriteScope {
        let mut out = WriteScope::default();
        for detail in &schema.details {
            let Some((route, child)) = crate::registry::route_of_table(&detail.target_table) else { continue };
            if let Some(scope) = lines_scope(state, &route, &child, claims) {
                out.lines.insert(detail.field.clone(), scope);
            }
            if !path.contains(&child.table) {
                path.push(child.table.clone());
                let below = Self::of_lines(state, &child, claims, path);
                path.pop();
                if !below.lines.is_empty() || !below.below.is_empty() {
                    out.below.insert(detail.field.clone(), below);
                }
            }
        }
        out
    }

    /// Scopes of the lines that belong to the lines of `field`.
    pub fn below(&self, field: &str) -> &WriteScope {
        self.below.get(field).unwrap_or(&UNLIMITED)
    }

    pub fn fill(&self, body: &mut Value) {
        if let (Some(scope), Some(map)) = (&self.own, body.as_object_mut()) {
            scope.fill(map);
        }
    }

    pub fn check_new(&self, record: &Map<String, Value>) -> Result<(), String> {
        match &self.own {
            Some(scope) if !scope.allows(record) => Err(outside("the record")),
            _ => Ok(()),
        }
    }

    /// Refuse a document save that touches lines the caller cannot see: they are missing from
    /// what it read, and saving would delete them.
    pub async fn check_lines(
        &self,
        tx: &mut (dyn crate::storage::traits::TxStore + '_),
        dialect: &str,
        schema: &TableSchema,
        field: &str,
        parent_key: &Value,
    ) -> Result<(), String> {
        let Some(scope) = self.lines.get(field) else { return Ok(()) };
        let Some(detail) = schema.details.iter().find(|d| d.field == field) else { return Ok(()) };
        let Some((_, child)) = crate::registry::route_of_table(&detail.target_table) else { return Ok(()) };
        let type_of = |name: &str| child.columns.iter().find(|c| c.name == name).map(|c| c.type_data.as_str());
        let active = if type_of("deleted_at").is_some() { " AND deleted_at IS NULL" } else { "" };
        let sql = format!("SELECT * FROM {} WHERE {} = ?{}", child.table, detail.foreign_key_column, active);
        let key = dbparam_from_value_and_type(parent_key, type_of(&detail.foreign_key_column).unwrap_or(""));
        let rows = tx
            .raw_sql(&crate::database::state::rehydrate_placeholders(&sql, dialect), vec![key])
            .await
            .map_err(|e| format!("Error executing database query: {}", e))?;
        if rows.iter().filter_map(Value::as_object).all(|r| scope.allows(r)) { Ok(()) } else { Err(outside(&format!("a line of '{}'", field))) }
    }
}

/// Scope of the lines of `child` shown inside a document. As for the columns, the `GET` rules of
/// the child route count only where it has some.
pub fn lines_scope(state: &AppState, route: &str, child: &TableSchema, claims: Option<&Claims>) -> Option<Scope> {
    let own_rules = !state.is_anonymous(route, "GET") && crate::auth::has_rule(route, "GET");
    let path = format!("/{}", route);
    let endpoints = [(path.as_str(), "GET")];
    Scope::of(child, claims, if own_rules { &endpoints } else { &[] })
}

/// Refusal for an operation that cannot be limited to some rows (stored procedure, `TRACE`).
pub fn refuse_unscoped(schema: &TableSchema, claims: Option<&Claims>, path: &str, method: &str) -> Result<(), String> {
    match Scope::of(schema, claims, &[(path, method)]) {
        Some(_) => Err(format!("Forbidden: {} acts on every row, but row_scope limits this caller to some", method)),
        None => Ok(()),
    }
}

/// Entities of `readable` whose audit rows the caller may read. Where `row_scope` applies this
/// takes a query for one record (`entity` and `record_id`) that is still among the caller's rows.
pub async fn audit_entities(
    state: &AppState,
    claims: &Claims,
    readable: Vec<String>,
    entity: Option<&str>,
    record_id: Option<&str>,
) -> Result<Vec<String>, String> {
    let mut allowed = Vec::with_capacity(readable.len());
    for route in readable {
        let path = format!("/{}", route);
        let Some(schema) = crate::registry::schema(&route) else { continue };
        let Some(scope) = Scope::of(&schema, Some(claims), &[(&path, "GET")]) else {
            allowed.push(route);
            continue;
        };
        let Some(id) = record_id.filter(|_| entity.is_some_and(|e| e.eq_ignore_ascii_case(&route))) else { continue };
        let Some(pk) = crate::nocode::repositories::data_read_repo::pk_read_filter(&schema, id)? else { continue };
        let mut query = Query::from(schema.table.clone()).select(["*"]).r#where(pk).limit(1);
        scope.restrict(&schema, &mut query);
        let rows = state.store.query(&query).await.map_err(|e| format!("Error executing database query: {}", e))?;
        if !rows.is_empty() {
            allowed.push(route);
        }
    }
    Ok(allowed)
}

/// Problems of a filter: unknown columns, unknown placeholders, wrong shape.
pub fn lint(schema: &TableSchema, filter: &Value) -> Vec<String> {
    let mut problems = Vec::new();
    let options = match filter {
        Value::Array(options) if !options.is_empty() => options.iter().collect(),
        other => vec![other],
    };
    for option in options {
        let Some(map) = option.as_object().filter(|m| !m.is_empty()) else {
            problems.push("row_scope filter must be an object of columns, or a list of such objects".to_string());
            continue;
        };
        for (column, wanted) in map {
            if !schema.columns.iter().any(|c| c.name == *column) {
                problems.push(format!("row_scope column '{}' is not a column of '{}'", column, schema.table));
            }
            let source = match wanted.as_object() {
                Some(o) if o.len() == 1 && o.contains_key("in") => &o["in"],
                Some(_) => {
                    problems.push(format!("row_scope '{}': only {{\"in\": ...}} is supported", column));
                    continue;
                }
                None => wanted,
            };
            let values = source.as_array().map_or_else(|| vec![source], |a| a.iter().collect());
            for value in values {
                if value.is_object() || value.is_array() {
                    problems.push(format!("row_scope '{}': values must be plain values or templates", column));
                }
                for name in value.as_str().map(placeholders).unwrap_or_default() {
                    let known = name
                        .strip_prefix("user.")
                        .is_some_and(|k| crate::database::state::resolve_user_placeholder_param(k, None).is_ok());
                    if !known {
                        problems.push(format!("row_scope '{}': unknown placeholder {{{}}}", column, name));
                    }
                }
            }
        }
    }
    problems
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema() -> TableSchema {
        serde_json::from_value(json!({
            "table": "orders",
            "columns": [
                { "name": "id", "type_data": "bigint" },
                { "name": "branch_id", "type_data": "int" },
                { "name": "region", "type_data": "varchar(20)" }
            ]
        }))
        .unwrap()
    }

    fn claims(ext: Value) -> Claims {
        Claims { id: "7".into(), rl: "sales/127".into(), ext: ext.as_object().cloned().unwrap(), ..Claims::default() }
    }

    fn row(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap()
    }

    #[test]
    fn matches_typed_values_and_fails_closed() {
        let s = schema();
        let c = claims(json!({ "branch": "3", "regions": "ID-JK, 0012", "list": [4, 5] }));
        let scope = compile(&s, &json!({ "branch_id": "{user.branch}" }), Some(&c));
        assert!(scope.allows(&row(json!({ "branch_id": 3 }))));
        assert!(!scope.allows(&row(json!({ "branch_id": 4 }))));
        assert!(!scope.allows(&row(json!({ "branch_id": null }))));
        assert!(matches!(scope.to_filter(&s), Filter::And(f) if matches!(&f[0], Filter::In(c, v) if c == "orders.branch_id" && matches!(v[0], Val::I64(3)))));

        let scope = compile(&s, &json!({ "region": { "in": "{user.regions}" } }), Some(&c));
        assert!(scope.allows(&row(json!({ "region": "0012" }))));
        assert!(!scope.allows(&row(json!({ "region": "12" }))));

        let scope = compile(&s, &json!([{ "branch_id": "{user.list}" }, { "region": "R-{user.id}" }]), Some(&c));
        assert!(scope.allows(&row(json!({ "branch_id": 5, "region": "x" }))));
        assert!(scope.allows(&row(json!({ "branch_id": 9, "region": "R-7" }))));
        assert!(!scope.allows(&row(json!({ "branch_id": 9, "region": "x" }))));

        // No claim, text on a number, no caller at all.
        for (filter, who) in [
            (json!({ "branch_id": "{user.nope}" }), Some(&c)),
            (json!({ "branch_id": "{user.regions}" }), Some(&c)),
            (json!({ "branch_id": "{user.branch}" }), None),
            (json!({ "region": "R-{user.nope}" }), Some(&c)),
            (json!({}), Some(&c)),
        ] {
            let scope = compile(&s, &filter, who);
            assert!(!scope.allows(&row(json!({ "branch_id": 3, "region": "" }))), "{}", filter);
            assert!(!scope.allows(&row(json!({}))), "{}", filter);
        }
        assert!(compile(&s, &json!({ "branch_id": ["{user.branch}", null] }), Some(&c)).allows(&row(json!({}))));
    }

    #[test]
    fn fills_only_unambiguous_columns() {
        let s = schema();
        let c = claims(json!({ "branch": 3, "list": [4, 5] }));
        let fill = |filter: Value, body: Value| {
            let mut body = row(body);
            compile(&s, &filter, Some(&c)).fill(&mut body);
            Value::Object(body)
        };
        assert_eq!(fill(json!({ "branch_id": "{user.branch}" }), json!({})), json!({ "branch_id": 3 }));
        assert_eq!(fill(json!({ "branch_id": "{user.branch}" }), json!({ "branch_id": 9 })), json!({ "branch_id": 9 }));
        assert_eq!(fill(json!({ "branch_id": "{user.list}" }), json!({})), json!({}));
        assert_eq!(fill(json!([{ "branch_id": 1 }, { "region": "x" }]), json!({})), json!({}));
    }

    #[test]
    fn exempt_roles_have_no_scope() {
        let mut s = schema();
        s.row_scope = Some(RowScopeDef { filter: json!({ "branch_id": "{user.branch}" }), except_roles: vec!["sales".into()] });
        let c = claims(json!({}));
        assert!(Scope::of(&s, Some(&c), &[]).is_none());
        assert!(Scope::of(&s, None, &[]).is_some());
    }

    #[test]
    fn lint_reports_mistakes() {
        let s = schema();
        assert!(lint(&s, &json!([{ "branch_id": { "in": "{user.branches}" } }, { "region": ["x", null] }])).is_empty());
        for bad in [json!({}), json!("x"), json!({ "nope": 1 }), json!({ "region": { "gt": 1 } }), json!({ "region": "{record.x}" })] {
            assert_eq!(lint(&s, &bad).len(), 1, "{}", bad);
        }
    }
}

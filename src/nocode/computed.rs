//! Computed columns (`columns[].compute`), `columns[].required_when` and `validations[]`.
//!
//! A computed column always holds the result of its expression, whatever the client sends. The
//! names in it are the columns of the record, its `details[]` as lists (`sum(items, qty * price)`)
//! and, on a detail line, the document as `parent`. A document is computed again when its lines
//! are written through their own route.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::AppState;
use crate::auth::Claims;
use crate::model::{Column, DetailSchema, TableSchema};
use crate::nocode::audit_trail::AuditContext;
use crate::nocode::expr::{self, Expr, RecordScope};
use crate::nocode::pk_utils::{dbparam_from_value_and_type, is_bool_type, json_value_from_str_and_type, pk_filter};
use crate::nocode::repositories::data_update_repo::BAD_REQUEST_PREFIX;
use crate::storage::ast::Filter;
use crate::storage::traits::TxStore;

type Record = Map<String, Value>;

/// One entry of `validations[]`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Validation {
    /// Must hold for the record to be saved.
    pub expr: String,
    pub message: String,
    /// Check only where this holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    /// `create`, `update`; empty = both.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Create,
    Update,
}

impl Event {
    fn name(self) -> &'static str {
        match self {
            Event::Create => "create",
            Event::Update => "update",
        }
    }
}

fn rejected(e: impl std::fmt::Display) -> String {
    format!("{}{}", BAD_REQUEST_PREFIX, e)
}

// ── What refers to what ───────────────────────────────────────────────────────

/// First segments of the names an expression reads (`items.qty` -> `items`).
fn roots(src: &str) -> Vec<String> {
    let Ok(expr) = Expr::parse(src) else { return Vec::new() };
    expr.names()
        .into_iter()
        // Inside `sum(items, qty * price)` the names are columns of the line.
        .filter(|(_, list)| list.is_none())
        .map(|(name, _)| {
            let name = name.strip_prefix("record.").unwrap_or(&name);
            name.split('.').next().unwrap_or(name).to_string()
        })
        .collect()
}

pub fn is_computed(col: &Column) -> bool {
    !col.compute.is_empty()
}

pub fn has_rules(schema: &TableSchema) -> bool {
    !schema.validations.is_empty() || schema.columns.iter().any(|c| is_computed(c) || !c.required_when.is_empty())
}

/// Every expression of the entity except the computed columns.
fn checks(schema: &TableSchema) -> impl Iterator<Item = &str> {
    let rules = schema.validations.iter().flat_map(|v| [Some(v.expr.as_str()), v.when.as_deref()]).flatten();
    rules.chain(schema.columns.iter().map(|c| c.required_when.as_str()).filter(|s| !s.is_empty()))
}

/// Computed columns, those another one reads first.
fn ordered(schema: &TableSchema) -> Vec<&Column> {
    fn visit<'a>(schema: &'a TableSchema, col: &'a Column, seen: &mut HashSet<&'a str>, out: &mut Vec<&'a Column>) {
        if !seen.insert(&col.name) {
            return;
        }
        for name in roots(&col.compute) {
            if let Some(dep) = schema.columns.iter().find(|c| c.name == name && is_computed(c)) {
                visit(schema, dep, seen, out);
            }
        }
        out.push(col);
    }
    let (mut seen, mut out) = (HashSet::new(), Vec::new());
    for col in schema.columns.iter().filter(|c| is_computed(c)) {
        visit(schema, col, &mut seen, &mut out);
    }
    out
}

/// Computed columns that need the `details[]`, directly or through another computed column.
fn from_details(schema: &TableSchema) -> HashSet<&str> {
    let mut late: HashSet<&str> = HashSet::new();
    for col in ordered(schema) {
        if roots(&col.compute).iter().any(|r| late.contains(r.as_str()) || schema.details.iter().any(|d| d.field == *r)) {
            late.insert(&col.name);
        }
    }
    late
}

/// Does the entity read lines of `field` in a computed column or a check?
fn reads_lines(schema: &TableSchema, field: &str) -> bool {
    let computed = schema.columns.iter().map(|c| c.compute.as_str()).filter(|s| !s.is_empty());
    computed.chain(checks(schema)).any(|src| roots(src).iter().any(|r| r == field))
}

fn reads_parent(schema: &TableSchema) -> bool {
    let computed = schema.columns.iter().map(|c| c.compute.as_str()).filter(|s| !s.is_empty());
    computed.chain(checks(schema)).any(|src| roots(src).iter().any(|r| r == "parent"))
}

fn child_schema(detail: &DetailSchema) -> Option<std::sync::Arc<TableSchema>> {
    crate::registry::schema_of_table(&detail.target_table)
}

// ── Evaluation ────────────────────────────────────────────────────────────────

/// Does a column of this type hold numbers?
pub fn is_number_type(type_data: &str) -> bool {
    let t = type_data.to_ascii_lowercase();
    !is_bool_type(&t) && (t.contains("int") || t.contains("serial") || is_decimal(&t))
}

fn is_decimal(t: &str) -> bool {
    ["dec", "numeric", "money", "float", "double", "real"].iter().any(|k| t.contains(k))
}

/// The record as expressions see it: numbers of numeric columns, also when sent as text.
fn typed(schema: &TableSchema, record: &Record) -> Record {
    let mut out = record.clone();
    for col in &schema.columns {
        let t = col.type_data.to_ascii_lowercase();
        if let Some(Value::String(s)) = out.get(&col.name)
            && !is_bool_type(&t)
            && (t.contains("int") || is_decimal(&t))
        {
            let number = s.trim().parse::<rust_decimal::Decimal>().map(expr::decimal_json);
            let value = if s.trim().is_empty() { Value::Null } else { number.unwrap_or_else(|_| Value::String(s.clone())) };
            out.insert(col.name.clone(), value);
        }
    }
    for detail in &schema.details {
        if let Some(child) = child_schema(detail)
            && let Some(Value::Array(rows)) = out.get_mut(&detail.field)
        {
            for row in rows.iter_mut() {
                if let Value::Object(line) = row {
                    *line = typed(&child, line);
                }
            }
        }
    }
    out
}

/// Fit a result to its column: decimals are rounded half away from zero to the column's scale.
fn fit(col: &Column, value: Value) -> Value {
    let t = col.type_data.to_ascii_lowercase();
    let text = match &value {
        Value::Null => return Value::Null,
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    if !is_bool_type(&t) && (t.contains("int") || is_decimal(&t)) {
        let scale = if t.contains("int") {
            Some(0)
        } else {
            let args = t.split_once('(').map_or("", |(_, rest)| rest.trim_end_matches(')'));
            match args.split_once(',') {
                Some((_, scale)) => scale.trim().parse::<u32>().ok(),
                None => (!args.is_empty()).then_some(0),
            }
        };
        if let (Ok(number), Some(scale)) = (text.trim().parse::<rust_decimal::Decimal>(), scale) {
            let rounded = number.round_dp_with_strategy(scale, rust_decimal::RoundingStrategy::MidpointAwayFromZero);
            return json_value_from_str_and_type(&rounded.normalize().to_string(), &t);
        }
    }
    json_value_from_str_and_type(&text, &t)
}

fn same(col: &Column, a: &Value, b: &Value) -> bool {
    let blank = |v: &Value| v.is_null();
    match (blank(a), blank(b)) {
        (true, true) => true,
        (false, false) => fit(col, a.clone()) == fit(col, b.clone()),
        _ => false,
    }
}

/// Compute the columns `wanted` selects into `view`; returns those whose value changed.
fn compute(
    schema: &TableSchema,
    view: &mut Record,
    old: Option<&Record>,
    claims: Option<&Claims>,
    wanted: impl Fn(&Column) -> bool,
) -> Result<Record, String> {
    let mut changed = Map::new();
    for col in ordered(schema).into_iter().filter(|c| wanted(c)) {
        let value = Expr::parse(&col.compute)
            .and_then(|e| e.eval(&RecordScope { record: view, old, claims }))
            .map_err(|e| rejected(format!("Cannot compute '{}': {}", col.name, e)))?;
        let value = fit(col, value.into_json());
        if value.is_null() && !col.nullable {
            return Err(rejected(format!("Missing required field: {} (a value it is computed from is missing)", col.name)));
        }
        if !view.get(&col.name).is_some_and(|before| same(col, before, &value)) {
            changed.insert(col.name.clone(), value.clone());
        }
        view.insert(col.name.clone(), value);
    }
    Ok(changed)
}

/// `required_when` and `validations[]`; every failing message is reported at once.
fn check(
    schema: &TableSchema,
    view: &Record,
    old: Option<&Record>,
    claims: Option<&Claims>,
    event: Event,
    wanted: impl Fn(&str) -> bool,
) -> Result<(), String> {
    let scope = RecordScope { record: view, old, claims };
    let holds = |src: &str| expr::eval_bool(src, &scope).map_err(|e| rejected(format!("Cannot evaluate '{}': {}", src, e)));
    let mut failed: Vec<String> = Vec::new();
    for col in schema.columns.iter().filter(|c| !c.required_when.is_empty() && wanted(&c.required_when)) {
        let missing = view.get(&col.name).is_none_or(|v| v.is_null() || v.as_str().is_some_and(|s| s.trim().is_empty()));
        if missing && holds(&col.required_when)? {
            failed.push(format!("Missing required field: {}", col.name));
        }
    }
    for rule in &schema.validations {
        let sources = [Some(rule.expr.as_str()), rule.when.as_deref()];
        if !rule.on.is_empty() && !rule.on.iter().any(|e| e.eq_ignore_ascii_case(event.name()))
            || !sources.into_iter().flatten().any(&wanted)
        {
            continue;
        }
        let applies = match &rule.when {
            Some(when) => holds(when)?,
            None => true,
        };
        if applies && !holds(&rule.expr)? {
            failed.push(rule.message.clone());
        }
    }
    if failed.is_empty() { Ok(()) } else { Err(rejected(failed.join(crate::nocode::transition_guard::MESSAGE_SEPARATOR))) }
}

fn with_defaults(schema: &TableSchema, view: &mut Record) {
    for col in &schema.columns {
        if let Some(default) = &col.default
            && !view.contains_key(&col.name)
            && !default.contains('(')
            && !default.to_ascii_lowercase().starts_with("current_")
        {
            view.insert(col.name.clone(), json_value_from_str_and_type(default.trim_matches('\''), &col.type_data));
        }
    }
}

fn at_line(detail: &DetailSchema, index: usize, e: String) -> String {
    let text = e.strip_prefix(BAD_REQUEST_PREFIX).unwrap_or(&e);
    rejected(format!("Item #{} in '{}': {}", index + 1, detail.field, text))
}

fn without_lists(schema: &TableSchema, view: &Record) -> Value {
    Value::Object(view.iter().filter(|(k, _)| !schema.details.iter().any(|d| d.field == **k)).map(|(k, v)| (k.clone(), v.clone())).collect())
}

/// Has the entity, or may its lines have, columns to compute or checks?
pub fn needs_values(schema: &TableSchema) -> bool {
    has_rules(schema) || !schema.details.is_empty()
}

/// Drop what the client sent for computed columns.
pub fn strip(schema: &TableSchema, record: &mut Record) {
    for col in schema.columns.iter().filter(|c| is_computed(c)) {
        record.remove(&col.name);
    }
}

/// Compute and check a new record and its lines, before anything is written.
///
/// What reads `parent` waits for [`after_write`] unless this is a line of the document itself.
pub fn on_create(schema: &TableSchema, body: &mut Record, claims: Option<&Claims>) -> Result<(), String> {
    if !needs_values(schema) {
        return Ok(());
    }
    strip(schema, body);
    let late = from_details(schema);
    let waits = |src: &str| roots(src).iter().any(|r| r == "parent");
    let mut view = typed(schema, body);
    with_defaults(schema, &mut view);
    compute(schema, &mut view, None, claims, |c| !late.contains(c.name.as_str()) && !waits(&c.compute))?;
    lines_on_create(schema, body, &mut view, claims)?;
    compute(schema, &mut view, None, claims, |c| late.contains(c.name.as_str()) && !waits(&c.compute))?;
    check(schema, &view, None, claims, Event::Create, |src| !waits(src))?;
    for col in schema.columns.iter().filter(|c| is_computed(c)) {
        if let Some(value) = view.get(&col.name) {
            body.insert(col.name.clone(), value.clone());
        }
    }
    Ok(())
}

/// Compute and check the lines in `record`, and show the result to `view`.
fn lines_on_create(schema: &TableSchema, record: &mut Record, view: &mut Record, claims: Option<&Claims>) -> Result<(), String> {
    for detail in &schema.details {
        // Said here: a formula over the list would only complain about the list.
        if let Some(i) = record.get(&detail.field).and_then(Value::as_array).and_then(|items| items.iter().position(|v| !v.is_object())) {
            return Err(rejected(format!("Detail item #{} in '{}' must be a JSON object", i + 1, detail.field)));
        }
        let Some(child) = child_schema(detail).filter(|c| needs_values(c)) else { continue };
        let parent = without_lists(schema, view);
        let Some(Value::Array(items)) = record.get_mut(&detail.field) else { continue };
        for (i, item) in items.iter_mut().enumerate() {
            if let Value::Object(line) = item {
                line_on_create(&child, line, &parent, claims).map_err(|e| at_line(detail, i, e))?;
            }
        }
        view.extend(typed(schema, &Map::from_iter([(detail.field.clone(), Value::Array(items.clone()))])));
    }
    Ok(())
}

fn line_on_create(child: &TableSchema, line: &mut Record, parent: &Value, claims: Option<&Claims>) -> Result<(), String> {
    strip(child, line);
    let mut view = typed(child, line);
    with_defaults(child, &mut view);
    view.insert("parent".into(), parent.clone());
    let late = from_details(child);
    compute(child, &mut view, None, claims, |c| !late.contains(c.name.as_str()))?;
    lines_on_create(child, line, &mut view, claims)?;
    compute(child, &mut view, None, claims, |c| late.contains(c.name.as_str()))?;
    check(child, &view, None, claims, Event::Create, |_| true)?;
    for col in child.columns.iter().filter(|c| is_computed(c)) {
        line.insert(col.name.clone(), view.remove(&col.name).unwrap_or(Value::Null));
    }
    Ok(())
}

/// New lines of an updated document: their computed columns must be there for the INSERT.
/// Checks and stored lines follow in [`settle_lines`].
pub fn new_lines(child: &TableSchema, line: &mut Record, parent: &Record, claims: Option<&Claims>) {
    strip(child, line);
    let mut view = typed(child, line);
    with_defaults(child, &mut view);
    view.insert("parent".into(), Value::Object(parent.clone()));
    // A stored line may send only its changes; what cannot be computed yet follows later.
    let late = from_details(child);
    let early = compute(child, &mut view, None, claims, |c| !late.contains(c.name.as_str())).unwrap_or_default();
    let mut fresh = Map::new();
    for detail in &child.details {
        let Some(below) = child_schema(detail).filter(|c| needs_values(c)) else { continue };
        let Some(Value::Array(items)) = line.get_mut(&detail.field) else { continue };
        let Value::Object(document) = without_lists(child, &view) else { continue };
        for item in items.iter_mut().filter_map(Value::as_object_mut) {
            new_lines(&below, item, &document, claims);
        }
        fresh.insert(detail.field.clone(), Value::Array(items.clone()));
    }
    view.extend(typed(child, &fresh));
    let values = compute(child, &mut view, None, claims, |c| late.contains(c.name.as_str())).unwrap_or_default();
    line.extend(early.into_iter().chain(values).filter(|(_, v)| !v.is_null()));
}

// ── In the transaction ────────────────────────────────────────────────────────

/// What the steps inside a transaction share.
pub struct Env<'a> {
    pub state: &'a AppState,
    pub claims: Option<&'a Claims>,
    pub audit: &'a AuditContext<'a>,
}

fn key_column(detail: &DetailSchema) -> &str {
    detail.parent_key_column.as_deref().filter(|s| !s.is_empty()).unwrap_or("id")
}

fn type_of<'a>(schema: &'a TableSchema, column: &str) -> &'a str {
    schema.columns.iter().find(|c| c.name == column).map_or("", |c| c.type_data.as_str())
}

pub(crate) fn record_id(schema: &TableSchema, row: &Record) -> String {
    let text = |c: &String| match row.get(c) {
        Some(Value::String(s)) => s.clone(),
        Some(v) if !v.is_null() => v.to_string(),
        _ => String::new(),
    };
    let keys = &schema.primary_key.columns;
    if keys.is_empty() { text(&"id".to_string()) } else { keys.iter().map(text).collect::<Vec<_>>().join("~") }
}

async fn read_lines(env: &Env<'_>, tx: &mut (dyn TxStore + '_), detail: &DetailSchema, child: &TableSchema, key: &Value) -> Result<Vec<Value>, String> {
    let active = if child.columns.iter().any(|c| c.name == "deleted_at") { " AND deleted_at IS NULL" } else { "" };
    let order = child.primary_key.columns.first().map_or(String::new(), |c| format!(" ORDER BY {}", c));
    let sql = format!("SELECT * FROM {} WHERE {} = ?{}{}", child.table, detail.foreign_key_column, active, order);
    let sql = crate::database::state::rehydrate_placeholders(&sql, env.state.db_type.as_str());
    tx.raw_sql(&sql, vec![dbparam_from_value_and_type(key, type_of(child, &detail.foreign_key_column))])
        .await
        .map_err(|e| format!("Error executing database query: {}", e))
}

async fn write(tx: &mut (dyn TxStore + '_), schema: &TableSchema, id: &str, changed: &Record) -> Result<(), String> {
    let filter: Filter = pk_filter(schema, id)?;
    tx.update(&schema.table, Some(filter), Value::Object(changed.clone()))
        .await
        .map(|_| ())
        .map_err(|e| format!("Error executing update of computed columns: {}", e))
}

/// Compute and check stored lines under `parent`; `rows` get the new values. What depends on lines
/// of their own follows in [`finish_lines`].
pub async fn settle_lines(
    env: &Env<'_>,
    tx: &mut (dyn TxStore + '_),
    detail: &DetailSchema,
    parent: &Record,
    rows: &mut [Value],
) -> Result<(), String> {
    let Some(child) = child_schema(detail).filter(|c| has_rules(c)) else { return Ok(()) };
    for (i, row) in rows.iter_mut().enumerate() {
        let Value::Object(line) = row else { continue };
        let mut view = typed(&child, line);
        view.insert("parent".into(), Value::Object(parent.clone()));
        let late = from_details(&child);
        let changed = compute(&child, &mut view, None, env.claims, |c| !late.contains(c.name.as_str())).map_err(|e| at_line(detail, i, e))?;
        if child.details.is_empty() {
            check(&child, &view, None, env.claims, Event::Update, |_| true).map_err(|e| at_line(detail, i, e))?;
        }
        if !changed.is_empty() {
            write(tx, &child, &record_id(&child, line), &changed).await?;
            line.extend(changed);
        }
    }
    Ok(())
}

/// After the lines of `rows` were written: what depends on them, and all checks of `rows`.
pub async fn finish_lines(env: &Env<'_>, tx: &mut (dyn TxStore + '_), detail: &DetailSchema, rows: &mut [Value]) -> Result<(), String> {
    let Some(child) = child_schema(detail).filter(|c| !c.details.is_empty()) else { return Ok(()) };
    for (i, row) in rows.iter_mut().enumerate() {
        let Value::Object(line) = row else { continue };
        let id = record_id(&child, line);
        let changed = Box::pin(after_write(env, &mut *tx, &child, &id, Some(line), line)).await.map_err(|e| at_line(detail, i, e))?;
        line.extend(changed);
    }
    Ok(())
}

/// The document `record` is a line of, for `parent.<column>`.
async fn load_parent(env: &Env<'_>, tx: &mut (dyn TxStore + '_), schema: &TableSchema, record: &Record) -> Result<Value, String> {
    if !reads_parent(schema) {
        return Ok(Value::Null);
    }
    for (parent, detail) in owners(schema) {
        let Some(key) = record.get(&detail.foreign_key_column).filter(|v| !v.is_null()) else { continue };
        if let Some(row) = select_one(env, tx, &parent, key_column(&detail), key).await? {
            return Ok(Value::Object(typed(&parent, &row)));
        }
    }
    Ok(Value::Null)
}

fn owners(child: &TableSchema) -> Vec<(std::sync::Arc<TableSchema>, DetailSchema)> {
    let registry = crate::registry::snapshot();
    let mut found: Vec<_> = registry
        .schemas
        .values()
        .flat_map(|p| p.details.iter().map(move |d| (p.clone(), d.clone())))
        .filter(|(_, d)| d.target_table.eq_ignore_ascii_case(&child.table) && !d.foreign_key_column.is_empty())
        .collect();
    // Same lock order in every transaction.
    found.sort_by(|a, b| (&a.0.table, &a.1.field).cmp(&(&b.0.table, &b.1.field)));
    found
}

async fn select_one(env: &Env<'_>, tx: &mut (dyn TxStore + '_), schema: &TableSchema, column: &str, key: &Value) -> Result<Option<Record>, String> {
    let sql = crate::nocode::pk_utils::select_for_update_sql(&schema.table, &format!("{} = ?", column), env.state.db_type.as_str());
    let rows = tx
        .raw_sql(&sql, vec![dbparam_from_value_and_type(key, type_of(schema, column))])
        .await
        .map_err(|e| format!("Error executing database query: {}", e))?;
    Ok(rows.into_iter().find_map(|r| match r {
        Value::Object(row) if row.get("deleted_at").is_none_or(Value::is_null) => Some(row),
        _ => None,
    }))
}

/// Before the UPDATE: values of the computed columns that need no lines. `record` is the stored
/// row with the changes applied.
pub async fn before_update(env: &Env<'_>, tx: &mut (dyn TxStore + '_), schema: &TableSchema, old: &Record, record: &Record) -> Result<Record, String> {
    if !has_rules(schema) {
        return Ok(Map::new());
    }
    let mut view = typed(schema, record);
    view.insert("parent".into(), load_parent(env, tx, schema, record).await?);
    let late = from_details(schema);
    compute(schema, &mut view, Some(old), env.claims, |c| !late.contains(c.name.as_str()))
}

/// After the record and its lines were written: columns that need the lines, then all checks.
/// Writes and returns the changed columns. `record` holds the detail lists that were synced.
pub async fn after_write(
    env: &Env<'_>,
    tx: &mut (dyn TxStore + '_),
    schema: &TableSchema,
    id: &str,
    old: Option<&Record>,
    record: &Record,
) -> Result<Record, String> {
    let mut lists = Map::new();
    for detail in &schema.details {
        let Some(child) = child_schema(detail) else { continue };
        // Lines that were not sent still follow a change of the document.
        let refresh = reads_parent(&child) && old.is_some() && !record.contains_key(&detail.field);
        if !refresh && !reads_lines(schema, &detail.field) {
            continue;
        }
        let Some(key) = record.get(key_column(detail)).filter(|v| !v.is_null()) else { continue };
        let mut rows = read_lines(env, tx, detail, &child, key).await?;
        if refresh {
            let before = rows.clone();
            let mut parent = typed(schema, record);
            parent.retain(|k, _| !schema.details.iter().any(|d| d.field == *k));
            settle_lines(env, tx, detail, &parent, &mut rows).await?;
            finish_lines(env, tx, detail, &mut rows).await?;
            audit_lines(env, tx, &child, &before, &rows).await?;
        }
        lists.insert(detail.field.clone(), Value::Array(rows));
    }
    if !has_rules(schema) {
        return Ok(Map::new());
    }
    let mut view = record.clone();
    view.extend(lists);
    let mut view = typed(schema, &view);
    view.insert("parent".into(), load_parent(env, tx, schema, record).await?);
    let event = if old.is_some() { Event::Update } else { Event::Create };
    let changed = compute(schema, &mut view, old, env.claims, |_| true)?;
    check(schema, &view, old, env.claims, event, |_| true)?;
    if !changed.is_empty() {
        write(tx, schema, id, &changed).await?;
    }
    Ok(changed)
}

async fn audit_lines(env: &Env<'_>, tx: &mut (dyn TxStore + '_), child: &TableSchema, before: &[Value], after: &[Value]) -> Result<(), String> {
    use crate::nocode::audit_trail as audit;
    let Some(target) = audit::audit_target_for_table(&child.table) else { return Ok(()) };
    audit::record_snapshot_diff_in_tx(&mut *tx, &target, before, after, audit::DETAIL_ACTIONS, env.audit, false)
        .await
        .map(|_| ())
}

/// Does creating `schema` need [`after_write`]? Everything else was settled in memory.
pub fn waits_for_parent(schema: &TableSchema) -> bool {
    has_rules(schema) && reads_parent(schema)
}

/// Compute the documents that own `rows` (a line before and after a change) again. Returns the
/// routes whose records changed.
pub async fn roll_up(env: &Env<'_>, tx: &mut (dyn TxStore + '_), child: &TableSchema, rows: &[&Record]) -> Result<Vec<String>, String> {
    let mut touched = Vec::new();
    // Upwards through nested documents; the depth only guards against a circular configuration.
    let mut queue: Vec<(std::sync::Arc<TableSchema>, Vec<Record>)> =
        vec![(std::sync::Arc::new(child.clone()), rows.iter().map(|r| (*r).clone()).collect())];
    for _ in 0..8 {
        let mut next = Vec::new();
        for (child, rows) in queue {
            for (parent, detail) in owners(&child) {
                if !reads_lines(&parent, &detail.field) {
                    continue;
                }
                let mut seen: Vec<&Value> = Vec::new();
                for key in rows.iter().filter_map(|r| r.get(&detail.foreign_key_column)) {
                    if key.is_null() || seen.contains(&key) {
                        continue;
                    }
                    seen.push(key);
                    if let Some((old, new)) = refresh_owner(env, tx, &parent, &detail, key).await? {
                        touched.extend(crate::registry::route_of_table(&parent.table).map(|(route, _)| route));
                        next.push((parent.clone(), vec![old, new]));
                    }
                }
            }
        }
        if next.is_empty() {
            break;
        }
        queue = next;
    }
    Ok(touched)
}

async fn refresh_owner(env: &Env<'_>, tx: &mut (dyn TxStore + '_), parent: &TableSchema, detail: &DetailSchema, key: &Value) -> Result<Option<(Record, Record)>, String> {
    let Some(old) = select_one(env, tx, parent, key_column(detail), key).await? else { return Ok(None) };
    let id = record_id(parent, &old);
    let mut changed = after_write(env, tx, parent, &id, Some(&old), &old).await?;
    if changed.is_empty() {
        return Ok(None);
    }
    // A client that read the document before must notice.
    if let Some(col) = parent.columns.iter().find(|c| c.name.eq_ignore_ascii_case("version")) {
        let version = old.get(&col.name).and_then(Value::as_i64).unwrap_or(0) + 1;
        let bump = Map::from_iter([(col.name.clone(), Value::from(version))]);
        write(tx, parent, &id, &bump).await?;
        changed.extend(bump);
    }
    let mut new = old.clone();
    new.extend(changed);
    use crate::nocode::audit_trail as audit;
    if audit::is_enabled(parent)
        && let Some((route, _)) = crate::registry::route_of_table(&parent.table)
    {
        let changes = audit::compute_diff(parent, &old, &new);
        audit::record_update_in_tx(&mut *tx, parent, &route, &id, &changes, env.audit)
            .await
            .map_err(|e| format!("Error recording audit trail: {}", e))?;
    }
    Ok(Some((old, new)))
}

// ── Lint ──────────────────────────────────────────────────────────────────────

/// Computed columns that depend on themselves.
pub fn cycles(schema: &TableSchema) -> Vec<String> {
    let reaches = |from: &Column| {
        let (mut seen, mut todo) = (HashSet::new(), roots(&from.compute));
        while let Some(name) = todo.pop() {
            if name == from.name {
                return true;
            }
            if let Some(col) = schema.columns.iter().find(|c| c.name == name && is_computed(c))
                && seen.insert(name)
            {
                todo.extend(roots(&col.compute));
            }
        }
        false
    };
    schema.columns.iter().filter(|c| is_computed(c) && reaches(c)).map(|c| c.name.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema(v: Value) -> TableSchema {
        serde_json::from_value(v).unwrap()
    }

    fn create(s: &TableSchema, body: Value) -> Result<Value, String> {
        let mut body = body.as_object().cloned().unwrap();
        on_create(s, &mut body, None)?;
        Ok(Value::Object(body))
    }

    #[test]
    fn computes_in_dependency_order_and_rounds() {
        let s = schema(json!({ "table": "t", "columns": [
            { "name": "total", "nullable": true, "type_data": "decimal(12,2)", "compute": "net + tax" },
            { "name": "tax", "nullable": true, "type_data": "decimal(12,2)", "compute": "net * 0.11" },
            { "name": "net", "nullable": true, "type_data": "decimal(12,2)", "compute": "qty * price" },
            { "name": "qty", "type_data": "int", "default": "1" },
            { "name": "price", "nullable": true, "type_data": "decimal(12,2)" },
            { "name": "label", "nullable": true, "type_data": "varchar(20)", "compute": "if(total > 100, 'BIG', 'SMALL')" }
        ] }));
        let out = create(&s, json!({ "qty": "3", "price": 33.35, "total": 1 })).unwrap();
        assert_eq!(out["net"], json!(100.05));
        assert_eq!(out["tax"], json!(11.01));
        assert_eq!(out["total"], json!(111.06));
        assert_eq!(out["label"], "BIG");
        assert_eq!(create(&s, json!({ "price": 2 })).unwrap()["net"], json!(2.0), "the default counts");
        assert_eq!(create(&s, json!({ "qty": 3 })).unwrap()["total"], Value::Null);
        let mut strict = s.clone();
        strict.columns[0].nullable = false;
        assert!(create(&strict, json!({ "qty": 3 })).unwrap_err().contains("Missing required field: total"));
        assert!(cycles(&s).is_empty());
    }

    #[test]
    fn reports_every_failed_check() {
        let s = schema(json!({ "table": "t",
            "columns": [
                { "name": "kind", "type_data": "varchar(10)" }, { "name": "qty", "type_data": "int" },
                { "name": "reason", "type_data": "text", "required_when": "kind == 'RETURN'" }
            ],
            "validations": [
                { "expr": "qty > 0", "message": "qty must be positive" },
                { "expr": "qty <= 5", "message": "at most 5", "when": "kind == 'RETURN'", "on": ["create"] },
                { "expr": "qty == 1", "message": "never on create", "on": ["update"] }
            ] }));
        assert!(create(&s, json!({ "kind": "SALE", "qty": 9 })).is_ok());
        let e = create(&s, json!({ "kind": "RETURN", "qty": 9 })).unwrap_err();
        assert!(e.contains("Missing required field: reason") && e.contains("at most 5") && !e.contains("never"), "{e}");
        assert!(create(&s, json!({ "kind": "SALE" })).unwrap_err().contains("positive"), "null does not pass");
    }

    #[test]
    fn finds_cycles_and_line_based_columns() {
        let s = schema(json!({ "table": "t",
            "columns": [
                { "name": "a", "type_data": "int", "compute": "b + 1" }, { "name": "b", "type_data": "int", "compute": "a" },
                { "name": "total", "type_data": "int", "compute": "sum(items, qty)" }, { "name": "gross", "type_data": "int", "compute": "total * 2" },
                { "name": "plain", "type_data": "int", "compute": "1" }
            ],
            "details": [{ "field": "items", "target_table": "x", "foreign_key_column": "t_id" }] }));
        assert_eq!(cycles(&s), ["a", "b"]);
        let mut late: Vec<_> = from_details(&s).into_iter().collect();
        late.sort();
        assert_eq!(late, ["gross", "total"]);
        assert!(reads_lines(&s, "items") && !reads_lines(&s, "other"));
    }
}

//! Approvals: `state_machine.transitions[].approval`. A record that enters the `from` state gets
//! one task per step (`flx_approvals`). Approvers find them with `GET /tasks` and answer with
//! `POST /tasks/{id}`; the last approval performs the transition through the normal update
//! pipeline, a rejection moves the record to `reject_to`.
//!
//! The tasks belong to the content they were opened for (`fingerprint`). When the record or its
//! lines change, by whatever way, the approval starts again.

use std::collections::BTreeSet;
use std::sync::Arc;

use actix_web::http::StatusCode;
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::AppState;
use crate::auth::Claims;
use crate::error::ApiError;
use crate::model::{Column, Index, PrimaryKey, StateMachine, StateTransition, TableSchema};
use crate::nocode::audit_trail::AuditContext;
use crate::nocode::expr::{Expr, RecordScope};
use crate::nocode::pk_utils::{dbparam_from_value_and_type, pk_where_clause, select_for_update_sql, validate_pk_path};
use crate::nocode::repositories::data_update_repo::{
    BAD_REQUEST_PREFIX, FORBIDDEN_PREFIX, SignatureHeader, TransitionCaller, check_not_same_as,
    check_transition_guards_detailed, check_transition_rights, consume_signature, check_signature_scope,
};
use crate::storage::ast::{Filter, Query, Val};
use crate::storage::traits::TxStore;

pub const TASKS: &str = "flx_approvals";
pub const DECISIONS: &str = "flx_approval_decisions";
pub const DELEGATES: &str = "flx_approval_delegates";

type Record = Map<String, Value>;

// ── Configuration ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Approval {
    pub steps: Vec<ApprovalStep>,
    /// State of a rejected record. Needs a transition of its own from the same state.
    pub reject_to: String,
    /// One person can answer several steps of the same approval.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_same_person: bool,
    /// Columns and details that may change without starting the approval again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ignore_columns: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ApprovalStep {
    pub name: String,
    /// Anyone with one of these roles.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roles: Vec<String>,
    /// The person named in this column of the record (see `actor_claim` of the transition).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_column: Option<String>,
    /// Number of people who must approve (default 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<u32>,
    /// Expression over the record; the step is skipped where it does not hold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    /// Steps with the same number run side by side. Default: one after another.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_hours: Option<u32>,
}

/// Steps that `record` needs, with their order.
pub fn applicable<'a>(approval: &'a Approval, record: &Record) -> Vec<(i64, &'a ApprovalStep)> {
    let scope = RecordScope { record, old: None, claims: None };
    approval
        .steps
        .iter()
        .enumerate()
        .filter(|(_, s)| match s.when.as_deref() {
            // A condition that cannot be evaluated does not remove a control.
            Some(when) => Expr::parse(when).and_then(|e| e.eval(&scope)).map_or(true, |v| v.truthy()),
            None => true,
        })
        .map(|(i, s)| (s.order.unwrap_or(i as i64 + 1), s))
        .collect()
}

fn leaves(rule: &StateTransition, status: &str) -> bool {
    let is = |v: &Value| v.as_str().is_some_and(|s| s.eq_ignore_ascii_case(status));
    match &rule.from {
        Value::Array(any) => any.iter().any(is),
        one => is(one),
    }
}

/// The transition with an approval that starts in `status`.
fn approval_from<'a>(sm: &'a StateMachine, status: &str) -> Option<(&'a StateTransition, &'a Approval)> {
    sm.transitions.iter().filter(|t| leaves(t, status)).find_map(|t| Some((t, t.approval.as_ref()?)))
}

pub fn is_used(schema: &TableSchema) -> bool {
    schema.state_machine.as_ref().is_some_and(|sm| sm.transitions.iter().any(|t| t.approval.is_some()))
}

/// Problems of the approvals of one entity.
pub fn lint(schema: &TableSchema) -> Vec<String> {
    let mut out = Vec::new();
    let Some(sm) = &schema.state_machine else { return out };
    let has = |name: &str| schema.columns.iter().any(|c| c.name == name);
    let mut starts: BTreeSet<String> = BTreeSet::new();
    for (i, t) in sm.transitions.iter().enumerate() {
        let Some(a) = &t.approval else { continue };
        let at = format!("state_machine.transitions[{}].approval", i);
        let from: Vec<&str> = match &t.from {
            Value::Array(any) => any.iter().filter_map(Value::as_str).collect(),
            one => one.as_str().into_iter().collect(),
        };
        for state in &from {
            if *state == "*" {
                out.push(format!("{}: 'from' must name the states, not '*'", at));
            } else if !starts.insert(state.to_ascii_lowercase()) {
                out.push(format!("{}: state '{}' already has a transition with an approval", at, state));
            }
            if !sm.transitions.iter().any(|r| r.approval.is_none() && r.to.eq_ignore_ascii_case(&a.reject_to) && (leaves(r, state) || r.from == "*")) {
                out.push(format!("{}: reject_to '{}' needs a transition from '{}' without an approval", at, a.reject_to, state));
            }
        }
        if a.steps.is_empty() {
            out.push(format!("{}.steps is empty", at));
        }
        for name in &a.ignore_columns {
            if !has(name) && !schema.details.iter().any(|d| d.field == *name) {
                out.push(format!("{}.ignore_columns '{}' is neither a column nor a detail", at, name));
            }
        }
        for (n, s) in a.steps.iter().enumerate() {
            let at = format!("{}.steps[{}]", at, n);
            if s.name.trim().is_empty() {
                out.push(format!("{}.name is empty", at));
            }
            if s.roles.iter().all(|r| r.trim().is_empty()) && s.user_column.is_none() {
                out.push(format!("{} needs 'roles' or 'user_column'", at));
            }
            if s.roles.iter().any(|r| r.contains('|')) {
                out.push(format!("{}.roles: a role name cannot contain '|'", at));
            }
            if let Some(c) = &s.user_column
                && !has(c)
            {
                out.push(format!("{}.user_column '{}' is not a column of this entity", at, c));
            }
            if s.min == Some(0) || (s.min.unwrap_or(1) > 1 && s.roles.is_empty()) {
                out.push(format!("{}.min must be at least 1, and more than 1 only with 'roles'", at));
            }
            if let Some(when) = &s.when {
                match Expr::parse(when) {
                    Err(e) => out.push(format!("{}.when '{}': {}", at, when, e)),
                    Ok(e) => {
                        for (name, list) in e.names() {
                            let name = name.strip_prefix("record.").unwrap_or(&name);
                            if list.is_some() || !has(name) {
                                out.push(format!("{}.when '{}': '{}' is not a column of this entity", at, when, name));
                            }
                        }
                    }
                }
            }
        }
    }
    out
}

// ── Tables ────────────────────────────────────────────────────────────────────

pub fn table_schemas() -> Vec<TableSchema> {
    let col = |name: &str, type_data: &str, nullable: bool| Column { name: name.into(), type_data: type_data.into(), nullable, ..Default::default() };
    let index = |name: &str, columns: &[&str], unique: bool| Index { name: name.into(), columns: columns.iter().map(|c| c.to_string()).collect(), unique };
    let table = |name: &str, columns: Vec<Column>, indexes: Vec<Index>| TableSchema {
        table: name.into(),
        primary_key: PrimaryKey { columns: vec!["id".into()] },
        columns: std::iter::once(Column { auto_increment: true, ..col("id", "bigint", false) }).chain(columns).collect(),
        indexes,
        auto_generate: true,
        ..Default::default()
    };
    vec![
        table(
            TASKS,
            vec![
                col("entity", "varchar(120)", false),
                col("record_id", "varchar(190)", false),
                col("round_no", "bigint", false),
                col("from_status", "varchar(100)", false),
                col("to_status", "varchar(100)", false),
                col("step", "varchar(120)", false),
                col("step_order", "bigint", false),
                // `|manager|finance|`, lower case
                col("roles", "varchar(500)", false),
                col("approver", "varchar(190)", true),
                col("approver_claim", "varchar(10)", false),
                col("min_count", "bigint", false),
                col("approved_count", "bigint", false),
                // waiting, pending, approved, rejected, cancelled
                col("status", "varchar(20)", false),
                col("fingerprint", "varchar(64)", false),
                col("requested_by", "varchar(190)", true),
                col("due_hours", "bigint", true),
                col("created_at", "varchar(40)", false),
                col("due_at", "varchar(40)", true),
                col("closed_at", "varchar(40)", true),
            ],
            vec![
                index("idx_flx_approvals_record", &["entity", "record_id"], false),
                index("idx_flx_approvals_status", &["status", "id"], false),
            ],
        ),
        table(
            DECISIONS,
            vec![
                col("approval_id", "bigint", false),
                col("entity", "varchar(120)", false),
                col("record_id", "varchar(190)", false),
                col("round_no", "bigint", false),
                col("decision", "varchar(20)", false),
                col("actor_id", "varchar(190)", false),
                col("actor_name", "varchar(190)", true),
                col("on_behalf_of", "varchar(190)", true),
                col("note", "text", true),
                col("decided_at", "varchar(40)", false),
            ],
            vec![
                index("uq_flx_approval_decisions", &["approval_id", "actor_id"], true),
                index("idx_flx_approval_decisions_record", &["entity", "record_id"], false),
            ],
        ),
        table(
            DELEGATES,
            vec![
                col("user_id", "varchar(190)", false),
                col("user_custom", "varchar(190)", true),
                col("user_name", "varchar(190)", true),
                col("roles", "text", false),
                col("delegate_id", "varchar(190)", false),
                col("valid_from", "varchar(40)", false),
                col("valid_until", "varchar(40)", false),
                col("created_at", "varchar(40)", false),
                col("revoked_at", "varchar(40)", true),
            ],
            vec![index("idx_flx_approval_delegates", &["delegate_id"], false)],
        ),
    ]
}

fn stamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn text(row: &Record, key: &str) -> String {
    match row.get(key) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => String::new(),
        Some(v) => v.to_string(),
    }
}

fn int(row: &Record, key: &str) -> i64 {
    match row.get(key) {
        Some(Value::String(s)) => s.parse().unwrap_or(0),
        Some(v) => v.as_i64().unwrap_or(0),
        None => 0,
    }
}

fn eq(col: &str, v: &str) -> Filter {
    Filter::Eq(col.into(), Val::Str(v.into()))
}

fn rows(values: Vec<Value>) -> Vec<Record> {
    values.into_iter().filter_map(|v| if let Value::Object(m) = v { Some(m) } else { None }).collect()
}

fn db(e: anyhow::Error) -> String {
    format!("Error executing database statement: {}", e)
}

// ── Opening and closing tasks ─────────────────────────────────────────────────

/// Hash of the record and its lines, without the stamps every save changes.
async fn fingerprint(state: &AppState, tx: &mut (dyn TxStore + '_), schema: &TableSchema, record: &Record, ignore: &[String]) -> Result<String, String> {
    use sha2::{Digest, Sha256};
    const STAMPS: &[&str] = &["updated_at", "updated_by_id", "version"];
    let mut hash = Sha256::new();
    let mut add = |row: &Record| {
        let sorted: std::collections::BTreeMap<&String, &Value> =
            row.iter().filter(|(k, _)| !STAMPS.contains(&k.to_ascii_lowercase().as_str()) && !ignore.contains(k)).collect();
        hash.update(serde_json::to_vec(&sorted).unwrap_or_default());
        hash.update([0]);
    };
    add(record);
    for detail in schema.details.iter().filter(|d| !ignore.contains(&d.field)) {
        let key = record.get(detail.parent_key_column.as_deref().filter(|s| !s.is_empty()).unwrap_or("id")).unwrap_or(&Value::Null);
        let child = crate::registry::route_of_table(&detail.target_table).map(|(_, c)| c);
        let columns = child.as_ref().map_or(&[][..], |c| c.columns.as_slice());
        let active = if columns.iter().any(|c| c.name == "deleted_at") { " AND deleted_at IS NULL" } else { "" };
        let order = child.as_ref().map(|c| c.primary_key.columns.join(", ")).filter(|c| !c.is_empty()).map_or(String::new(), |c| format!(" ORDER BY {}", c));
        let type_data = columns.iter().find(|c| c.name == detail.foreign_key_column).map_or("", |c| c.type_data.as_str());
        let sql = format!("SELECT * FROM {} WHERE {} = ?{}{}", detail.target_table, detail.foreign_key_column, active, order);
        let sql = crate::database::state::rehydrate_placeholders(&sql, state.db_type.as_str());
        let lines = tx.raw_sql(&sql, vec![dbparam_from_value_and_type(key, type_data)]).await.map_err(db)?;
        rows(lines).iter().for_each(&mut add);
    }
    Ok(hash.finalize().iter().map(|b| format!("{:02x}", b)).collect())
}

async fn locked_record(state: &AppState, tx: &mut (dyn TxStore + '_), schema: &TableSchema, id: &str) -> Result<Option<Record>, String> {
    let (where_sql, params) = pk_where_clause(schema, id);
    let sql = select_for_update_sql(&schema.table, &where_sql, state.db_type.as_str());
    let found = tx.raw_sql(&sql, params).await.map_err(|e| format!("Error reading current record: {}", e))?;
    Ok(rows(found).into_iter().next().filter(|r| r.get("deleted_at").is_none_or(Value::is_null)))
}

fn of_record(route: &str, id: &str) -> Vec<Filter> {
    vec![eq("entity", route), eq("record_id", id)]
}

fn open_states() -> Filter {
    Filter::In("status".into(), vec![Val::Str("waiting".into()), Val::Str("pending".into())])
}

async fn close(tx: &mut (dyn TxStore + '_), filter: Filter, status: &str) -> Result<(), String> {
    tx.update(TASKS, Some(filter), json!({ "status": status, "closed_at": stamp(Utc::now()) })).await.map(|_| ()).map_err(db)
}

/// Close the open tasks of a deleted record.
pub async fn cancel(tx: &mut (dyn TxStore + '_), schema: &TableSchema, route: &str, id: &str) -> Result<(), String> {
    if !is_used(schema) {
        return Ok(());
    }
    let mut filter = of_record(route, id);
    filter.push(open_states());
    close(tx, Filter::And(filter), "cancelled").await
}

/// Bring the tasks of a record in line with its stored state: open them when it waits for an
/// approval, start again when its content changed, cancel them when it moved on.
pub async fn sync(
    state: &AppState,
    tx: &mut (dyn TxStore + '_),
    schema: &TableSchema,
    route: &str,
    id: &str,
    requested_by: Option<&str>,
) -> Result<(), String> {
    let Some(sm) = schema.state_machine.as_ref().filter(|_| is_used(schema)) else { return Ok(()) };
    let record = locked_record(state, tx, schema, id).await?.unwrap_or_default();
    let status = text(&record, &sm.field);
    let mut filter = of_record(route, id);
    filter.push(open_states());
    let open = rows(tx.query(&Query::from(TASKS).select(["*"]).r#where(Filter::And(filter.clone()))).await.map_err(db)?);

    let Some((rule, approval)) = approval_from(sm, &status) else {
        return if open.is_empty() { Ok(()) } else { close(tx, Filter::And(filter), "cancelled").await };
    };
    let print = fingerprint(state, tx, schema, &record, &approval.ignore_columns).await?;
    let same = |t: &Record| text(t, "fingerprint") == print && text(t, "to_status").eq_ignore_ascii_case(&rule.to);
    if !open.is_empty() {
        if open.iter().all(same) {
            return Ok(());
        }
        close(tx, Filter::And(filter), "cancelled").await?;
    }
    let steps = applicable(approval, &record);
    let Some(first) = steps.iter().map(|(order, _)| *order).min() else { return Ok(()) };

    let last = Query::from(TASKS).select(["round_no"]).r#where(Filter::And(of_record(route, id))).order_by("id", false).limit(1);
    let round = rows(tx.query(&last).await.map_err(db)?).first().map_or(0, |r| int(r, "round_no")) + 1;
    let claim = rule.actor_claim.as_deref().or(sm.actor_claim.as_deref()).unwrap_or("id").trim().to_ascii_lowercase();
    let now = Utc::now();
    for (order, step) in steps {
        let approver = step.user_column.as_deref().map(|c| text(&record, c).trim().to_string()).filter(|s| !s.is_empty());
        if approver.is_none() && step.roles.is_empty() {
            return Err(format!(
                "{}approval step '{}' has no approver: fill '{}' first",
                BAD_REQUEST_PREFIX, step.name, step.user_column.as_deref().unwrap_or("")
            ));
        }
        let pending = order == first;
        let due = step.due_hours.filter(|_| pending).map(|h| stamp(now + Duration::hours(h.into())));
        let mut task = json!({
            "entity": route,
            "record_id": id,
            "round_no": round,
            "from_status": status,
            "to_status": rule.to,
            "step": step.name,
            "step_order": order,
            "roles": format!("|{}|", step.roles.iter().map(|r| r.trim().to_lowercase()).collect::<Vec<_>>().join("|")),
            "approver_claim": claim,
            "min_count": step.min.unwrap_or(1),
            "approved_count": 0,
            "status": if pending { "pending" } else { "waiting" },
            "fingerprint": print,
            "created_at": stamp(now),
        });
        // NULLs are left out: a driver cannot tell their type.
        let optional = [
            ("approver", approver.map(Value::from)),
            ("requested_by", requested_by.filter(|s| !s.is_empty()).map(Value::from)),
            ("due_hours", step.due_hours.map(Value::from)),
            ("due_at", due.map(Value::from)),
        ];
        for (key, value) in optional {
            if let Some(value) = value {
                task[key] = value;
            }
        }
        tx.insert(TASKS, task.clone()).await.map_err(db)?;
        if pending {
            announce(tx, schema, route, id, requested_by, &record, task).await?;
        }
    }
    Ok(())
}

/// Webhook `on_approval`: somebody has to answer a task.
async fn announce(tx: &mut (dyn TxStore + '_), schema: &TableSchema, route: &str, id: &str, actor: Option<&str>, record: &Record, task: Value) -> Result<(), String> {
    if crate::nocode::outbox::matching(schema, "on_approval").is_empty() {
        return Ok(());
    }
    let mut payload = record.clone();
    payload.insert("approval".into(), task);
    crate::nocode::outbox::enqueue_in_tx(tx, schema, route, "on_approval", id, actor, &payload, None)
        .await
        .map(|_| ())
        .map_err(|e| format!("Error queueing webhook: {}", e))
}

// ── People ────────────────────────────────────────────────────────────────────

/// Somebody whose tasks the caller may answer: the caller, or a person who delegated to them.
#[derive(Debug, Clone)]
struct Person {
    id: String,
    cs: String,
    rl: String,
    delegated: bool,
}

impl Person {
    fn of(claims: &Claims) -> Person {
        Person { id: claims.id.clone(), cs: claims.cs.clone(), rl: claims.rl.clone(), delegated: false }
    }

    fn roles(&self) -> Vec<String> {
        let c = Claims { rl: self.rl.clone(), ..Default::default() };
        c.role_names_csv().split(',').filter(|r| !r.is_empty()).map(str::to_lowercase).collect()
    }

    fn may_answer(&self, task: &Record) -> bool {
        let own = if text(task, "approver_claim") == "cs" { &self.cs } else { &self.id };
        let approver = text(task, "approver");
        (!approver.is_empty() && approver == own.trim())
            || text(task, "roles").split('|').filter(|r| !r.is_empty()).any(|r| r == "*" || self.roles().iter().any(|own| own == r))
    }

    fn caller(&self) -> TransitionCaller<'_> {
        TransitionCaller {
            role: Some(&self.rl),
            id: Some(self.id.as_str()).filter(|s| !s.is_empty()),
            cs: Some(self.cs.as_str()).filter(|s| !s.is_empty()),
            ..Default::default()
        }
    }
}

async fn people(state: &AppState, claims: &Claims) -> Result<Vec<Person>, String> {
    let mut out = vec![Person::of(claims)];
    if claims.id.is_empty() {
        return Ok(out);
    }
    let now = stamp(Utc::now());
    let q = Query::from(DELEGATES).select(["*"]).r#where(Filter::And(vec![
        eq("delegate_id", &claims.id),
        Filter::IsNull("revoked_at".into()),
        Filter::Lte("valid_from".into(), Val::Str(now.clone())),
        Filter::Gte("valid_until".into(), Val::Str(now)),
    ]));
    for d in rows(state.store.query(&q).await.map_err(db)?) {
        out.push(Person { id: text(&d, "user_id"), cs: text(&d, "user_custom"), rl: text(&d, "roles"), delegated: true });
    }
    Ok(out)
}

// ── Answering ─────────────────────────────────────────────────────────────────

fn api(status: StatusCode, code: &'static str, message: impl Into<String>) -> ApiError {
    ApiError { status, code, message: message.into(), detail: None }
}

fn fail(e: String) -> ApiError {
    ApiError::from_message(&e)
}

fn no_task() -> ApiError {
    api(StatusCode::NOT_FOUND, "not_found", "Task not found")
}

/// The record as `route` shows it to the caller, `None` when it is outside its rows.
async fn visible(state: &AppState, claims: Option<&Claims>, route: &str, schema: &TableSchema, id: &str) -> Result<Option<Record>, String> {
    let Some(pk) = crate::nocode::repositories::data_read_repo::pk_read_filter(schema, id)? else { return Ok(None) };
    let mut q = Query::from(schema.table.clone()).select(["*"]).r#where(pk).limit(1);
    if let Some(scope) = read_scope(route, schema, claims) {
        scope.restrict(schema, &mut q);
    }
    let found = state.store.query(&q).await.map_err(db)?;
    Ok(rows(found).into_iter().next().filter(|r| r.get("deleted_at").is_none_or(Value::is_null)))
}

fn read_scope(route: &str, schema: &TableSchema, claims: Option<&Claims>) -> Option<crate::nocode::row_scope::Scope> {
    crate::nocode::row_scope::Scope::of(schema, claims, &[(&format!("/{}", route), "GET")])
}

/// Columns of `get.columns` the caller may read; encrypted ones never.
fn summary(schema: &TableSchema, allowed: Option<&Vec<String>>, record: &Record) -> Value {
    let listed: Vec<&str> = schema.get.columns.iter().map(|c| c.rsplit('.').next().unwrap_or(c)).collect();
    let shown = record.iter().filter(|(k, _)| {
        (listed.is_empty() || listed.contains(&"*") || listed.contains(&k.as_str()))
            && !schema.columns.iter().any(|c| c.name == **k && c.encrypt)
    });
    let mut out = Value::Object(shown.map(|(k, v)| (k.clone(), v.clone())).collect());
    if let Some(allowed) = allowed {
        crate::auth::retain_fields_on(allowed, &mut out);
    }
    out
}

/// Has one of `ids` answered in this round already?
fn answered(decisions: &[Record], ids: &[&str]) -> bool {
    decisions.iter().any(|d| ids.iter().any(|id| text(d, "actor_id") == *id || text(d, "on_behalf_of") == *id))
}

/// First of `people` who may answer `task` on `record`, or the reason why nobody can.
fn answering<'p>(
    people: &'p [Person],
    task: &Record,
    schema: &TableSchema,
    record: &Record,
    decisions: &[Record],
) -> Result<&'p Person, String> {
    let sm = schema.state_machine.as_ref().ok_or("Forbidden: this entity has no state machine")?;
    let (rule, approval) = approval_from(sm, &text(record, &sm.field)).ok_or("Forbidden: the record is not waiting for an approval")?;
    let me = people.first().ok_or("Forbidden: no caller")?;
    let mut why = format!("{}this task is for another approver", FORBIDDEN_PREFIX);
    for person in people.iter().filter(|p| p.may_answer(task)) {
        // Separation of duties holds for the person who clicks and for the one they stand in for.
        if let Err(e) = check_not_same_as(sm, rule, &person.caller(), record).and_then(|()| check_not_same_as(sm, rule, &me.caller(), record)) {
            why = e;
            continue;
        }
        let same_step: Vec<Record> = decisions.iter().filter(|d| int(d, "approval_id") == int(task, "id")).cloned().collect();
        let earlier = if approval.allow_same_person { &same_step[..] } else { decisions };
        if answered(earlier, &[&me.id, &person.id]) {
            why = format!("{}you, or the person you stand in for, already answered in this approval", FORBIDDEN_PREFIX);
            continue;
        }
        return Ok(person);
    }
    Err(why)
}

fn decisions_query(task: &Record) -> Query {
    let mut filter = of_record(&text(task, "entity"), &text(task, "record_id"));
    filter.push(Filter::Eq("round_no".into(), Val::I64(int(task, "round_no"))));
    Query::from(DECISIONS).select(["*"]).r#where(Filter::And(filter))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Answer {
    pub decision: String,
    #[serde(default)]
    pub note: Option<String>,
}

/// Request data of an answer.
pub struct AnswerContext<'a> {
    pub claims: &'a Claims,
    pub auth_token: Option<&'a str>,
    pub reason: Option<&'a str>,
    pub request_id: Option<&'a str>,
    pub signature: SignatureHeader<'a>,
}

/// `POST /tasks/{id}`. Returns what happened to the record.
pub async fn answer(state: &AppState, task_id: i64, answer: &Answer, ctx: &AnswerContext<'_>) -> Result<Value, ApiError> {
    let approve = match answer.decision.trim().to_ascii_lowercase().as_str() {
        "approve" | "approved" => true,
        "reject" | "rejected" => false,
        other => return Err(api(StatusCode::BAD_REQUEST, "validation_failed", format!("decision '{}' must be approve or reject", other))),
    };
    let note = answer.note.as_deref().map(str::trim).filter(|s| !s.is_empty()).or(ctx.reason);
    if !approve && note.is_none() {
        return Err(api(StatusCode::BAD_REQUEST, "validation_failed", "A rejection needs a note"));
    }
    let by_id = Query::from(TASKS).select(["*"]).r#where(Filter::Eq("id".into(), Val::I64(task_id))).limit(1);
    let task = rows(state.store.query(&by_id).await.map_err(|e| fail(db(e)))?).into_iter().next().ok_or_else(no_task)?;
    let (route, id) = (text(&task, "entity"), text(&task, "record_id"));
    let schema = crate::registry::schema(&route).ok_or_else(no_task)?;
    crate::auth::check_read_access(ctx.claims, &route).map_err(|_| no_task())?;
    let people = people(state, ctx.claims).await.map_err(fail)?;

    let mut tx = state.store.begin_tx().await.map_err(|e| fail(format!("Error starting transaction: {}", e)))?;
    let done = answer_in_tx(state, &mut *tx, &schema, &route, &id, &by_id, approve, note, &people, ctx).await;
    match done {
        Ok(done) => {
            tx.commit().await.map_err(|e| fail(format!("Error committing transaction: {}", e)))?;
            if let Some((jti, exp)) = &done.signature {
                crate::auth::revoke_jti(jti, *exp);
            }
            if done.moved {
                let mut touched = done.touched;
                touched.push(route.clone());
                touched.extend(schema.details.iter().map(|d| d.target_table.clone()).filter(|t| !t.is_empty()));
                crate::database::state::invalidate_routes(state, &touched).await;
            }
            match done.restarted {
                true => Err(api(StatusCode::CONFLICT, "document_changed", "The record changed after this task was opened. The approval started again; review the record and answer the new task")),
                false => Ok(json!({ "id": task_id, "entity": route, "record_id": id, "task_status": done.task_status, "record_status": done.record_status })),
            }
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

#[derive(Default)]
struct Done {
    task_status: &'static str,
    record_status: String,
    moved: bool,
    restarted: bool,
    touched: Vec<String>,
    signature: Option<(String, i64)>,
}

#[allow(clippy::too_many_arguments)]
async fn answer_in_tx(
    state: &AppState,
    tx: &mut (dyn TxStore + '_),
    schema: &Arc<TableSchema>,
    route: &str,
    id: &str,
    by_id: &Query,
    approve: bool,
    note: Option<&str>,
    people: &[Person],
    ctx: &AnswerContext<'_>,
) -> Result<Done, ApiError> {
    // The record lock orders concurrent answers; the task is read again under it.
    let record = locked_record(state, tx, schema, id).await.map_err(fail)?.ok_or_else(no_task)?;
    if read_scope(route, schema, Some(ctx.claims)).is_some_and(|s| !s.allows(&record)) {
        return Err(no_task());
    }
    let task = rows(tx.query(by_id).await.map_err(|e| fail(db(e)))?).into_iter().next().ok_or_else(no_task)?;
    let decisions = rows(tx.query(&decisions_query(&task)).await.map_err(|e| fail(db(e)))?);
    if text(&task, "status") != "pending" {
        return Err(api(StatusCode::CONFLICT, "task_closed", format!("This task is '{}' and takes no answer", text(&task, "status"))));
    }
    let sm = schema.state_machine.as_ref().ok_or_else(no_task)?;
    let status = text(&record, &sm.field);
    let found = approval_from(sm, &status);
    let current = match found {
        Some((_, a)) => fingerprint(state, tx, schema, &record, &a.ignore_columns).await.map_err(fail)? == text(&task, "fingerprint"),
        None => false,
    };
    let (true, Some((rule, approval))) = (current, found) else {
        sync(state, tx, schema, route, id, Some(&ctx.claims.id)).await.map_err(fail)?;
        return Ok(Done { restarted: true, ..Default::default() });
    };
    let person = answering(people, &task, schema, &record, &decisions).map_err(fail)?;
    let to = if approve { rule.to.as_str() } else { approval.reject_to.as_str() };
    let caller = TransitionCaller {
        role: Some(&ctx.claims.rl),
        id: Some(ctx.claims.id.as_str()).filter(|s| !s.is_empty()),
        cs: Some(ctx.claims.cs.as_str()).filter(|s| !s.is_empty()),
        signature: ctx.signature,
        reason: note,
        approved: true,
    };
    // Every approver meets the demands of the transition (signature, required columns).
    let patch = Map::from_iter([(sm.field.clone(), Value::from(to))]);
    let outcome = check_transition_guards_detailed(schema, &record, &patch, caller).map_err(fail)?;

    let task_id = int(&task, "id");
    let now = stamp(Utc::now());
    let mut decision = json!({
        "approval_id": task_id,
        "entity": route,
        "record_id": id,
        "round_no": int(&task, "round_no"),
        "decision": if approve { "approved" } else { "rejected" },
        "actor_id": ctx.claims.id,
        "decided_at": now,
    });
    let optional = [
        ("actor_name", Some(ctx.claims.nm.as_str()).filter(|s| !s.is_empty())),
        ("on_behalf_of", person.delegated.then_some(person.id.as_str())),
        ("note", note),
    ];
    for (key, value) in optional {
        if let Some(value) = value {
            decision[key] = value.into();
        }
    }
    tx.insert(DECISIONS, decision).await.map_err(|e| fail(db(e)))?;

    let count = int(&task, "approved_count") + i64::from(approve);
    let complete = !approve || count >= int(&task, "min_count");
    let task_status = match (approve, complete) {
        (false, _) => "rejected",
        (true, true) => "approved",
        (true, false) => "pending",
    };
    let mut change = json!({ "approved_count": count, "status": task_status });
    if complete {
        change["closed_at"] = now.into();
    }
    tx.update(TASKS, Some(Filter::Eq("id".into(), Val::I64(task_id))), change).await.map_err(|e| fail(db(e)))?;

    let mut done = Done { task_status, record_status: status.clone(), ..Default::default() };
    if approve {
        let mut filter = of_record(route, id);
        filter.push(open_states());
        let rest = rows(tx.query(&Query::from(TASKS).select(["*"]).r#where(Filter::And(filter))).await.map_err(|e| fail(db(e)))?);
        if !rest.is_empty() {
            if !rest.iter().any(|t| text(t, "status") == "pending") {
                open_next(tx, schema, route, id, &ctx.claims.id, &record, rest).await.map_err(fail)?;
            }
            // The signature of an earlier step is used up and recorded here, that of the last one
            // by the update itself.
            if let Some(sig) = &outcome.applied_signature {
                check_signature_scope(sig, route, id).map_err(fail)?;
                consume_signature(state, tx, sig).await.map_err(fail)?;
                crate::nocode::audit_trail::record_signature_in_tx(
                    tx, schema, route, id, &sig.field, &sig.old_status, &format!("{} ({})", sig.new_status, text(&task, "step")),
                    &sig.meaning, &sig.actor_id, sig.actor_custom.as_deref(), note, ctx.request_id, &stamp(Utc::now()),
                )
                .await
                .map_err(|e| fail(format!("Error recording signature audit trail: {}", e)))?;
                done.signature = Some((sig.jti.clone(), sig.exp));
            }
            return Ok(done);
        }
    }

    use crate::nocode::services::data_update_service::{RouteUpdate, update_route_in_tx};
    // The answer changes the status and nothing else, whatever `put.columns` lists or requires.
    let mut only_status = schema.as_ref().clone();
    only_status.put.columns = vec![sm.field.clone()];
    let update = RouteUpdate {
        route,
        id,
        as_caller: false,
        decision: Some(caller),
        actor_id: Some(&ctx.claims.id),
        claims: Some(ctx.claims),
        auth_token: ctx.auth_token,
        audit_ctx: AuditContext {
            action: if approve { "APPROVE" } else { "REJECT" },
            actor_id: &ctx.claims.id,
            actor_custom: Some(ctx.claims.cs.as_str()).filter(|s| !s.is_empty()),
            reason: note,
            request_id: ctx.request_id,
        },
        depth: 0,
    };
    let moved = update_route_in_tx(state, tx, &only_status, Value::Object(patch), update).await.map_err(fail)?;
    done.moved = true;
    done.record_status = text(&moved.data, &sm.field);
    done.touched = moved.touched_routes;
    done.signature = moved.signature;
    Ok(done)
}

/// Start the steps that come next.
async fn open_next(tx: &mut (dyn TxStore + '_), schema: &TableSchema, route: &str, id: &str, actor: &str, record: &Record, waiting: Vec<Record>) -> Result<(), String> {
    let next = waiting.iter().map(|t| int(t, "step_order")).min().unwrap_or(0);
    for mut task in waiting.into_iter().filter(|t| int(t, "step_order") == next) {
        let mut change = json!({ "status": "pending" });
        let hours = int(&task, "due_hours");
        if hours > 0 {
            change["due_at"] = stamp(Utc::now() + Duration::hours(hours)).into();
        }
        tx.update(TASKS, Some(Filter::Eq("id".into(), Val::I64(int(&task, "id")))), change.clone()).await.map_err(db)?;
        if let Value::Object(change) = change {
            task.extend(change);
        }
        announce(tx, schema, route, id, Some(actor), record, Value::Object(task)).await?;
    }
    Ok(())
}

// ── Reading ───────────────────────────────────────────────────────────────────

fn describe(task: &Record) -> Record {
    let mut out = Record::new();
    for key in ["id", "entity", "record_id", "step", "from_status", "to_status", "status", "min_count", "approved_count", "requested_by", "created_at", "due_at", "closed_at"] {
        out.insert(key.into(), task.get(key).cloned().unwrap_or(Value::Null));
    }
    let due = text(task, "due_at");
    out.insert("overdue".into(), (text(task, "status") == "pending" && !due.is_empty() && due < stamp(Utc::now())).into());
    out
}

/// `GET /tasks`: open tasks the caller can answer, oldest first, with their record. The second
/// value is the `after` of the next page.
pub async fn inbox(state: &AppState, claims: &Claims, entity: Option<&str>, after: i64, limit: usize) -> Result<(Vec<Value>, Option<i64>), ApiError> {
    const CHUNK: usize = 100;
    /// Tasks looked at per request; a page may be short, but `next` continues.
    const MAX_SCAN: usize = 1000;
    let people = people(state, claims).await.map_err(fail)?;
    let mut mine: Vec<Filter> = Vec::new();
    for p in &people {
        mine.extend([&p.id, &p.cs].into_iter().filter(|v| !v.trim().is_empty()).map(|v| eq("approver", v.trim())));
        mine.extend(p.roles().iter().map(|r| Filter::Like("roles".into(), format!("%|{}|%", r))));
    }
    mine.push(Filter::Like("roles".into(), "%|*|%".into()));

    let mut found = Vec::new();
    let (mut cursor, mut scanned) = (after, 0);
    loop {
        let mut filter = vec![eq("status", "pending"), Filter::Gt("id".into(), Val::I64(cursor)), Filter::Or(mine.clone())];
        filter.extend(entity.map(|e| eq("entity", e)));
        let q = Query::from(TASKS).select(["*"]).r#where(Filter::And(filter)).order_by("id", true).limit(CHUNK as u32);
        let chunk = rows(state.store.query(&q).await.map_err(|e| fail(db(e)))?);
        let last = chunk.len() < CHUNK;
        scanned += chunk.len();
        for task in chunk {
            cursor = int(&task, "id");
            let route = text(&task, "entity");
            let Some(schema) = crate::registry::schema(&route) else { continue };
            let Ok(allowed) = crate::auth::check_read_access(claims, &route) else { continue };
            let Some(record) = visible(state, Some(claims), &route, &schema, &text(&task, "record_id")).await.map_err(fail)? else { continue };
            let decisions = rows(state.store.query(&decisions_query(&task)).await.map_err(|e| fail(db(e)))?);
            let Ok(person) = answering(&people, &task, &schema, &record, &decisions) else { continue };
            let mut entry = describe(&task);
            entry.insert("on_behalf_of".into(), if person.delegated { person.id.clone().into() } else { Value::Null });
            entry.insert("record".into(), summary(&schema, allowed.as_ref(), &record));
            found.push(Value::Object(entry));
            if found.len() >= limit {
                return Ok((found, Some(cursor)));
            }
        }
        if last {
            return Ok((found, None));
        }
        if scanned >= MAX_SCAN {
            return Ok((found, Some(cursor)));
        }
    }
}

/// Caller of a request on one record, checked like `GET /<route>/{id}`.
async fn readable(state: &AppState, claims: Option<&Claims>, route: &str, id: &str) -> Result<(Arc<TableSchema>, Record), ApiError> {
    let missing = || api(StatusCode::NOT_FOUND, "not_found", "Record not found");
    let schema = crate::registry::schema(route).ok_or_else(missing)?;
    if let Some(claims) = claims {
        crate::auth::check_read_access(claims, route).map_err(|e| fail(format!("Unauthorized: {}", e)))?;
    }
    validate_pk_path(id, schema.primary_key.columns.len().max(1)).map_err(|e| api(StatusCode::BAD_REQUEST, "bad_request", e))?;
    let record = visible(state, claims, route, &schema, id).await.map_err(fail)?.ok_or_else(missing)?;
    Ok((schema, record))
}

/// `GET /<route>/{id}/approvals`: every round with its tasks and answers, newest first.
pub async fn history(state: &AppState, claims: Option<&Claims>, route: &str, id: &str) -> Result<Vec<Value>, ApiError> {
    readable(state, claims, route, id).await?;
    let all = |table: &str| Query::from(table).select(["*"]).r#where(Filter::And(of_record(route, id))).order_by("id", true);
    let tasks = rows(state.store.query(&all(TASKS)).await.map_err(|e| fail(db(e)))?);
    let decisions = rows(state.store.query(&all(DECISIONS)).await.map_err(|e| fail(db(e)))?);
    let mut rounds: std::collections::BTreeMap<i64, Vec<Value>> = Default::default();
    for task in &tasks {
        let mut entry = describe(task);
        entry.insert("roles".into(), text(task, "roles").split('|').filter(|r| !r.is_empty()).collect());
        entry.insert("approver".into(), task.get("approver").cloned().unwrap_or(Value::Null));
        let answers = decisions.iter().filter(|d| int(d, "approval_id") == int(task, "id")).map(|d| {
            let keys = ["decision", "actor_id", "actor_name", "on_behalf_of", "note", "decided_at"];
            Value::Object(keys.into_iter().map(|k| (k.to_string(), d.get(k).cloned().unwrap_or(Value::Null))).collect())
        });
        entry.insert("answers".into(), answers.collect());
        rounds.entry(int(task, "round_no")).or_default().push(Value::Object(entry));
    }
    Ok(rounds.into_iter().rev().map(|(round, tasks)| json!({ "round": round, "tasks": tasks })).collect())
}

/// `POST /<route>/{id}/approvals`: open the tasks of a record that reached its state without the
/// API (imported data, SQL, a new configuration). Does nothing when they are open already.
pub async fn start(state: &AppState, claims: Option<&Claims>, route: &str, id: &str) -> Result<(), ApiError> {
    let (schema, _) = readable(state, claims, route, id).await?;
    if let Some(claims) = claims {
        crate::auth::check_update_access(claims, route, id, &json!({})).map_err(|e| fail(format!("Forbidden: {}", e)))?;
    }
    let mut tx = state.store.begin_tx().await.map_err(|e| fail(format!("Error starting transaction: {}", e)))?;
    match sync(state, &mut *tx, &schema, route, id, claims.map(|c| c.id.as_str())).await {
        Ok(()) => tx.commit().await.map_err(|e| fail(format!("Error committing transaction: {}", e))),
        Err(e) => {
            let _ = tx.rollback().await;
            Err(fail(e))
        }
    }
}

/// `GET /<route>/{id}/transitions`: the ways out of the current state, whether the caller may take
/// them, and what each one asks for.
pub async fn transitions(state: &AppState, claims: Option<&Claims>, route: &str, id: &str) -> Result<Value, ApiError> {
    let (schema, record) = readable(state, claims, route, id).await?;
    let Some(sm) = &schema.state_machine else {
        return Ok(json!({ "field": null, "current": null, "transitions": [] }));
    };
    let status = text(&record, &sm.field);
    let nobody = Claims::default();
    let me = Person::of(claims.unwrap_or(&nobody));
    let mut out = Vec::new();
    // As on PUT, the first matching rule of a target decides.
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for rule in &sm.transitions {
        let wildcard = |v: &Value| v == "*";
        let from_here = leaves(rule, &status) || wildcard(&rule.from) || rule.from.as_array().is_some_and(|a| a.iter().any(wildcard));
        if !from_here || rule.to.eq_ignore_ascii_case(&status) || !seen.insert(rule.to.to_ascii_lowercase()) {
            continue;
        }
        let body = Map::from_iter([(sm.field.clone(), Value::from(rule.to.clone()))]);
        let access = match claims {
            _ if !schema.put.enable_method => Err("PUT is disabled for this entity".to_string()),
            Some(c) => crate::auth::check_update_access(c, route, id, &Value::Object(body.clone())),
            None => Ok(()),
        };
        let rights = access.and_then(|()| check_transition_rights(sm, rule, &me.caller(), &record, &body, &status));
        let mut entry = json!({ "to": rule.to, "allowed": rights.is_ok() });
        if let Err(e) = rights {
            entry["reason"] = e.strip_prefix(FORBIDDEN_PREFIX).unwrap_or(&e).into();
        }
        if let Some(a) = &rule.approval {
            entry["approval"] = applicable(a, &record).iter().map(|(order, s)| json!({ "step": s.name, "order": order, "roles": s.roles })).collect();
        }
        if let Some(r) = &rule.require_reason {
            entry["require_reason"] = json!({ "column": r.column });
        }
        if let Some(s) = &rule.require_signature {
            entry["require_signature"] = json!({ "allowed_meanings": s.allowed_meanings });
        }
        let missing: Vec<&String> = rule.require_columns.iter().filter(|c| record.get(*c).is_none_or(|v| v.is_null() || v == "")).collect();
        if !missing.is_empty() {
            entry["missing_columns"] = json!(missing);
        }
        if !rule.guard.is_empty() {
            let mut after = record.clone();
            after.extend(body.clone());
            // Guards only read; the transaction is never committed.
            let mut tx = state.store.begin_tx().await.map_err(|e| fail(format!("Error starting transaction: {}", e)))?;
            let failed = crate::nocode::transition_guard::failed_messages(
                &mut *tx, state.db_type.as_str(), &schema, &rule.guard, &after, &Value::Object(body), claims,
            )
            .await;
            let _ = tx.rollback().await;
            let failed = failed.map_err(fail)?;
            if !failed.is_empty() {
                entry["blocked_by"] = json!(failed);
            }
        }
        out.push(entry);
    }
    Ok(json!({ "field": sm.field, "current": status, "transitions": out }))
}

// ── Delegation ────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewDelegate {
    pub delegate_id: Value,
    #[serde(default)]
    pub from: Option<String>,
    pub until: String,
}

/// RFC 3339, or a date: its start, or its end with `end`.
fn moment(s: &str, end: bool) -> Result<DateTime<Utc>, ApiError> {
    if let Ok(t) = DateTime::parse_from_rfc3339(s.trim()) {
        return Ok(t.with_timezone(&Utc));
    }
    let date = chrono::NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d")
        .map_err(|_| api(StatusCode::BAD_REQUEST, "validation_failed", format!("'{}' is not a date or an RFC 3339 time", s)))?;
    let time = if end { chrono::NaiveTime::from_hms_opt(23, 59, 59) } else { Some(chrono::NaiveTime::MIN) }.unwrap_or_default();
    // Dates are meant in the time zone of the server, like the schedules.
    date.and_time(time).and_local_timezone(chrono::Local).earliest().map(|t| t.with_timezone(&Utc)).ok_or_else(|| {
        api(StatusCode::BAD_REQUEST, "validation_failed", format!("'{}' does not exist in the server's time zone", s))
    })
}

pub async fn add_delegate(state: &AppState, claims: &Claims, new: &NewDelegate) -> Result<Value, ApiError> {
    let delegate = match &new.delegate_id {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    };
    let from = new.from.as_deref().map(|s| moment(s, false)).transpose()?.unwrap_or_else(Utc::now);
    let until = moment(&new.until, true)?;
    if claims.id.is_empty() || delegate.is_empty() || delegate == claims.id || until <= from || until <= Utc::now() {
        return Err(api(StatusCode::BAD_REQUEST, "validation_failed", "delegate_id must name another user, and until must lie after from and in the future"));
    }
    let mut row = json!({
        "user_id": claims.id,
        "roles": claims.rl,
        "delegate_id": delegate,
        "valid_from": stamp(from),
        "valid_until": stamp(until),
        "created_at": stamp(Utc::now()),
    });
    for (key, value) in [("user_custom", &claims.cs), ("user_name", &claims.nm)] {
        if !value.is_empty() {
            row[key] = value.as_str().into();
        }
    }
    state.store.insert(DELEGATES, row.clone()).await.map_err(|e| fail(db(e)))?;
    if let Some(row) = row.as_object_mut() {
        row.remove("roles");
    }
    Ok(row)
}

/// Delegations given and received that have not ended.
pub async fn delegates(state: &AppState, claims: &Claims) -> Result<Vec<Value>, ApiError> {
    let q = Query::from(DELEGATES)
        .select(["id", "user_id", "user_name", "delegate_id", "valid_from", "valid_until"])
        .r#where(Filter::And(vec![
            Filter::Or(vec![eq("user_id", &claims.id), eq("delegate_id", &claims.id)]),
            Filter::IsNull("revoked_at".into()),
            Filter::Gte("valid_until".into(), Val::Str(stamp(Utc::now()))),
        ]))
        .order_by("id", true);
    state.store.query(&q).await.map_err(|e| fail(db(e)))
}

/// End a delegation; its giver or an administrator may.
pub async fn revoke_delegate(state: &AppState, claims: &Claims, id: i64) -> Result<(), ApiError> {
    let mut filter = vec![Filter::Eq("id".into(), Val::I64(id)), Filter::IsNull("revoked_at".into())];
    if !crate::auth::is_admin(claims) {
        filter.push(eq("user_id", &claims.id));
    }
    let n = state.store.update(DELEGATES, Some(Filter::And(filter)), json!({ "revoked_at": stamp(Utc::now()) })).await.map_err(|e| fail(db(e)))?;
    if n == 0 { Err(api(StatusCode::NOT_FOUND, "not_found", "Delegation not found")) } else { Ok(()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema(approval: Value) -> TableSchema {
        serde_json::from_value(json!({
            "table": "po",
            "columns": [{ "name": "id", "type_data": "bigint" }, { "name": "status", "type_data": "varchar(20)" }, { "name": "total", "type_data": "decimal(18,2)" }, { "name": "head_id", "type_data": "bigint" }],
            "state_machine": { "field": "status", "transitions": [
                { "from": "SUBMITTED", "to": "APPROVED", "approval": approval },
                { "from": "SUBMITTED", "to": "DRAFT" }
            ] }
        }))
        .unwrap()
    }

    #[test]
    fn steps_follow_the_record_and_fail_closed() {
        let s = schema(json!({ "reject_to": "DRAFT", "steps": [
            { "name": "head", "user_column": "head_id" },
            { "name": "finance", "roles": ["finance"], "when": "total > 1000" },
            { "name": "broken", "roles": ["x"], "when": "date_add(total, 1, 'nope') > 1" }
        ] }));
        let approval = s.state_machine.as_ref().unwrap().transitions[0].approval.as_ref().unwrap();
        let names = |total: i64| {
            let record = json!({ "total": total });
            applicable(approval, record.as_object().unwrap()).into_iter().map(|(o, s)| (o, s.name.clone())).collect::<Vec<_>>()
        };
        assert_eq!(names(10), [(1, "head".to_string()), (3, "broken".to_string())]);
        assert_eq!(names(5000).len(), 3);
    }

    #[test]
    fn lint_names_every_problem() {
        assert_eq!(lint(&schema(json!({ "reject_to": "DRAFT", "steps": [{ "name": "a", "roles": ["m"], "when": "total > 5" }] }))), Vec::<String>::new());
        let found = lint(&schema(json!({ "reject_to": "GONE", "steps": [
            { "name": "", "user_column": "nope" }, { "name": "b" }, { "name": "c", "roles": ["m"], "when": "count(items) > 1", "min": 0 }
        ] })))
        .join("\n");
        for part in ["reject_to 'GONE'", "steps[0].name is empty", "user_column 'nope'", "steps[1] needs 'roles'", "steps[2].min", "steps[2].when"] {
            assert!(found.contains(part), "{part} missing in\n{found}");
        }
    }

    #[test]
    fn tasks_match_roles_and_named_people() {
        let p = Person { id: "7".into(), cs: "NIP1".into(), rl: "Manager/127, staff/1".into(), delegated: false };
        let task = |v: Value| v.as_object().cloned().unwrap();
        assert!(p.may_answer(&task(json!({ "roles": "|manager|", "approver_claim": "id" }))));
        assert!(!p.may_answer(&task(json!({ "roles": "|man|", "approver_claim": "id", "approver": "8" }))));
        assert!(p.may_answer(&task(json!({ "roles": "||", "approver_claim": "cs", "approver": "NIP1" }))));
        assert!(!p.may_answer(&task(json!({ "roles": "||", "approver_claim": "id", "approver": "NIP1" }))));
    }
}

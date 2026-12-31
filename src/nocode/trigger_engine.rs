//! Declarative Action Trigger Engine for `flx-nocode-api`.
//!
//! Executes automated cascading multi-table workflows (such as ERP Sales Order fulfillment,
//! stock deductions, AR invoice creation, and GL auto-posting) within the SAME atomic database
//! transaction scope (`TxStore`).
//!
//! If any action or validation fails (e.g. insufficient inventory), the error bubbles up
//! and causes the entire transaction to rollback (`tx.rollback()`).

use std::collections::HashMap;
use chrono::Duration;
use rust_decimal::Decimal;
use serde_json::{Map, Value};

use crate::database::state::DbParam;
use crate::log::log_output;
use crate::model::{DbType, TableSchema, TriggerAction, TriggerCondition};
use crate::storage::traits::TxStore;

/// Context data available during trigger execution.
#[allow(dead_code)]
#[derive(Clone)]
pub struct TriggerContext<'a> {
    pub parent_table: &'a str,
    pub parent_pk: &'a str,
    pub old_record: &'a Map<String, Value>,
    pub new_record: &'a Map<String, Value>,
    pub request_body: &'a Value,
    pub actor_id: Option<&'a str>,
    pub claims: Option<&'a crate::auth::Claims>,
    /// Needed by `create_via_route`; `None` disables that action.
    pub env: Option<&'a RouteEnv<'a>>,
}

/// Deepest allowed chain of `create_via_route` actions (A creates B, B's trigger creates C, ...).
const MAX_ROUTE_DEPTH: usize = 5;

/// What `create_via_route` needs beyond the record itself, plus the effects its caller must apply.
pub struct RouteEnv<'a> {
    state: &'a crate::AppState,
    parent_schema: &'a TableSchema,
    auth_token: Option<&'a str>,
    depth: usize,
    /// Lines as they were before the write, see [`snapshot_lines`].
    lines: LineSnapshot,
    /// The record is being deleted: every loop runs over `lines`.
    deleting: bool,
    effects: std::sync::Mutex<TriggerEffects>,
}

/// Rows of a line table before the write, by `(table, foreign key column)`.
pub type LineSnapshot = HashMap<(String, String), Vec<Value>>;

/// Side effects of a trigger run that the request which fired it has to finish.
#[derive(Debug, Default)]
pub struct TriggerEffects {
    /// Columns already written to the parent row by `then_set_parent` (merge into response / webhook).
    pub parent_patch: Map<String, Value>,
    /// Routes that received new records (invalidate their cache after commit).
    pub touched_routes: Vec<String>,
}

impl<'a> RouteEnv<'a> {
    pub fn new(
        state: &'a crate::AppState,
        parent_schema: &'a TableSchema,
        auth_token: Option<&'a str>,
        depth: usize,
    ) -> Self {
        Self { state, parent_schema, auth_token, depth, lines: Default::default(), deleting: false, effects: Default::default() }
    }

    /// Lines read by [`snapshot_lines`] before the write.
    pub fn with_lines(mut self, lines: LineSnapshot, deleting: bool) -> Self {
        self.lines = lines;
        self.deleting = deleting;
        self
    }

    fn effects(&self) -> std::sync::MutexGuard<'_, TriggerEffects> {
        self.effects.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn into_effects(self) -> TriggerEffects {
        self.effects.into_inner().unwrap_or_else(|e| e.into_inner())
    }
}

/// Prefix `err` with `context`, keeping what kind of refusal it is in front, so it still maps to
/// the same status. A record that a step needs and does not find is a bad request here: the record
/// in the URL exists.
pub fn wrap_error(context: &str, err: &str) -> String {
    use crate::nocode::repositories::data_update_repo::{BAD_REQUEST_PREFIX, CONFLICT_PREFIX, FORBIDDEN_PREFIX, NOT_FOUND_PREFIX};
    for prefix in [FORBIDDEN_PREFIX, BAD_REQUEST_PREFIX, CONFLICT_PREFIX] {
        if let Some(rest) = err.strip_prefix(prefix) {
            return format!("{}{}: {}", prefix, context, rest);
        }
    }
    match err.starts_with(NOT_FOUND_PREFIX) {
        true => format!("{}{}: {}", BAD_REQUEST_PREFIX, context, err),
        false => format!("{}: {}", context, err),
    }
}

/// `{parent.<path>}`: value written back by `then_set_parent`, else new record, else old record.
fn resolve_parent(ctx: &TriggerContext, path: &str) -> Option<Value> {
    if let Some(env) = ctx.env
        && let Some(v) = env.effects().parent_patch.get(path)
    {
        return Some(v.clone());
    }
    resolve_nested_json(&Value::Object(ctx.new_record.clone()), path)
        .or_else(|| resolve_nested_json(&Value::Object(ctx.old_record.clone()), path))
}

/// Check whether a trigger condition is met based on old and new record states.
pub fn evaluate_condition(
    cond_opt: &Option<TriggerCondition>,
    event_name: &str,
    old_record: &Map<String, Value>,
    new_record: &Map<String, Value>,
) -> bool {
    let Some(cond) = cond_opt else {
        // No condition declared: runs for any event matching the event_name
        return true;
    };

    // If target field is specified
    if !cond.field.is_empty() {
        let old_val = old_record.get(&cond.field);
        let new_val = new_record.get(&cond.field);

        // For update / status_change events, if the field didn't change at all, do NOT trigger.
        if (event_name.contains("update") || event_name.contains("status"))
            && same_value(old_val, new_val) && !old_record.is_empty() {
                return false;
            }

        // Check `from` constraint if specified
        if let Some(from_rule) = &cond.from {
            let matches_from = match from_rule {
                Value::Array(arr) => arr.iter().any(|v| value_matches(v, old_val)),
                single => value_matches(single, old_val),
            };
            if !matches_from {
                return false;
            }
        }

        // Check `to` constraint if specified
        if let Some(to_rule) = &cond.to {
            let matches_to = match to_rule {
                Value::Array(arr) => arr.iter().any(|v| value_matches(v, new_val)),
                single => value_matches(single, new_val),
            };
            if !matches_to {
                return false;
            }
        }
    }

    true
}

/// Is a field unchanged, by the same rules `from` and `to` are compared with? `shipped` over
/// `SHIPPED` must not fire the trigger of SHIPPED again.
fn same_value(old: Option<&Value>, new: Option<&Value>) -> bool {
    old == new || old.is_some_and(|o| value_matches(o, new))
}

/// Flexible value comparison (handles string vs number, case-insensitive strings).
pub fn value_matches(expected: &Value, actual_opt: Option<&Value>) -> bool {
    let Some(actual) = actual_opt else {
        return expected.is_null();
    };

    match (expected, actual) {
        (Value::String(s1), Value::String(s2)) => {
            s1.trim().eq_ignore_ascii_case(s2.trim())
        }
        (Value::Number(n1), Value::Number(n2)) => n1 == n2,
        (Value::String(s), Value::Number(n)) => s.trim() == n.to_string(),
        (Value::Number(n), Value::String(s)) => s.trim() == n.to_string(),
        (Value::Bool(b1), Value::Bool(b2)) => b1 == b2,
        // SQLite, MySQL and MSSQL return boolean columns as 0/1.
        (Value::Bool(b), Value::Number(n)) | (Value::Number(n), Value::Bool(b)) => {
            n.as_f64() == Some(f64::from(u8::from(*b)))
        }
        (Value::Null, Value::Null) => true,
        _ => expected == actual,
    }
}

/// Is this action a loop over the lines?
fn is_line_loop(action: &TriggerAction) -> bool {
    matches!(action.action_type.to_ascii_lowercase().as_str(), "iterate_detail" | "loop_detail" | "for_each_detail")
}

/// Does the loop ask for the lines as they were before the update (`"lines": "old"`)?
fn wants_old_lines(action: &TriggerAction) -> bool {
    action.lines.as_deref().is_some_and(|l| l.trim().eq_ignore_ascii_case("old"))
}

/// Table and foreign key column of a loop. The key may be left out when the table is one of the
/// record's `details[]`.
fn line_source(action: &TriggerAction, parent: Option<&TableSchema>) -> Result<(String, String), String> {
    let table = action.detail_table.as_deref().filter(|s| !s.is_empty()).unwrap_or(&action.target_table);
    if table.is_empty() {
        return Err("iterate_detail requires 'detail_table' or 'target_table'".to_string());
    }
    let declared = || {
        let detail = parent?.details.iter().find(|d| d.target_table.eq_ignore_ascii_case(table))?;
        Some(detail.foreign_key_column.as_str()).filter(|c| !c.is_empty())
    };
    let column = action.foreign_key.as_deref().filter(|s| !s.is_empty()).or_else(declared).unwrap_or("sales_order_id");
    Ok((table.to_string(), column.to_string()))
}

/// Active lines of one record.
async fn read_lines(
    db_type: &DbType,
    tx: &mut (dyn TxStore + '_),
    parent: Option<&TableSchema>,
    (table, column): (&str, &str),
    record: &Map<String, Value>,
    parent_pk: &str,
) -> Result<Vec<Value>, String> {
    let schema = crate::registry::schema_of_table(table);
    let key_type = schema.as_ref().and_then(|s| s.columns.iter().find(|c| c.name.eq_ignore_ascii_case(column))).map(|c| c.type_data.clone());
    // `details[].parent_key_column`: the lines may refer to another column than the key.
    let key = parent
        .and_then(|p| p.details.iter().find(|d| d.target_table.eq_ignore_ascii_case(table) && d.foreign_key_column.eq_ignore_ascii_case(column)))
        .and_then(|d| d.parent_key_column.as_deref())
        .filter(|c| !c.is_empty() && *c != "id")
        .and_then(|c| record.get(c))
        .map(json_val_to_str)
        .filter(|k| !k.is_empty())
        .unwrap_or_else(|| parent_pk.to_string());
    // Typed after the column: `0012` in a text column is not the number 12.
    let key = match key_type {
        Some(t) => crate::nocode::pk_utils::dbparam_from_str_and_type(&key, &t),
        None => coerce_dbparam(&key),
    };
    let active = if has_column(schema.as_ref(), "deleted_at") { " AND deleted_at IS NULL" } else { "" };
    let sql = format!("SELECT * FROM {} WHERE {} = ?{}", table, column, active);
    tx.raw_sql(&crate::database::state::rehydrate_placeholders(&sql, db_type.as_str()), vec![key])
        .await
        .map_err(|e| format!("Querying detail items from '{}' failed: {}", table, e))
}

/// Read the lines the triggers of `event` need as they were before the write: all loops of a
/// delete (the lines go with the document), and those of an update that say `"lines": "old"`.
pub async fn snapshot_lines(
    db_type: &DbType,
    tx: &mut (dyn TxStore + '_),
    schema: &TableSchema,
    record: &Map<String, Value>,
    parent_pk: &str,
    event: &str,
) -> Result<LineSnapshot, String> {
    let event = normalize_trigger_event(event);
    let mut wanted = Vec::new();
    let mut open: Vec<&TriggerAction> =
        schema.action_triggers.iter().filter(|t| event_matches(&t.event, &event)).flat_map(|t| &t.actions).collect();
    while let Some(action) = open.pop() {
        if is_line_loop(action) && (event == "delete" || wants_old_lines(action)) {
            wanted.push(line_source(action, Some(schema))?);
        }
        open.extend(action.actions.iter().flatten());
    }
    let mut lines = LineSnapshot::new();
    for source in wanted {
        if let std::collections::hash_map::Entry::Vacant(free) = lines.entry(source) {
            let (table, column) = free.key();
            let rows = read_lines(db_type, &mut *tx, Some(schema), (table, column), record, parent_pk).await?;
            free.insert(rows);
        }
    }
    Ok(lines)
}

/// Does a trigger declared for `declared` run on the (normalized) `event`?
fn event_matches(declared: &str, event: &str) -> bool {
    let declared = normalize_trigger_event(declared);
    declared == event || (event == "update" && declared == "status_change") || declared == "any"
}

/// Runtime state maintained across actions within a single trigger execution.
#[derive(Debug, Default, Clone)]
pub struct TriggerRuntime {
    /// Cached lookup objects indexed by alias or table name (e.g. "product", "customer")
    pub lookups: HashMap<String, Value>,
    /// Accumulated numeric totals across detail line items (e.g. "total_cogs", "total_tax")
    pub accumulated: HashMap<String, Decimal>,
    /// Generated running sequence numbers indexed by key (e.g. "AR_INVOICE", "GL_JOURNAL")
    pub sequences: HashMap<String, String>,
    /// Name of the trigger currently executing (stored in audit `reason`).
    pub trigger_name: String,
    /// Request metadata propagated into `flx_audit_trail` rows for cascaded writes.
    pub audit: TriggerAudit,
}

/// Request metadata carried into CPOB `flx_audit_trail` rows written for
/// `update` / `insert` / `insert_batch` actions on audited target entities.
#[derive(Debug, Default, Clone)]
pub struct TriggerAudit {
    pub reason: Option<String>,
    pub request_id: Option<String>,
    pub actor_custom: Option<String>,
}

impl TriggerAudit {
    /// Build from a parent request's audit context.
    pub fn from_ctx(ctx: &crate::nocode::audit_trail::AuditContext<'_>) -> Self {
        Self {
            reason: ctx.reason.map(str::to_string),
            request_id: ctx.request_id.map(str::to_string),
            actor_custom: ctx.actor_custom.map(str::to_string),
        }
    }
}

/// `reason` stored on trigger-written audit rows: `"<user reason> [trigger:<name>]"`
/// or `"trigger:<name>"` when the originating request carried no reason.
fn trigger_audit_reason(runtime: &TriggerRuntime) -> String {
    match runtime.audit.reason.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(r) => format!("{} [trigger:{}]", r, runtime.trigger_name),
        None => format!("trigger:{}", runtime.trigger_name),
    }
}

/// Write `TRIGGER_*` audit rows for `target` from before/after snapshots.
async fn audit_trigger_snapshot(
    tx: &mut (dyn TxStore + '_),
    target: &crate::nocode::audit_trail::AuditTarget,
    before: &[Value],
    after: &[Value],
    ctx: &TriggerContext<'_>,
    runtime: &TriggerRuntime,
) -> Result<(), String> {
    let reason = trigger_audit_reason(runtime);
    let audit_ctx = crate::nocode::audit_trail::AuditContext {
        action: "TRIGGER",
        actor_id: ctx.actor_id.filter(|s| !s.is_empty()).unwrap_or("0"),
        actor_custom: runtime.audit.actor_custom.as_deref(),
        reason: Some(reason.as_str()),
        request_id: runtime.audit.request_id.as_deref(),
    };
    crate::nocode::audit_trail::record_snapshot_diff_in_tx(
        tx,
        target,
        before,
        after,
        crate::nocode::audit_trail::TRIGGER_ACTIONS,
        &audit_ctx,
        false,
    )
    .await
    .map(|_| ())
}

/// Execute one `INSERT` for a trigger action. When `target_table` is an
/// audited entity the inserted row is read back (`RETURNING *` /
/// `OUTPUT INSERTED.*` / `LAST_INSERT_ID()`) and recorded as `TRIGGER_CREATE`.
#[allow(clippy::too_many_arguments)]
async fn trigger_insert_row(
    db_type: &DbType,
    tx: &mut (dyn TxStore + '_),
    target_table: &str,
    cols: &[String],
    resolved: &[String],
    params: Vec<DbParam>,
    ctx: &TriggerContext<'_>,
    runtime: &TriggerRuntime,
) -> Result<(), String> {
    let audit_t = crate::nocode::audit_trail::audit_target_for_table(target_table);
    if let Some(schema) = crate::registry::schema_of_table(target_table).filter(|s| s.period_lock.is_some()) {
        let row: Map<String, Value> = cols.iter().cloned().zip(resolved.iter().cloned().map(Value::String)).collect();
        crate::nocode::period_lock::check(tx, db_type.as_str(), &schema, &[&row]).await?;
    }
    let params: Vec<DbParam> = cols
        .iter()
        .zip(params)
        .map(|(col, param)| null_if_empty(target_table, col, param))
        .collect();
    let placeholders = vec!["?"; cols.len()].join(", ");
    let col_list = cols.join(", ");
    let insert_sql = match (&audit_t, db_type) {
        (Some(_), DbType::Postgres | DbType::Sqlite) => {
            format!("INSERT INTO {} ({}) VALUES ({}) RETURNING *", target_table, col_list, placeholders)
        }
        (Some(_), DbType::Mssql) => {
            format!("INSERT INTO {} ({}) OUTPUT INSERTED.* VALUES ({})", target_table, col_list, placeholders)
        }
        _ => format!("INSERT INTO {} ({}) VALUES ({})", target_table, col_list, placeholders),
    };
    let built_insert = crate::database::state::rehydrate_placeholders(&insert_sql, db_type.as_str());
    let returned = tx
        .raw_sql(&built_insert, params)
        .await
        .map_err(|e| format!("Failed to insert into '{}': {}", target_table, e))?;

    let Some(t) = audit_t else { return Ok(()) };
    let mut after: Vec<Value> = returned.into_iter().filter(|v| v.is_object()).collect();
    if after.is_empty() {
        // MySQL (no RETURNING): locate the row by explicit PK values, else LAST_INSERT_ID().
        let mut key = Map::new();
        for pk in &t.pk_cols {
            if let Some(i) = cols.iter().position(|c| c.eq_ignore_ascii_case(pk))
                && !resolved[i].trim().is_empty()
            {
                key.insert(pk.clone(), Value::String(resolved[i].clone()));
            }
        }
        if key.len() != t.pk_cols.len() && t.pk_cols.len() == 1 && *db_type == DbType::Mysql {
            key.clear();
            if let Ok(id_rows) = tx.raw_sql("SELECT LAST_INSERT_ID() AS id", vec![]).await
                && let Some(id) = id_rows.first().and_then(|r| r.get("id")).cloned()
                && !id.is_null()
            {
                key.insert(t.pk_cols[0].clone(), id);
            }
        }
        if key.len() == t.pk_cols.len() {
            after = crate::nocode::audit_trail::reselect_by_pks(tx, &t, &[Value::Object(key)])
                .await
                .map_err(|e| format!("Error recording audit trail: {}", e))?;
        }
    }
    audit_trigger_snapshot(tx, &t, &[], &after, ctx, runtime).await
}

/// Traverse nested JSON object by dot-separated path (e.g. "product.cost_price", "category.code")
pub fn resolve_nested_json(root: &Value, path: &str) -> Option<Value> {
    if path.is_empty() {
        return Some(root.clone());
    }
    // Fast path: direct key in object
    if let Value::Object(map) = root
        && let Some(val) = map.get(path) {
            return Some(val.clone());
        }
    let parts: Vec<&str> = path.split('.').collect();
    let mut current = root;
    for part in parts {
        match current {
            Value::Object(map) => {
                current = map.get(part)?;
            }
            Value::Array(arr) => {
                let idx: usize = part.parse().ok()?;
                current = arr.get(idx)?;
            }
            _ => return None,
        }
    }
    Some(current.clone())
}

/// Names of the expression language inside a trigger: `parent.`, `old.`, `item.`, `lookup.`,
/// `acc.`, `request.` and `user.`, or a bare name, looked up in the accumulators, the line, the
/// lookups and the record.
struct TriggerScope<'a> {
    ctx: &'a TriggerContext<'a>,
    runtime: Option<&'a TriggerRuntime>,
    item: Option<&'a Map<String, Value>>,
}

impl TriggerScope<'_> {
    fn find(&self, name: &str) -> Option<Value> {
        use crate::nocode::expr::{decimal_json, lookup};
        let null = |v: Option<Value>| Some(v.unwrap_or(Value::Null));
        let accumulated = |key: &str| self.runtime.and_then(|r| r.accumulated.get(key)).map(|d| decimal_json(*d));
        let in_lookups = |path: &str| {
            let (alias, rest) = path.split_once('.').unwrap_or((path, ""));
            self.runtime.and_then(|r| r.lookups.get(alias)).and_then(|v| resolve_nested_json(v, rest))
        };
        if let Some((prefix, path)) = name.split_once('.') {
            match prefix {
                "user" => return Some(crate::nocode::expr::user_value(self.ctx.claims, path)),
                "acc" | "accumulated" => return accumulated(path),
                "item" if self.item.is_some() => return null(self.item.and_then(|i| lookup(i, path))),
                "lookup" => return in_lookups(path),
                "parent" => return null(resolve_parent(self.ctx, path)),
                "old" => return null(lookup(self.ctx.old_record, path)),
                "request" => return null(resolve_nested_json(self.ctx.request_body, path)),
                _ => {}
            }
        }
        accumulated(name)
            .or_else(|| self.item.and_then(|i| lookup(i, name)))
            .or_else(|| in_lookups(name))
            .or_else(|| resolve_parent(self.ctx, name))
            .or_else(|| resolve_nested_json(self.ctx.request_body, name))
    }
}

impl crate::nocode::expr::Scope for TriggerScope<'_> {
    fn get(&self, name: &str) -> Option<Value> {
        match name.split_once('|') {
            // `{parent.qty|0}`
            Some((name, fallback)) => {
                let found = self.find(name.trim()).filter(|v| !v.is_null() && v.as_str() != Some(""));
                Some(found.unwrap_or_else(|| Value::String(fallback.trim().trim_matches('\'').to_string())))
            }
            None => self.find(name),
        }
    }

    fn has_role(&self, role: &str) -> bool {
        self.ctx.claims.is_some_and(|c| c.has_role(role))
    }
}

/// Evaluate an arithmetic formula (`qty * price`, also written `calc: {item.qty} * 2`).
fn eval_formula(formula: &str, scope: &TriggerScope<'_>) -> Result<Decimal, String> {
    let formula = formula.trim();
    let inner = formula.strip_prefix('{').and_then(|s| s.strip_suffix('}')).unwrap_or(formula);
    let formula = ["calc:", "math:", "eval:"].iter().find_map(|p| inner.trim().strip_prefix(p)).unwrap_or(formula);
    crate::nocode::expr::eval_number(formula, scope)
}

/// Exact number as a bound parameter.
fn decimal_param(d: Decimal) -> DbParam {
    match crate::nocode::expr::decimal_json(d) {
        Value::Number(n) => n.as_i64().map(DbParam::I64).or_else(|| n.as_f64().map(DbParam::F64)).unwrap_or(DbParam::Null),
        other => DbParam::Str(json_val_to_str(&other)),
    }
}

/// Text of a calculated number; a division that never ends is cut after 10 digits.
fn decimal_text(d: Decimal) -> String {
    d.round_dp_with_strategy(10, rust_decimal::RoundingStrategy::MidpointAwayFromZero).normalize().to_string()
}

/// `condition.expression` of a trigger or action; no expression means yes.
fn expression_holds(
    cond: Option<&TriggerCondition>,
    ctx: &TriggerContext,
    runtime: Option<&TriggerRuntime>,
    item: Option<&Map<String, Value>>,
) -> Result<bool, String> {
    match cond.and_then(|c| c.expression.as_deref()).map(str::trim).filter(|e| !e.is_empty()) {
        Some(e) => crate::nocode::expr::eval_bool(e, &TriggerScope { ctx, runtime, item })
            .map_err(|err| format!("condition '{}': {}", e, err)),
        None => Ok(true),
    }
}

/// `{if: condition ? a : b}`. Values and compared texts may be written without quotes, so a name
/// that means nothing here is text.
fn eval_conditional_token(
    expr: &str,
    ctx: &TriggerContext,
    runtime: Option<&TriggerRuntime>,
    item: Option<&Map<String, Value>>,
) -> Option<String> {
    let scope = TriggerScope { ctx, runtime, item };
    let words = |name: &str| {
        use crate::nocode::expr::Scope;
        Some(scope.get(name).unwrap_or_else(|| Value::String(name.to_string())))
    };
    if let Ok(v) = crate::nocode::expr::eval_value(expr, &words) {
        return Some(json_val_to_str(&v));
    }
    // Branches with free text: `? Out of stock : Available`.
    let (cond, branches) = expr.split_once('?')?;
    let (yes, no) = branches.split_once(':')?;
    let chosen = if crate::nocode::expr::eval_bool(cond, &words).unwrap_or(false) { yes } else { no };
    Some(chosen.trim().trim_matches('\'').trim_matches('"').to_string())
}

/// Split `name|fallback` at the first `|` that is neither inside braces nor part of `||`.
fn split_fallback(token: &str) -> (&str, Option<&str>) {
    let bytes = token.as_bytes();
    let mut depth = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'{' => depth += 1,
            b'}' => depth = depth.saturating_sub(1),
            b'|' if bytes.get(i + 1) == Some(&b'|') => i += 1,
            b'|' if depth == 0 => return (token[..i].trim(), Some(token[i + 1..].trim())),
            _ => {}
        }
        i += 1;
    }
    (token.trim(), None)
}

/// Fully-featured template string interpolation with:
/// - `{parent.<col>}`: field from `new_record` (fallback `old_record`)
/// - `{item.<col>}` / `{item.lookup.<col>}`: field from child row
/// - `{lookup.<alias>.<col>}` / `{<alias>.<col>}`: field from previous lookup action
/// - `{acc.<col>}` / `{accumulated.<col>}`: accumulated totals
/// - `{request.<col>}`: field from request body
/// - `{calc: <math_expression>}`: dynamic math formula evaluation
/// - `{if: <condition> ? <true_val> : <false_val>}`: conditional logic
/// - `{now:YYYY-MM-DD}`, `{now+30d:YYYY-MM-DD}`, `{now()}`
/// - `{<var>|<default>}`: fallback syntax
///
/// For texts people read (messages, e-mails): what cannot be resolved is left empty, a formula that
/// fails shows its error. Values that are stored go through [`interpolate_value`].
pub fn interpolate_string_full(
    template: &str,
    ctx: &TriggerContext,
    runtime_opt: Option<&TriggerRuntime>,
    item_opt: Option<&Map<String, Value>>,
) -> String {
    let lenient = |token: &str| -> Result<String, String> {
        Ok(resolve_single_token(token, ctx, runtime_opt, item_opt).unwrap_or_else(|e| match is_formula(token.trim()) {
            true => e,
            false => String::new(),
        }))
    };
    replace_tokens(template, &lenient).unwrap_or_default()
}

/// [`interpolate_string_full`] for a value that is written or compared: a formula that fails and a
/// column that does not exist stop the transaction, unless the token has a `|fallback`.
fn interpolate_value(
    template: &str,
    ctx: &TriggerContext,
    runtime_opt: Option<&TriggerRuntime>,
    item_opt: Option<&Map<String, Value>>,
) -> Result<String, String> {
    replace_tokens(template, &|token| resolve_single_token(token, ctx, runtime_opt, item_opt))
}

fn is_formula(expr: &str) -> bool {
    ["calc:", "math:", "eval:"].iter().any(|p| expr.starts_with(p))
}

/// Replace every `{token}` (braces may nest) of `template`.
fn replace_tokens(template: &str, resolve: &dyn Fn(&str) -> Result<String, String>) -> Result<String, String> {
    let mut output = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        let mut depth = 0usize;
        let close = rest[open..].char_indices().find_map(|(i, c)| {
            match c {
                '{' => depth += 1,
                '}' => depth -= 1,
                _ => {}
            }
            (depth == 0).then_some(open + i)
        });
        let Some(close) = close else {
            // Not closed: text.
            output.push_str(&rest[..=open]);
            rest = &rest[open + 1..];
            continue;
        };
        output.push_str(&rest[..open]);
        output.push_str(&resolve(&rest[open + 1..close])?);
        rest = &rest[close + 1..];
    }
    output.push_str(rest);
    Ok(output)
}

/// `{parent.<path>}` names no column, list or key of the record: a typing mistake that would
/// otherwise be stored as an empty value.
fn check_parent_path(ctx: &TriggerContext, path: &str) -> Result<(), String> {
    let name = path.split('.').next().unwrap_or(path);
    let Some(schema) = ctx.env.map(|e| e.parent_schema) else { return Ok(()) };
    let known = ctx.new_record.contains_key(name)
        || ctx.old_record.contains_key(name)
        || schema.columns.iter().any(|c| c.name.eq_ignore_ascii_case(name))
        || schema.details.iter().any(|d| d.field == name);
    if known { Ok(()) } else { Err(format!("'{{parent.{}}}': '{}' has no column '{}'", path, schema.table, name)) }
}

/// The same for `{item.<column>}`. A path may lead into an optional lookup, so only plain columns count.
fn check_item_path(item: Option<&Map<String, Value>>, path: &str) -> Result<(), String> {
    match item {
        Some(item) if !path.contains('.') && !item.is_empty() && !item.contains_key(path) => {
            Err(format!("'{{item.{}}}': the line has no column '{}'", path, path))
        }
        _ => Ok(()),
    }
}

#[allow(dead_code)]
pub fn interpolate_string(
    template: &str,
    ctx: &TriggerContext,
    item_opt: Option<&Map<String, Value>>,
) -> String {
    interpolate_string_full(template, ctx, None, item_opt)
}

fn resolve_single_token(
    raw_token: &str,
    ctx: &TriggerContext,
    runtime_opt: Option<&TriggerRuntime>,
    item_opt: Option<&Map<String, Value>>,
) -> Result<String, String> {
    let (expr, fallback) = split_fallback(raw_token);

    // 1. Date interpolation: e.g. "now:YYYY-MM-DD" or "now+30d:YYYY-MM-DD"
    if expr == "now()" || expr.starts_with("now") || expr.starts_with("date:") {
        return Ok(format_date_expression(expr));
    }

    // 2. Math formula: e.g. "{calc: item.qty * product.cost_price}"
    if is_formula(expr)
        && let Some((_, formula)) = expr.split_once(':')
    {
        return match eval_formula(formula, &TriggerScope { ctx, runtime: runtime_opt, item: item_opt }) {
            Ok(val) => Ok(decimal_text(val)),
            Err(e) => fallback.map(str::to_string).ok_or(e),
        };
    }

    // 3. Conditional: e.g. "{if: item.qty_delivered >= item.qty ? 'COMPLETED' : 'PARTIAL'}"
    if (expr.starts_with("if:") || expr.starts_with("case:"))
        && let Some((_, cond_expr)) = expr.split_once(':')
            && let Some(res) = eval_conditional_token(cond_expr, ctx, runtime_opt, item_opt) {
                return Ok(res);
            }

    // 4. Sequence token: e.g. "{seq:AR_INVOICE}" or "{seq:AR_INVOICE:INV/{YYYY}/{MM}/{0000ID}}"
    if (expr.starts_with("seq:") || expr.starts_with("sequence:"))
        && let Some((_, rest)) = expr.split_once(':') {
            let key = match rest.split_once(':') {
                Some((k, _)) => k.trim(),
                None => rest.trim(),
            };
            if let Some(runtime) = runtime_opt
                && let Some(seq_val) = runtime.sequences.get(key) {
                    return Ok(seq_val.clone());
                }
        }

    // 5. Resolving parent / item / acc / lookup / request references
    if let Some(prop) = expr.strip_prefix("parent.") {
        if let Some(v) = resolve_parent(ctx, prop) {
            return Ok(json_val_to_str(&v));
        }
        if fallback.is_none() {
            check_parent_path(ctx, prop)?;
        }
    } else if let Some(prop) = expr.strip_prefix("item.") {
        if let Some(item) = item_opt {
            let item_obj = Value::Object(item.clone());
            if let Some(v) = resolve_nested_json(&item_obj, prop) {
                return Ok(json_val_to_str(&v));
            }
        }
        if fallback.is_none() {
            check_item_path(item_opt, prop)?;
        }
    } else if let Some(prop) = expr.strip_prefix("acc.").or_else(|| expr.strip_prefix("accumulated.")) {
        if let Some(runtime) = runtime_opt
            && let Some(v) = runtime.accumulated.get(prop) {
                return Ok(decimal_text(*v));
            }
    } else if let Some(prop) = expr.strip_prefix("lookup.") {
        if let Some(runtime) = runtime_opt {
            let lookup_obj = Value::Object(runtime.lookups.iter().map(|(k, v)| (k.clone(), v.clone())).collect());
            if let Some(v) = resolve_nested_json(&lookup_obj, prop) {
                return Ok(json_val_to_str(&v));
            }
        }
    } else if let Some(prop) = expr.strip_prefix("request.") {
        if let Some(v) = resolve_nested_json(ctx.request_body, prop) {
            return Ok(json_val_to_str(&v));
        }
    } else if let Some(prop) = expr.strip_prefix("user.") {
        if let Ok(Some(val)) = crate::database::state::resolve_user_placeholder_str(prop, ctx.claims) {
            return Ok(val);
        }
    } else {
        // Direct lookups: check item first, then lookups, then accumulators, then parent, then request
        if let Some(item) = item_opt {
            let item_obj = Value::Object(item.clone());
            if let Some(v) = resolve_nested_json(&item_obj, expr) {
                return Ok(json_val_to_str(&v));
            }
        }
        if let Some(runtime) = runtime_opt {
            let lookup_obj = Value::Object(runtime.lookups.iter().map(|(k, v)| (k.clone(), v.clone())).collect());
            if let Some(v) = resolve_nested_json(&lookup_obj, expr) {
                return Ok(json_val_to_str(&v));
            }
            if let Some(v) = runtime.accumulated.get(expr) {
                return Ok(decimal_text(*v));
            }
        }
        let parent_obj = Value::Object(ctx.new_record.clone());
        if let Some(v) = resolve_nested_json(&parent_obj, expr) {
            return Ok(json_val_to_str(&v));
        }
        let old_obj = Value::Object(ctx.old_record.clone());
        if let Some(v) = resolve_nested_json(&old_obj, expr) {
            return Ok(json_val_to_str(&v));
        }
        if let Some(v) = resolve_nested_json(ctx.request_body, expr) {
            return Ok(json_val_to_str(&v));
        }
    }

    Ok(fallback.unwrap_or("").to_string())
}

fn json_val_to_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null => "".to_string(),
        _ => v.to_string(),
    }
}

/// Parse date formulas such as `now:YYYY-MM-DD`, `now+30d:YYYY-MM-DD`, `now()`
fn format_date_expression(expr: &str) -> String {
    let now = crate::clock::business_now();
    let mut target_date = now;

    if expr.contains('+')
        && let Some(plus_part) = expr.split('+').nth(1) {
            let num_str: String = plus_part.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(days) = num_str.parse::<i64>() {
                target_date = now + Duration::days(days);
            }
        }

    if expr.contains("YYYY-MM-DD") || expr == "now()" {
        target_date.format("%Y-%m-%d").to_string()
    } else if expr.contains("YYYY/MM") {
        target_date.format("%Y/%m").to_string()
    } else if expr.contains("YYYYMMDD") {
        target_date.format("%Y%m%d").to_string()
    } else {
        target_date.format("%Y-%m-%d").to_string()
    }
}

/// New value of a numeric column in an `update`: a formula in which the column's own name (or
/// `current`) is its present value.
fn compute_set_value(
    target_col: &str,
    current_val: Decimal,
    set_expr: &str,
    ctx: &TriggerContext,
    runtime: Option<&TriggerRuntime>,
    item: Option<&Map<String, Value>>,
) -> Result<Decimal, String> {
    use crate::nocode::expr::{Scope, decimal_json, eval_number};
    let scope = TriggerScope { ctx, runtime, item };
    let with_current = |name: &str| {
        if name.eq_ignore_ascii_case(target_col) || name.eq_ignore_ascii_case("current") {
            Some(decimal_json(current_val))
        } else {
            scope.get(name)
        }
    };
    eval_number(set_expr, &with_current).or_else(|_| {
        // Formulas with nested templates (`qty - {calc: ...}`): resolve those first.
        let resolved = interpolate_value(set_expr, ctx, runtime, item)?;
        eval_number(resolved.trim(), &with_current)
            .map_err(|e| format!("Unsupported set expression: '{}' ({})", set_expr, e))
    })
}

/// Check if string matches a standard date/datetime format (e.g. `YYYY-MM-DD` or `YYYY/MM/DD`).
pub fn is_date_format(s: &str) -> bool {
    let trimmed = s.trim();
    if trimmed.len() >= 10 {
        let b = trimmed.as_bytes();
        if b[0..4].iter().all(|c| c.is_ascii_digit())
            && (b[4] == b'-' || b[4] == b'/')
            && b[5..7].iter().all(|c| c.is_ascii_digit())
            && (b[7] == b'-' || b[7] == b'/')
            && b[8..10].iter().all(|c| c.is_ascii_digit())
        {
            return true;
        }
    }
    false
}

/// If `tmpl` is a standalone `{user.<key>}` placeholder (e.g. `"{user.custom}"`,
/// `"{user.has_role:plant_qa_manager}"`), resolve it directly into a typed [`DbParam`]
/// without string-coercing numeric NIPs or turning empty claims into `""`.
fn resolve_exact_user_param(
    tmpl: &str,
    claims: Option<&crate::auth::Claims>,
) -> Option<Result<DbParam, String>> {
    let trimmed = tmpl.trim();
    let inner = trimmed.strip_prefix("{user.")?.strip_suffix('}')?;
    if inner.contains('{') || inner.contains('}') || inner.contains('|') {
        return None;
    }
    Some(
        crate::database::state::resolve_user_placeholder_param(inner, claims)
            .map_err(|e| e.to_string()),
    )
}

/// Resolve a string template into a bound [`DbParam`], preserving exact `{user.*}` types.
fn resolve_template_dbparam(
    tmpl: &str,
    ctx: &TriggerContext,
    runtime_opt: Option<&TriggerRuntime>,
    item_opt: Option<&Map<String, Value>>,
) -> Result<(String, DbParam), String> {
    if let Some(res) = resolve_exact_user_param(tmpl, ctx.claims) {
        let param = res?;
        let display = match &param {
            DbParam::Str(s) => s.clone(),
            DbParam::I64(n) => n.to_string(),
            DbParam::F64(f) => f.to_string(),
            DbParam::Bool(b) => b.to_string(),
            DbParam::Null => String::new(),
        };
        return Ok((display, param));
    }
    let resolved = interpolate_value(tmpl, ctx, runtime_opt, item_opt)?;
    let param = coerce_dbparam(&resolved);
    Ok((resolved, param))
}

/// Resolve one string of a `create_via_route` body to JSON. A string that is exactly one reference
/// (`"{parent.qty}"`, `"{request.lines}"`) keeps the JSON type of its source, `null` included, and
/// an unknown reference is `null`; anything else is interpolated as text.
fn resolve_template_value(
    tmpl: &str,
    ctx: &TriggerContext,
    runtime: &TriggerRuntime,
    item_opt: Option<&Map<String, Value>>,
) -> Result<Value, String> {
    if let Some(res) = resolve_exact_user_param(tmpl, ctx.claims) {
        return Ok(match res? {
            DbParam::Str(s) => Value::String(s),
            DbParam::I64(n) => Value::from(n),
            DbParam::F64(f) => Value::from(f),
            DbParam::Bool(b) => Value::Bool(b),
            DbParam::Null => Value::Null,
        });
    }
    let reference = tmpl
        .trim()
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .map(str::trim)
        .filter(|s| !s.contains(['{', '}', '|', ':']));
    if let Some(expr) = reference {
        let in_item = |path: &str| item_opt.and_then(|m| resolve_nested_json(&Value::Object(m.clone()), path));
        let in_lookups = |path: &str| {
            let (alias, rest) = path.split_once('.').unwrap_or((path, ""));
            runtime.lookups.get(alias).and_then(|v| resolve_nested_json(v, rest))
        };
        if let Some(path) = expr.strip_prefix("parent.") {
            let found = resolve_parent(ctx, path);
            if found.is_none() {
                check_parent_path(ctx, path)?;
            }
            return Ok(found.unwrap_or(Value::Null));
        }
        if let Some(path) = expr.strip_prefix("item.") {
            check_item_path(item_opt, path)?;
            return Ok(in_item(path).unwrap_or(Value::Null));
        }
        if let Some(path) = expr.strip_prefix("request.") {
            return Ok(resolve_nested_json(ctx.request_body, path).unwrap_or(Value::Null));
        }
        if let Some(path) = expr.strip_prefix("lookup.") {
            return Ok(in_lookups(path).unwrap_or(Value::Null));
        }
        if let Some(v) = in_item(expr).or_else(|| in_lookups(expr)) {
            return Ok(v);
        }
    }
    interpolate_value(tmpl, ctx, Some(runtime), item_opt).map(Value::String)
}

/// [`resolve_template_value`] applied to every string inside `tmpl` (objects and arrays included).
fn resolve_template_json(
    tmpl: &Value,
    ctx: &TriggerContext,
    runtime: &TriggerRuntime,
    item_opt: Option<&Map<String, Value>>,
) -> Result<Value, String> {
    match tmpl {
        Value::String(s) => resolve_template_value(s, ctx, runtime, item_opt),
        Value::Array(items) => items
            .iter()
            .map(|v| resolve_template_json(v, ctx, runtime, item_opt))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Value::Object(map) => map
            .iter()
            .map(|(k, v)| Ok((k.clone(), resolve_template_json(v, ctx, runtime, item_opt)?)))
            .collect::<Result<Map<_, _>, String>>()
            .map(Value::Object),
        other => Ok(other.clone()),
    }
}

/// `(key, string)` of every string inside `value`, for `{seq:}` pre-generation.
fn collect_strings<'v>(key: &'v str, value: &'v Value, out: &mut Vec<(&'v str, &'v str)>) {
    match value {
        Value::String(s) => out.push((key, s)),
        Value::Array(items) => items.iter().for_each(|v| collect_strings(key, v, out)),
        Value::Object(map) => map.iter().for_each(|(k, v)| collect_strings(k, v, out)),
        _ => {}
    }
}

/// `then_set_parent`: write columns back to the record that fired the trigger. Values are bound as
/// they are (no arithmetic, unlike `update`), so a number such as `2026/12/001` stays text.
async fn set_parent_columns(
    tx: &mut (dyn TxStore + '_),
    set: &Map<String, Value>,
    ctx: &TriggerContext<'_>,
    runtime: &TriggerRuntime,
    env: &RouteEnv<'_>,
    item_opt: Option<&Map<String, Value>>,
) -> Result<(), String> {
    use crate::nocode::pk_utils::{dbparam_from_value_and_type, empty_binds_null, json_value_from_value_and_type, mysql_temporal_text};

    let schema = env.parent_schema;
    let table = schema.table.as_str();
    let mut patch = Map::new();
    let mut assignments = Vec::with_capacity(set.len());
    let mut params = Vec::with_capacity(set.len() + 1);
    for (name, tmpl) in set {
        let col = schema
            .columns
            .iter()
            .find(|c| c.name == *name)
            .ok_or_else(|| format!("then_set_parent: '{}' is not a column of '{}'", name, table))?;
        let mut value = resolve_template_json(tmpl, ctx, runtime, item_opt)?;
        if let Value::String(s) = &value {
            value = if s.trim().is_empty() && empty_binds_null(col) {
                Value::Null
            } else {
                Value::String(mysql_temporal_text(s, &col.type_data, env.state.db_type == DbType::Mysql))
            };
        }
        let stored = match &value {
            Value::String(s) if col.encrypt => {
                Value::String(crate::crypt::protect_column(&env.state.encrypt_key, table, name, s)?)
            }
            _ => value.clone(),
        };
        assignments.push(format!("{} = ?", name));
        params.push(dbparam_from_value_and_type(&stored, &col.type_data));
        patch.insert(name.clone(), stored);
    }
    if patch.is_empty() {
        return Ok(());
    }

    let default_pk = ["id".to_string()];
    let pk_cols: &[String] =
        if schema.primary_key.columns.is_empty() { &default_pk } else { &schema.primary_key.columns };
    let mut key = Map::new();
    let mut conditions = Vec::with_capacity(pk_cols.len());
    for pk in pk_cols {
        let type_data = schema.columns.iter().find(|c| c.name == *pk).map(|c| c.type_data.as_str()).unwrap_or("");
        let raw = ctx
            .old_record
            .get(pk)
            .or_else(|| ctx.new_record.get(pk))
            .filter(|v| !v.is_null())
            .cloned()
            .or_else(|| (pk_cols.len() == 1).then(|| Value::String(ctx.parent_pk.to_string())))
            .ok_or_else(|| format!("then_set_parent: primary key '{}' of '{}' is unknown", pk, table))?;
        let value = json_value_from_value_and_type(&raw, type_data);
        conditions.push(format!("{} = ?", pk));
        params.push(dbparam_from_value_and_type(&value, type_data));
        key.insert(pk.clone(), value);
    }

    let audit_t = crate::nocode::audit_trail::audit_target_for_table(table);
    let key = [Value::Object(key)];
    let before = match &audit_t {
        Some(t) => crate::nocode::audit_trail::reselect_by_pks(tx, t, &key)
            .await
            .map_err(|e| format!("Error recording audit trail: {}", e))?,
        None => Vec::new(),
    };
    let sql = crate::database::state::rehydrate_placeholders(
        &format!("UPDATE {} SET {} WHERE {}", table, assignments.join(", "), conditions.join(" AND ")),
        env.state.db_type.as_str(),
    );
    let affected = tx
        .raw_execute(&sql, params)
        .await
        .map_err(|e| format!("Failed to update '{}': {}", table, e))?;
    if affected == 0 {
        return Err(format!("then_set_parent: record '{}' not found in '{}'", ctx.parent_pk, table));
    }
    if let Some(t) = &audit_t {
        let after = crate::nocode::audit_trail::reselect_by_pks(tx, t, &key)
            .await
            .map_err(|e| format!("Error recording audit trail: {}", e))?;
        audit_trigger_snapshot(tx, t, &before, &after, ctx, runtime).await?;
    }
    env.effects().parent_patch.extend(patch);
    Ok(())
}

fn has_column(schema: Option<&std::sync::Arc<TableSchema>>, name: &str) -> bool {
    schema.is_some_and(|s| s.columns.iter().any(|c| c.name.eq_ignore_ascii_case(name)))
}

/// `WHERE` text and parameters of an action's `filter`. Values compared with a text
/// column stay text, so `0012` does not become the number 12; soft-deleted rows of a
/// registered table never match.
fn action_filter(
    table: &str,
    filter: &Map<String, Value>,
    ctx: &TriggerContext<'_>,
    runtime: &TriggerRuntime,
    item_opt: Option<&Map<String, Value>>,
) -> Result<(String, Vec<DbParam>), String> {
    let schema = crate::registry::schema_of_table(table);
    let mut clauses = Vec::with_capacity(filter.len() + 1);
    let mut params = Vec::with_capacity(filter.len());
    for (col, tmpl) in filter {
        let (text, param) = match tmpl {
            Value::String(s) => resolve_template_dbparam(s, ctx, Some(runtime), item_opt)?,
            other => {
                let text = json_val_to_str(other);
                let param = coerce_dbparam(&text);
                (text, param)
            }
        };
        let is_text = schema
            .as_ref()
            .and_then(|s| s.columns.iter().find(|c| c.name.eq_ignore_ascii_case(col)))
            .is_some_and(|c| c.type_data.to_ascii_lowercase().contains("char"));
        clauses.push(format!("{} = ?", col));
        params.push(if is_text && !matches!(param, DbParam::Null) { DbParam::Str(text) } else { param });
    }
    if has_column(schema.as_ref(), "deleted_at") && !filter.keys().any(|k| k.eq_ignore_ascii_case("deleted_at")) {
        clauses.push("deleted_at IS NULL".to_string());
    }
    Ok((clauses.join(" AND "), params))
}

/// An empty value (e.g. `{parent.x}` where x is NULL) written to a nullable date/time, numeric
/// or boolean column becomes NULL. Tables without a registered schema keep `param` as is.
fn null_if_empty(table: &str, col: &str, param: DbParam) -> DbParam {
    if !matches!(&param, DbParam::Str(s) if s.trim().is_empty()) {
        return param;
    }
    let binds_null = crate::registry::schema_of_table(table)
        .as_ref()
        .and_then(|s| s.columns.iter().find(|c| c.name.eq_ignore_ascii_case(col)))
        .is_some_and(crate::nocode::pk_utils::empty_binds_null);
    if binds_null { DbParam::Null } else { param }
}

/// Coerce a resolved string into the most appropriate DbParam type.
/// Prevents PostgreSQL "operator does not exist: integer = character varying" type mismatches.
pub fn coerce_dbparam(s: &str) -> DbParam {
    let trimmed = s.trim();
    // Datetimes read back from MySQL/MSSQL rows are serialized as `YYYY-MM-DDTHH:MM:SSZ`;
    // copying one through `{parent.x}` into a DATETIME column failed on MySQL strict mode
    // (error 1292). Bind the engine's own UTC form as `YYYY-MM-DD HH:MM:SS`.
    if let Some(sql_dt) = rfc3339_utc_to_sql(trimmed) {
        return DbParam::Str(sql_dt);
    }
    if is_date_format(trimmed) {
        return DbParam::Str(trimmed.to_string());
    }
    if let Ok(i) = trimmed.parse::<i64>() {
        DbParam::I64(i)
    } else if let Ok(f) = trimmed.parse::<f64>() {
        DbParam::F64(f)
    } else if trimmed.eq_ignore_ascii_case("true") {
        DbParam::Bool(true)
    } else if trimmed.eq_ignore_ascii_case("false") {
        DbParam::Bool(false)
    } else if trimmed.eq_ignore_ascii_case("null") {
        DbParam::Null
    } else {
        DbParam::Str(s.to_string())
    }
}

/// `2026-12-15T00:00:00Z` / `2026-12-15T00:00:00.123Z` -> `2026-12-15 00:00:00`; anything
/// else (including offsets other than `Z`, which would need conversion) -> None.
pub fn rfc3339_utc_to_sql(s: &str) -> Option<String> {
    let b = s.as_bytes();
    if b.len() < 20 || b[b.len() - 1] != b'Z' || b[10] != b'T' {
        return None;
    }
    let digits = |r: std::ops::Range<usize>| b[r].iter().all(u8::is_ascii_digit);
    let base_ok = digits(0..4) && b[4] == b'-' && digits(5..7) && b[7] == b'-' && digits(8..10)
        && digits(11..13) && b[13] == b':' && digits(14..16) && b[16] == b':' && digits(17..19);
    let frac_ok = b.len() == 20 || (b[19] == b'.' && b.len() > 21 && digits(20..b.len() - 1));
    if !(base_ok && frac_ok) {
        return None;
    }
    Some(format!("{} {}", &s[0..10], &s[11..19]))
}

#[cfg(test)]
mod rfc3339_tests {
    use super::{coerce_dbparam, rfc3339_utc_to_sql};
    use crate::database::state::DbParam;

    #[test]
    fn engine_utc_datetime_becomes_sql_datetime() {
        assert_eq!(rfc3339_utc_to_sql("2026-12-15T00:00:00Z").as_deref(), Some("2026-12-15 00:00:00"));
        assert_eq!(rfc3339_utc_to_sql("2026-12-15T08:30:05.123Z").as_deref(), Some("2026-12-15 08:30:05"));
        assert!(matches!(coerce_dbparam("2026-12-15T00:00:00Z"), DbParam::Str(ref v) if v == "2026-12-15 00:00:00"));
    }

    #[test]
    fn other_text_untouched() {
        for s in ["2026-12-15", "2026-12-15 00:00:00", "2026-12-15T00:00:00+07:00", "Z-123", "abcdefghijTklmnopqrsZ"] {
            assert_eq!(rfc3339_utc_to_sql(s), None, "{s}");
        }
    }
}

/// Parse and expand a sequence pattern (e.g. `INV/{YYYY}/{MM}/{0000ID}`) into prefix, width, and suffix.
pub fn parse_sequence_pattern(pattern: &str) -> (String, usize, String) {
    let now = crate::clock::business_now();
    let yyyy = now.format("%Y").to_string();
    let yy = now.format("%y").to_string();
    let mm = now.format("%m").to_string();
    let dd = now.format("%d").to_string();

    let expanded = pattern
        .replace("{YYYY}", &yyyy)
        .replace("{yyyy}", &yyyy)
        .replace("{YY}", &yy)
        .replace("{yy}", &yy)
        .replace("{MM}", &mm)
        .replace("{mm}", &mm)
        .replace("{DD}", &dd)
        .replace("{dd}", &dd);

    let mut width = 4;
    let mut prefix = expanded.clone();
    let mut suffix = String::new();

    if let Some(start_idx) = expanded.find('{')
        && let Some(end_idx) = expanded[start_idx..].find('}') {
            let inner = &expanded[start_idx + 1..start_idx + end_idx];
            if inner.ends_with("ID") || inner.ends_with("id") {
                let zeros = inner[..inner.len() - 2].chars().filter(|c| *c == '0').count();
                width = if zeros > 0 { zeros } else { 1 };
                prefix = expanded[..start_idx].to_string();
                suffix = expanded[start_idx + end_idx + 1..].to_string();
                return (prefix, width, suffix);
            }
        }

    if let Some(id_idx) = expanded.find("ID").or_else(|| expanded.find("id")) {
        let before = &expanded[..id_idx];
        let zeros = before.chars().rev().take_while(|c| *c == '0').count();
        if zeros > 0 {
            width = zeros;
            prefix = expanded[..id_idx - zeros].to_string();
            suffix = expanded[id_idx + 2..].to_string();
            return (prefix, width, suffix);
        }
    }

    (prefix, width, suffix)
}

/// Next running number for `{seq:…}` on `table`.`col` with `prefix`.
///
/// Served by the atomic `flx_sequences` counter (row-locked UPDATE, no scan, no
/// duplicates under concurrency). The first use of a scope is seeded from the
/// legacy `MAX(col) LIKE 'prefix%'` lookup so existing numbering continues.
async fn query_next_sequence(
    tx: &mut (dyn TxStore + '_),
    dialect: &str,
    table: &str,
    col: &str,
    prefix: &str,
) -> Result<i64, String> {
    if table.is_empty() || col.is_empty() {
        return Ok(1);
    }
    let scope = crate::nocode::sequences::seq_scope(table, col, prefix);
    // No fallback on errors: numbering from MAX() without the counter's row lock hands
    // the same number to two concurrent transactions.
    let failed = |e: anyhow::Error| format!("Sequence error for '{}.{}': {}", table, col, e);
    if let Some(v) = crate::nocode::sequences::try_increment(tx, &scope).await.map_err(failed)? {
        return Ok(v);
    }
    let first = legacy_next_sequence(tx, table, col, prefix).await?;
    crate::nocode::sequences::seed_and_take(tx, dialect, &scope, first - 1).await.map_err(failed)
}

/// Number following the highest one already stored under `prefix`.
async fn legacy_next_sequence(
    tx: &mut (dyn TxStore + '_),
    table: &str,
    col: &str,
    prefix: &str,
) -> Result<i64, String> {
    use crate::storage::ast::{Filter, Query};
    let q = Query::from(table.to_string()).select([col]).r#where(Filter::Like(col.into(), format!("{}%", prefix)));
    let rows = tx.query(&q).await.map_err(|e| format!("Error reading the last '{}.{}': {}", table, col, e))?;
    // Numerically, not alphabetically: 10000 comes after 9999.
    let number = |v: &Value| -> Option<i64> {
        let text = json_val_to_str(v);
        let digits: String = text.strip_prefix(prefix)?.chars().take_while(char::is_ascii_digit).collect();
        digits.parse().ok()
    };
    Ok(rows.iter().filter_map(|r| r.get(col)).filter_map(number).max().unwrap_or(0) + 1)
}

/// Scans text for `{seq:KEY:PATTERN}` or `{seq:KEY}` and resolves it atomically into `runtime.sequences`.
async fn ensure_sequences(
    tx: &mut (dyn TxStore + '_),
    dialect: &str,
    runtime: &mut TriggerRuntime,
    text: &str,
    target_table: &str,
    target_col: &str,
) -> Result<(), String> {
    let chars: Vec<char> = text.chars().collect();
    let len = chars.len();
    let mut i = 0;

    while i < len {
        if chars[i] == '{' {
            let is_seq = (i + 5 <= len && chars[i..i + 5].iter().collect::<String>() == "{seq:")
                || (i + 10 <= len && chars[i..i + 10].iter().collect::<String>() == "{sequence:");
            if is_seq {
                let start = i + 1;
                let mut depth = 1;
                let mut j = start;
                while j < len && depth > 0 {
                    if chars[j] == '{' {
                        depth += 1;
                    } else if chars[j] == '}' {
                        depth -= 1;
                    }
                    j += 1;
                }
                if depth == 0 {
                    let token_content: String = chars[start..j - 1].iter().collect();
                    if let Some((_, rest)) = token_content.split_once(':') {
                        let (key, pattern_opt) = match rest.split_once(':') {
                            Some((k, p)) => (k.trim(), Some(p.trim())),
                            None => (rest.trim(), None),
                        };

                        if !runtime.sequences.contains_key(key) {
                            let pattern = pattern_opt.unwrap_or("{0000ID}");
                            let (prefix, width, suffix) = parse_sequence_pattern(pattern);

                            let next_num = query_next_sequence(tx, dialect, target_table, target_col, &prefix).await?;
                            let formatted = format!("{}{:0width$}{}", prefix, next_num, suffix, width = width);
                            runtime.sequences.insert(key.to_string(), formatted);
                        }
                    }
                    i = j;
                    continue;
                }
            }
        }
        i += 1;
    }
    Ok(())
}

/// Canonical form of a trigger event name.
///
/// Accepts `on_update` / `update` / `ON_UPDATE`, `on_create` / `create` / `insert`,
/// `on_delete` / `delete`, `on_status_change` / `status_change`, and `any` / `*`.
pub fn normalize_trigger_event(raw: &str) -> String {
    let e = raw.trim().to_ascii_lowercase();
    let e = e.strip_prefix("on_").unwrap_or(&e);
    match e {
        "insert" => "create".to_string(),
        "*" => "any".to_string(),
        other => other.to_string(),
    }
}

/// Execute all matching triggers within the current transaction scope.
pub async fn execute_triggers<'a>(
    db_type: DbType,
    tx: &mut (dyn TxStore + 'a),
    table_schema: &TableSchema,
    ctx: &TriggerContext<'a>,
    event_name: &str,
) -> Result<Vec<String>, String> {
    execute_triggers_audited(db_type, tx, table_schema, ctx, event_name, &TriggerAudit::default()).await
}

/// Same as [`execute_triggers`], propagating the originating request's audit
/// metadata (`X-Change-Reason`, request id, actor custom) into `flx_audit_trail`
/// rows written for audited target entities.
pub async fn execute_triggers_audited<'a>(
    db_type: DbType,
    tx: &mut (dyn TxStore + 'a),
    table_schema: &TableSchema,
    ctx: &TriggerContext<'a>,
    event_name: &str,
    audit: &TriggerAudit,
) -> Result<Vec<String>, String> {
    if table_schema.action_triggers.is_empty() {
        return Ok(vec![]);
    }

    let mut executed_triggers = Vec::new();

    let event_norm = normalize_trigger_event(event_name);
    for trigger in &table_schema.action_triggers {
        // Match event name; "update", "on_update" and "ON_UPDATE" are all the same event.
        if !event_matches(&trigger.event, &event_norm) {
            continue;
        }

        // Evaluate conditions
        if !evaluate_condition(&trigger.condition, event_name, ctx.old_record, ctx.new_record)
            || !expression_holds(trigger.condition.as_ref(), ctx, None, None)
                .map_err(|e| format!("Trigger '{}': {}", trigger.name, e))?
        {
            continue;
        }

        if *crate::ISDEBUG {
            log_output(
                "TRIGGER",
                "START",
                &trigger.name,
                format!("Firing trigger for table '{}' PK '{}'", ctx.parent_table, ctx.parent_pk),
                true,
            );
        }

        let mut runtime = TriggerRuntime {
            trigger_name: trigger.name.clone(),
            audit: audit.clone(),
            ..Default::default()
        };

        // Execute sequential actions
        for action in &trigger.actions {
            execute_action(db_type.clone(), tx, action, ctx, &mut runtime, None)
                .await
                .map_err(|err| wrap_error(&format!("Trigger '{}' action failed", trigger.name), &err))?;
        }

        executed_triggers.push(trigger.name.clone());

        if *crate::ISDEBUG {
            log_output(
                "TRIGGER",
                "SUCCESS",
                &trigger.name,
                format!("Trigger '{}' completed successfully", trigger.name),
                true,
            );
        }
    }

    Ok(executed_triggers)
}

/// `SET` fragments and parameters of an `update` action for one row (numeric maths,
/// strings, booleans, dates, nulls), enforcing `validate.min`.
fn resolve_update_set(
    target_table: &str,
    set_map: &Map<String, Value>,
    action: &TriggerAction,
    existing_row: &Map<String, Value>,
    ctx: &TriggerContext<'_>,
    runtime: &TriggerRuntime,
    item_opt: Option<&Map<String, Value>>,
) -> Result<(Vec<String>, Vec<DbParam>), String> {
    let mut update_assignments = Vec::new();
    let mut update_params = Vec::new();

    for (col, set_expr_val) in set_map {
        update_assignments.push(format!("{} = ?", col));

        match set_expr_val {
            Value::Bool(b) => {
                update_params.push(DbParam::Bool(*b));
            }
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    update_params.push(DbParam::I64(i));
                } else if let Some(f) = n.as_f64() {
                    update_params.push(DbParam::F64(f));
                } else {
                    update_params.push(coerce_dbparam(&n.to_string()));
                }
            }
            Value::Null => {
                update_params.push(DbParam::Null);
            }
            Value::String(expr_str) => {
                if let Some(res) = resolve_exact_user_param(expr_str, ctx.claims) {
                    update_params.push(res?);
                    continue;
                }
                let resolved_str = interpolate_value(expr_str, ctx, Some(runtime), item_opt)
                    .map_err(|e| format!("Set '{}' of '{}': {}", col, target_table, e))?;
                let trimmed = resolved_str.trim();

                if is_date_format(trimmed) {
                    update_params.push(DbParam::Str(rfc3339_utc_to_sql(trimmed).unwrap_or_else(|| trimmed.to_string())));
                    continue;
                }

                let current = existing_row.get(col);
                let current_text = current.map(json_val_to_str).unwrap_or_default();
                // An empty stock column counts as 0; one that holds no number cannot be calculated with.
                let current_val: Option<Decimal> = match current_text.trim() {
                    "" => Some(Decimal::ZERO),
                    text => text.parse().ok().or_else(|| Decimal::from_scientific(text).ok()),
                };
                let uses_current = mentions(expr_str, col) || mentions(expr_str, "current");
                let is_explicit_math = ["calc:", "math:", "eval:"].iter().any(|p| expr_str.contains(p));
                // "A-1/B-2" in a text column is not a subtraction.
                let type_data = crate::registry::schema_of_table(target_table)
                    .and_then(|s| s.columns.iter().find(|c| c.name.eq_ignore_ascii_case(col)).map(|c| c.type_data.clone()));
                let is_text = type_data.as_deref().is_some_and(crate::nocode::repositories::data_read_repo::is_text_type);
                let is_numeric = match type_data.as_deref() {
                    Some(t) => crate::nocode::computed::is_number_type(t),
                    None => current.is_some_and(Value::is_number),
                };
                let maybe_math = !is_text && (trimmed.contains(['+', '-', '*', '/']) || current.is_some_and(Value::is_number));

                if is_explicit_math || maybe_math {
                    let computed = match current_val {
                        None if uses_current => Err(format!("the stored value '{}' is not a number", current_text)),
                        _ => compute_set_value(col, current_val.unwrap_or_default(), expr_str, ctx, Some(runtime), item_opt),
                    };
                    if let Ok(new_val) = computed {
                        // Enforce minimum validation constraint (e.g. preventing negative inventory)
                        if let Some(validate) = &action.validate
                            && let Some(min) = validate.min.as_ref().and_then(|m| m.get(col))
                            && let min = json_val_to_str(min)
                                .trim()
                                .parse::<Decimal>()
                                .map_err(|_| format!("validate.min of '{}': '{}' is not a number", col, json_val_to_str(min)))?
                            && new_val < min
                        {
                            return Err(match &validate.error_message {
                                Some(m) => interpolate_string_full(m, ctx, Some(runtime), item_opt),
                                None => format!(
                                    "Validation failed on '{}': resulting {} ({}) is below minimum allowed ({})",
                                    target_table, col, new_val, min
                                ),
                            });
                        }
                        update_params.push(decimal_param(new_val));
                        continue;
                    }
                    // A failed calculation is never stored as the text it was written in.
                    let holds_text = !trimmed.is_empty() && matches!(coerce_dbparam(trimmed), DbParam::Str(_));
                    if is_explicit_math || (holds_text && is_numeric) || (!trimmed.is_empty() && !is_text && uses_current) {
                        return Err(format!(
                            "Failed evaluating math expression for '{}': {} ({})",
                            col, expr_str, computed.err().unwrap_or_default()
                        ));
                    }
                }

                // An empty value (e.g. `{record.x}` where x is NULL) into a column whose current
                // value is a number or NULL binds NULL: '' into DOUBLE/INT/DATETIME fails on MySQL
                // strict mode (1265 / 1292) and is meaningless there anyway.
                if trimmed.is_empty()
                    && existing_row.get(col).is_none_or(|v| v.is_null() || v.is_number())
                {
                    update_params.push(DbParam::Null);
                    continue;
                }
                // Otherwise, treat as dynamic string / boolean / null / scalar
                update_params.push(null_if_empty(target_table, col, coerce_dbparam(trimmed)));
            }
            _ => return Err(format!("Set expression for '{}' must be a string, number, or boolean", col)),
        }
    }
    Ok((update_assignments, update_params))
}

/// The cached pages of a table written directly are stale after the commit.
fn touched_table(ctx: &TriggerContext<'_>, table: &str) {
    if let Some(env) = ctx.env {
        let route = crate::registry::route_of_table(table).map_or_else(|| table.to_string(), |(route, _)| route);
        env.effects().touched_routes.push(route);
    }
}

/// Does `expr` contain `name` as a word, outside `{…}` references to other records?
fn mentions(expr: &str, name: &str) -> bool {
    let word = |c: char| c.is_alphanumeric() || c == '_' || c == '.';
    expr.split(|c| !word(c)).any(|w| w.eq_ignore_ascii_case(name))
}

/// Add to an accumulator; an overflow is an error, not a panic.
fn accumulate(runtime: &mut TriggerRuntime, key: &str, value: Decimal) -> Result<(), String> {
    let total = runtime.accumulated.entry(key.to_string()).or_default();
    *total = total.checked_add(value).ok_or_else(|| format!("The total '{}' is out of range", key))?;
    Ok(())
}

/// Debit or credit of a journal row. Empty is 0; anything else must be a number.
fn journal_amount(
    row: &Map<String, Value>,
    field: &str,
    ctx: &TriggerContext<'_>,
    runtime: &TriggerRuntime,
    item: Option<&Map<String, Value>>,
) -> Result<Decimal, String> {
    let text = match row.get(field) {
        None => return Ok(Decimal::ZERO),
        Some(Value::String(s)) => interpolate_value(s, ctx, Some(runtime), item)?,
        Some(other) => json_val_to_str(other),
    };
    match text.trim() {
        "" => Ok(Decimal::ZERO),
        t => t
            .parse()
            .or_else(|_| Decimal::from_scientific(t))
            .map_err(|_| format!("Double-entry balancing: '{}' of a journal row is not a number: '{}'", field, t)),
    }
}

type ActionFuture<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<Option<Map<String, Value>>, String>> + Send + 'a>>;

/// Execute a single trigger action (and recurse if `iterate_detail`).
fn execute_action<'a>(
    db_type: DbType,
    tx: &'a mut (dyn TxStore + 'a),
    action: &'a TriggerAction,
    ctx: &'a TriggerContext<'a>,
    runtime: &'a mut TriggerRuntime,
    item_opt: Option<Map<String, Value>>,
) -> ActionFuture<'a> {
    Box::pin(async move {
        // Evaluate condition guard on individual action if specified
        if let Some(cond) = &action.condition
            && (!evaluate_condition(&action.condition, "on_update", ctx.old_record, ctx.new_record)
                || !expression_holds(Some(cond), ctx, Some(runtime), item_opt.as_ref())?)
            {
                return Ok(item_opt);
            }

        let action_type = action.action_type.to_lowercase();

        match action_type.as_str() {
            // ── 1. Lookup Related Master Data (Dynamic Costing & Account Determination) ──
            "lookup" | "fetch" => {
                let target_table = &action.target_table;
                if target_table.is_empty() {
                    return Err("Action 'lookup' requires 'target_table'".to_string());
                }

                let filter_map = action.filter.as_ref().ok_or_else(|| {
                    format!("Action 'lookup' on '{}' requires 'filter'", target_table)
                })?;

                let (where_sql, filter_params) = action_filter(target_table, filter_map, ctx, runtime, item_opt.as_ref())?;

                let select_sql = format!("SELECT * FROM {} WHERE {}", target_table, where_sql);
                let built_select = crate::database::state::rehydrate_placeholders(
                    &select_sql,
                    db_type.as_str(),
                );

                let rows = tx
                    .raw_sql(&built_select, filter_params)
                    .await
                    .map_err(|e| format!("Error querying record in '{}': {}", target_table, e))?;

                let alias = action
                    .alias
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(target_table);

                if rows.is_empty() {
                    if action.optional == Some(true) {
                        // Known but empty: in a loop the row found for the previous line would stay.
                        runtime.lookups.insert(alias.to_string(), Value::Null);
                        return Ok(item_opt.map(|mut item| {
                            item.insert(alias.to_string(), Value::Null);
                            item
                        }));
                    } else {
                        return Err(format!(
                            "Lookup in table '{}' with filter {:?} returned no record",
                            target_table, filter_map
                        ));
                    }
                }

                let found_row = rows[0].clone();
                runtime.lookups.insert(alias.to_string(), found_row.clone());

                if let Some(mut item) = item_opt {
                    item.insert(alias.to_string(), found_row);
                    return Ok(Some(item));
                }

                Ok(None)
            }

            // ── 2. Accumulate Metrics Across Detail Loops ──────────────────────────
            "accumulate" | "sum" => {
                let source_map = action.accumulate.as_ref().or(action.fields.as_ref());
                if let Some(acc_map) = source_map {
                    for (acc_key, formula_val) in acc_map {
                        let val = eval_formula(
                            formula_val.as_str().unwrap_or(""),
                            &TriggerScope { ctx, runtime: Some(runtime), item: item_opt.as_ref() },
                        )?;
                        accumulate(runtime, acc_key, val)?;
                    }
                }
                Ok(item_opt)
            }

            // ── 3. Iterate Detail (Line Items / BOM) ─────────────────────────────
            "iterate_detail" | "loop_detail" | "for_each_detail" => {
                let parent_schema = ctx.env.map(|e| e.parent_schema);
                let (detail_table, fk_column) = line_source(action, parent_schema)?;
                // The lines as they were before the write, or as they are now.
                let before = ctx.env.filter(|e| e.deleting || wants_old_lines(action));
                let known = before.and_then(|e| e.lines.get(&(detail_table.clone(), fk_column.clone()))).cloned();
                let mut sorted_items = match known {
                    Some(rows) => rows,
                    None if wants_old_lines(action) => Vec::new(),
                    None => {
                        let record = if ctx.new_record.is_empty() { ctx.old_record } else { ctx.new_record };
                        read_lines(&db_type, &mut *tx, parent_schema, (&detail_table, &fk_column), record, ctx.parent_pk).await?
                    }
                };

                // One order for everybody, so that two transactions lock the same rows in the same
                // sequence. Numbers as numbers: "10" sorts before "9".
                sorted_items.sort_by_cached_key(|row| {
                    let id = ["id", "product_id", "item_id"].iter().find_map(|k| row.get(k)).map(json_val_to_str).unwrap_or_default();
                    (id.parse::<i64>().unwrap_or(i64::MAX), id)
                });

                let sub_actions = action.actions.as_deref().unwrap_or(&[]);

                for item in &sorted_items {
                    let mut current_item = item.as_object().cloned().unwrap_or_default();
                    for sub_act in sub_actions {
                        if let Some(updated) = execute_action(db_type.clone(), tx, sub_act, ctx, runtime, Some(current_item.clone())).await? {
                            current_item = updated;
                        }
                    }

                    // Evaluate iteration accumulator if specified on iterate_detail
                    if let Some(accumulate_map) = &action.accumulate {
                        for (acc_key, formula_val) in accumulate_map {
                            let val = eval_formula(
                                formula_val.as_str().unwrap_or(""),
                                &TriggerScope { ctx, runtime: Some(runtime), item: Some(&current_item) },
                            )?;
                            accumulate(runtime, acc_key, val)?;
                        }
                    }
                }
                Ok(item_opt)
            }

            // ── 4. Update (e.g. Deduct Inventory Lot, Fulfill Delivery Order) ─────
            "update" | "decrement" => {
                let target_table = &action.target_table;
                if target_table.is_empty() {
                    return Err("Action 'update' requires 'target_table'".to_string());
                }

                let filter_map = action.filter.as_ref().ok_or_else(|| {
                    format!("Action 'update' on '{}' requires 'filter'", target_table)
                })?;
                let set_map = action.set.as_ref().ok_or_else(|| {
                    format!("Action 'update' on '{}' requires 'set'", target_table)
                })?;

                // Pre-generate sequences if referenced in set values
                for (col, val) in set_map {
                    if let Value::String(s) = val {
                        ensure_sequences(tx, db_type.as_str(), runtime, s, target_table, col).await?;
                    }
                }

                // 1. Build filter WHERE clause with type-coerced parameters
                let (where_sql, filter_params) = action_filter(target_table, filter_map, ctx, runtime, item_opt.as_ref())?;

                // 2. Fetch current record to perform atomic validation & calculation
                let is_atomic = action.atomic.unwrap_or(true);
                let (from_target, lock_clause) = match db_type {
                    DbType::Postgres | DbType::Mysql if is_atomic => (target_table.to_string(), " FOR UPDATE"),
                    DbType::Mssql if is_atomic => (format!("{} WITH (UPDLOCK, ROWLOCK)", target_table), ""),
                    _ => (target_table.to_string(), ""),
                };
                let select_sql = format!("SELECT * FROM {} WHERE {}{}", from_target, where_sql, lock_clause);
                let built_select = crate::database::state::rehydrate_placeholders(
                    &select_sql,
                    db_type.as_str(),
                );

                let rows = tx
                    .raw_sql(&built_select, filter_params.clone())
                    .await
                    .map_err(|e| format!("Error querying record in '{}': {}", target_table, e))?;

                if rows.is_empty() {
                    return Err(format!(
                        "Record not found in '{}' matching filter {:?}",
                        target_table, filter_map
                    ));
                }

                // 3. Compute and write every matched row on its own: `{current} - 1` or a
                //    `validate.min` must see that row's value, not the first one's.
                let schema = crate::registry::schema_of_table(target_table);
                let bump_version = has_column(schema.as_ref(), "version")
                    && !set_map.keys().any(|k| k.eq_ignore_ascii_case("version"));
                let key_columns = schema
                    .as_ref()
                    .map(|s| s.primary_key.columns.clone())
                    .filter(|c| !c.is_empty())
                    .unwrap_or_else(|| vec!["id".to_string()]);
                for row in &rows {
                    let existing_row =
                        row.as_object().ok_or_else(|| format!("Invalid row format returned from '{}'", target_table))?;
                    let (mut assignments, mut params) = resolve_update_set(
                        target_table, set_map, action, existing_row, ctx, runtime, item_opt.as_ref(),
                    )?;
                    if bump_version {
                        assignments.push("version = COALESCE(version, 0) + 1".to_string());
                    }
                    let key: Option<Vec<DbParam>> = key_columns
                        .iter()
                        .map(|c| {
                            let type_data = schema
                                .as_ref()
                                .and_then(|s| s.columns.iter().find(|m| m.name == *c))
                                .map_or("", |m| m.type_data.as_str());
                            let value = existing_row.get(c).filter(|v| !v.is_null())?;
                            Some(crate::nocode::pk_utils::dbparam_from_value_and_type(value, type_data))
                        })
                        .collect();
                    let row_where = match key {
                        Some(key) => {
                            params.extend(key);
                            key_columns.iter().map(|c| format!("{} = ?", c)).collect::<Vec<_>>().join(" AND ")
                        }
                        None if rows.len() == 1 => {
                            params.extend(filter_params.clone());
                            where_sql.clone()
                        }
                        None => {
                            return Err(format!(
                                "Action 'update' on '{}' matched {} rows but the table has no known primary key",
                                target_table,
                                rows.len()
                            ));
                        }
                    };
                    let sql = crate::database::state::rehydrate_placeholders(
                        &format!("UPDATE {} SET {} WHERE {}", target_table, assignments.join(", "), row_where),
                        db_type.as_str(),
                    );
                    tx.raw_sql(&sql, params)
                        .await
                        .map_err(|e| format!("Failed to update '{}': {}", target_table, e))?;
                }

                // CPOB audit trail: diff locked pre-image rows against their post-image.
                let audited = crate::nocode::audit_trail::audit_target_for_table(target_table);
                let dated = schema.as_ref().is_some_and(|s| s.period_lock.is_some());
                let target = audited.clone().or_else(|| dated.then(|| crate::nocode::audit_trail::target_for_table(target_table)).flatten());
                if let Some(t) = target {
                    let after = crate::nocode::audit_trail::reselect_by_pks(tx, &t, &rows)
                        .await
                        .map_err(|e| format!("Error reading '{}': {}", target_table, e))?;
                    if dated {
                        let key = |row: &Value| row.as_object().and_then(|m| crate::nocode::audit_trail::row_pk(m, &t.pk_cols));
                        for old in &rows {
                            let new = after.iter().find(|n| key(n) == key(old)).unwrap_or(old);
                            if let (Some(old), Some(new)) = (old.as_object(), new.as_object()) {
                                crate::nocode::period_lock::check_change(tx, db_type.as_str(), &t.schema, old, new, &[]).await?;
                            }
                        }
                    }
                    if audited.is_some() {
                        audit_trigger_snapshot(tx, &t, &rows, &after, ctx, runtime).await?;
                    }
                }

                touched_table(ctx, target_table);
                Ok(item_opt)
            }

            // ── 5. Insert Record (e.g. Create AR Invoice Draft) ─────────────────
            "insert" | "create_record" => {
                let target_table = &action.target_table;
                if target_table.is_empty() {
                    return Err("Action 'insert' requires 'target_table'".to_string());
                }

                let fields_map = action.fields.as_ref().ok_or_else(|| {
                    format!("Action 'insert' on '{}' requires 'fields'", target_table)
                })?;

                // Pre-generate sequences if referenced in insert fields
                for (col, val) in fields_map {
                    if let Value::String(s) = val {
                        ensure_sequences(tx, db_type.as_str(), runtime, s, target_table, col).await?;
                    }
                }

                let mut cols = Vec::new();
                let mut resolved = Vec::new();
                let mut params = Vec::new();

                for (col, val) in fields_map {
                    cols.push(col.clone());

                    let (resolved_str, param) = match val {
                        Value::String(s) => resolve_template_dbparam(s, ctx, Some(runtime), item_opt.as_ref())?,
                        other => {
                            let s = json_val_to_str(other);
                            let p = coerce_dbparam(&s);
                            (s, p)
                        }
                    };

                    params.push(param);
                    resolved.push(resolved_str);
                }

                trigger_insert_row(&db_type, tx, target_table, &cols, &resolved, params, ctx, runtime).await?;

                touched_table(ctx, target_table);
                Ok(item_opt)
            }

            // ── 6. Insert Batch (e.g. GL Journal Lines) ─────────────────────────
            "insert_batch" | "create_records" => {
                let target_table = &action.target_table;
                if target_table.is_empty() {
                    return Err("Action 'insert_batch' requires 'target_table'".to_string());
                }

                let rows = action.rows.as_deref().unwrap_or(&[]);

                // Pre-generate sequences if referenced in batch rows
                for row_map in rows {
                    for (col, val) in row_map {
                        if let Value::String(s) = val {
                            ensure_sequences(tx, db_type.as_str(), runtime, s, target_table, col).await?;
                        }
                    }
                }

                // ERP Double-Entry Balancing Invariant check (Debit == Credit)
                if let Some(validate) = &action.validate
                    && let Some(bal) = &validate.assert_balanced {
                        let debit_field = &bal.debit_field;
                        let credit_field = &bal.credit_field;
                        let tolerance = bal.tolerance.and_then(Decimal::from_f64_retain).unwrap_or(Decimal::new(1, 3));

                        let (mut total_debit, mut total_credit) = (Decimal::ZERO, Decimal::ZERO);
                        for row_map in rows {
                            for (field, total) in [(debit_field, &mut total_debit), (credit_field, &mut total_credit)] {
                                let amount = journal_amount(row_map, field, ctx, runtime, item_opt.as_ref())?;
                                *total = total.checked_add(amount).ok_or("Double-entry balancing: the total is out of range")?;
                            }
                        }

                        let diff = (total_debit - total_credit).abs();
                        if diff > tolerance {
                            let default_msg = format!(
                                "Double-entry balancing validation failed on '{}': Total debit ({:.2}) does not balance with total credit ({:.2}) [difference: {:.2}]",
                                target_table, total_debit, total_credit, diff
                            );
                            let err_msg = validate
                                .error_message
                                .as_ref()
                                .map(|m| interpolate_string_full(m, ctx, Some(runtime), item_opt.as_ref()))
                                .unwrap_or(default_msg);
                            return Err(err_msg);
                        }
                    }

                for row_map in rows {
                    let mut cols = Vec::new();
                    let mut resolved = Vec::new();
                    let mut params = Vec::new();

                    for (col, val) in row_map {
                        cols.push(col.clone());

                        let (resolved_str, param) = match val {
                            Value::String(s) => resolve_template_dbparam(s, ctx, Some(runtime), item_opt.as_ref())?,
                            other => {
                                let s = json_val_to_str(other);
                                let p = coerce_dbparam(&s);
                                (s, p)
                            }
                        };

                        params.push(param);
                        resolved.push(resolved_str);
                    }

                    trigger_insert_row(&db_type, tx, target_table, &cols, &resolved, params, ctx, runtime)
                        .await
                        .map_err(|e| e.replacen("Failed to insert into", "Failed batch insert into", 1))?;
                }

                touched_table(ctx, target_table);
                Ok(item_opt)
            }

            // ── 7. Create through another route's POST pipeline ──────────────────
            "create_via_route" => {
                let env = ctx
                    .env
                    .ok_or_else(|| "Action 'create_via_route' is not available here".to_string())?;
                let route = action
                    .route
                    .as_deref()
                    .filter(|r| !r.is_empty())
                    .ok_or_else(|| "Action 'create_via_route' requires 'route'".to_string())?;
                let template = action
                    .body
                    .as_ref()
                    .ok_or_else(|| format!("Action 'create_via_route' on '{}' requires 'body'", route))?;
                if env.depth >= MAX_ROUTE_DEPTH {
                    return Err(format!(
                        "create_via_route '{}': more than {} nested creates (trigger loop?)",
                        route, MAX_ROUTE_DEPTH
                    ));
                }
                let schema = crate::registry::schema(route)
                    .ok_or_else(|| format!("create_via_route: route '{}' is not loaded", route))?;

                let mut strings = Vec::new();
                for (col, val) in template {
                    collect_strings(col, val, &mut strings);
                }
                for (col, text) in strings {
                    ensure_sequences(tx, db_type.as_str(), runtime, text, &schema.table, col).await?;
                }
                let mut body = Map::with_capacity(template.len());
                for (col, val) in template {
                    body.insert(col.clone(), resolve_template_json(val, ctx, runtime, item_opt.as_ref())?);
                }

                let reason = trigger_audit_reason(runtime);
                let create = crate::nocode::services::data_create_service::RouteCreate {
                    route,
                    as_caller: action.as_caller == Some(true),
                    // "0" / "system" are audit labels for "no user", not values for created_by_id.
                    actor_id: ctx
                        .actor_id
                        .filter(|s| !matches!(*s, "" | "0" | crate::nocode::scheduler::SYSTEM_ROLE)),
                    request: crate::nocode::repositories::data_create_repo::InsertRequest {
                        route,
                        auth_token: env.auth_token,
                        claims: ctx.claims,
                        audit_ctx: crate::nocode::audit_trail::AuditContext {
                            action: crate::nocode::audit_trail::TRIGGER_ACTIONS.create,
                            actor_id: ctx.actor_id.filter(|s| !s.is_empty()).unwrap_or("0"),
                            actor_custom: runtime.audit.actor_custom.as_deref(),
                            reason: Some(reason.as_str()),
                            request_id: runtime.audit.request_id.as_deref(),
                        },
                        depth: env.depth + 1,
                        scope: match action.as_caller {
                            Some(true) => crate::nocode::row_scope::WriteScope::of(
                                env.state,
                                &schema,
                                ctx.claims,
                                &[(&format!("/{}", route), "POST")],
                            ),
                            _ => Default::default(),
                        },
                    },
                };
                let created = crate::nocode::services::data_create_service::create_in_tx(
                    env.state,
                    tx,
                    &schema,
                    Value::Object(body),
                    &create,
                )
                .await
                .map_err(|e| wrap_error(&format!("create_via_route '{}'", route), &e))?;

                {
                    let mut effects = env.effects();
                    effects.touched_routes.push(route.to_string());
                    effects.touched_routes.extend(
                        crate::registry::line_routes(&schema),
                    );
                    effects.touched_routes.extend(created.touched_routes);
                }
                let alias = action.alias.as_deref().filter(|s| !s.is_empty()).unwrap_or(route);
                runtime.lookups.insert(alias.to_string(), Value::Object(created.data));

                if let Some(set) = &action.then_set_parent {
                    set_parent_columns(tx, set, ctx, runtime, env, item_opt.as_ref()).await?;
                }
                Ok(item_opt)
            }

            // ── 8. Update through another route's PUT pipeline ───────────────────
            "update_via_route" => {
                let env = ctx
                    .env
                    .ok_or_else(|| "Action 'update_via_route' is not available here".to_string())?;
                let route = action
                    .route
                    .as_deref()
                    .filter(|r| !r.is_empty())
                    .ok_or_else(|| "Action 'update_via_route' requires 'route'".to_string())?;
                let (Some(id_template), Some(template)) = (action.id.as_deref(), action.body.as_ref()) else {
                    return Err(format!("Action 'update_via_route' on '{}' requires 'id' and 'body'", route));
                };
                if env.depth >= MAX_ROUTE_DEPTH {
                    return Err(format!(
                        "update_via_route '{}': more than {} nested updates (trigger loop?)",
                        route, MAX_ROUTE_DEPTH
                    ));
                }
                let schema = crate::registry::schema(route)
                    .ok_or_else(|| format!("update_via_route: route '{}' is not loaded", route))?;
                let optional = action.optional == Some(true);
                let id = match resolve_template_json(&Value::String(id_template.to_string()), ctx, runtime, item_opt.as_ref())? {
                    Value::Null => String::new(),
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                if id.trim().is_empty() {
                    return if optional {
                        Ok(item_opt)
                    } else {
                        Err(format!("update_via_route '{}': id '{}' is empty", route, id_template))
                    };
                }

                let mut body = Map::with_capacity(template.len());
                for (col, val) in template {
                    body.insert(col.clone(), resolve_template_json(val, ctx, runtime, item_opt.as_ref())?);
                }
                let reason = trigger_audit_reason(runtime);
                let update = crate::nocode::services::data_update_service::RouteUpdate {
                    route,
                    id: &id,
                    as_caller: action.as_caller == Some(true),
                    decision: None,
                    actor_id: ctx
                        .actor_id
                        .filter(|s| !matches!(*s, "" | "0" | crate::nocode::scheduler::SYSTEM_ROLE)),
                    claims: ctx.claims,
                    auth_token: env.auth_token,
                    audit_ctx: crate::nocode::audit_trail::AuditContext {
                        action: crate::nocode::audit_trail::TRIGGER_ACTIONS.update,
                        actor_id: ctx.actor_id.filter(|s| !s.is_empty()).unwrap_or("0"),
                        actor_custom: runtime.audit.actor_custom.as_deref(),
                        reason: Some(reason.as_str()),
                        request_id: runtime.audit.request_id.as_deref(),
                    },
                    depth: env.depth + 1,
                };
                let updated = crate::nocode::services::data_update_service::update_route_in_tx(
                    env.state,
                    tx,
                    &schema,
                    Value::Object(body),
                    update,
                )
                .await;
                let updated = match updated {
                    Ok(u) => u,
                    Err(e) if optional && e.starts_with(crate::nocode::repositories::data_update_repo::NOT_FOUND_PREFIX) => {
                        return Ok(item_opt);
                    }
                    Err(e) => return Err(wrap_error(&format!("update_via_route '{}'", route), &e)),
                };
                {
                    let mut effects = env.effects();
                    effects.touched_routes.push(route.to_string());
                    effects.touched_routes.extend(
                        crate::registry::line_routes(&schema),
                    );
                    effects.touched_routes.extend(updated.touched_routes);
                }
                let alias = action.alias.as_deref().filter(|s| !s.is_empty()).unwrap_or(route);
                runtime.lookups.insert(alias.to_string(), Value::Object(updated.data));

                if let Some(set) = &action.then_set_parent {
                    set_parent_columns(tx, set, ctx, runtime, env, item_opt.as_ref()).await?;
                }
                Ok(item_opt)
            }

            // ── 9. Delete rows of a table ────────────────────────────────────────
            "delete" => {
                let target_table = &action.target_table;
                let filter = action
                    .filter
                    .as_ref()
                    .filter(|f| !f.is_empty() && !target_table.is_empty())
                    .ok_or_else(|| "Action 'delete' requires 'target_table' and a non-empty 'filter'".to_string())?;
                let (where_sql, params) = action_filter(target_table, filter, ctx, runtime, item_opt.as_ref())?;
                let schema = crate::registry::schema_of_table(target_table);
                let audited = crate::nocode::audit_trail::audit_target_for_table(target_table);
                let mut before = Vec::new();
                let dated = schema.as_ref().filter(|s| s.period_lock.is_some());
                if audited.is_some() || dated.is_some() {
                    let select = crate::nocode::pk_utils::select_for_update_sql(target_table, &where_sql, db_type.as_str());
                    before = tx
                        .raw_sql(&select, params.clone())
                        .await
                        .map_err(|e| format!("Error querying record in '{}': {}", target_table, e))?;
                }
                for row in before.iter().filter_map(Value::as_object) {
                    if let Some(schema) = dated {
                        crate::nocode::period_lock::check(tx, db_type.as_str(), schema, &[row]).await?;
                    }
                }
                let soft = schema.as_ref().is_some_and(|s| s.del.type_delete == "soft") && has_column(schema.as_ref(), "deleted_at");
                let (sql, params) = if soft {
                    let mut sets = vec!["deleted_at = CURRENT_TIMESTAMP".to_string()];
                    let mut all = Vec::new();
                    if has_column(schema.as_ref(), "deleted_by_id") {
                        sets.push("deleted_by_id = ?".into());
                        all.push(ctx.actor_id.filter(|s| !s.is_empty()).map_or(DbParam::Null, coerce_dbparam));
                    }
                    all.extend(params);
                    (format!("UPDATE {} SET {} WHERE {}", target_table, sets.join(", "), where_sql), all)
                } else {
                    (format!("DELETE FROM {} WHERE {}", target_table, where_sql), params)
                };
                tx.raw_execute(&crate::database::state::rehydrate_placeholders(&sql, db_type.as_str()), params)
                    .await
                    .map_err(|e| format!("Failed to delete from '{}': {}", target_table, e))?;
                if let Some(t) = audited {
                    let after = if soft {
                        crate::nocode::audit_trail::reselect_by_pks(tx, &t, &before)
                            .await
                            .map_err(|e| format!("Error recording audit trail: {}", e))?
                    } else {
                        Vec::new()
                    };
                    audit_trigger_snapshot(tx, &t, &before, &after, ctx, runtime).await?;
                }
                if let Some(env) = ctx.env {
                    let route = crate::registry::route_of_table(target_table).map_or_else(|| target_table.clone(), |(route, _)| route);
                    env.effects().touched_routes.push(route);
                }
                Ok(item_opt)
            }

            // ── 10. Delete through another route's DELETE pipeline ───────────────
            "delete_via_route" => {
                let env = ctx.env.ok_or_else(|| "Action 'delete_via_route' is not available here".to_string())?;
                let (Some(route), Some(id_template)) = (action.route.as_deref().filter(|r| !r.is_empty()), action.id.as_deref()) else {
                    return Err("Action 'delete_via_route' requires 'route' and 'id'".to_string());
                };
                if env.depth >= MAX_ROUTE_DEPTH {
                    return Err(format!("delete_via_route '{}': more than {} nested deletes (trigger loop?)", route, MAX_ROUTE_DEPTH));
                }
                let schema = crate::registry::schema(route)
                    .ok_or_else(|| format!("delete_via_route: route '{}' is not loaded", route))?;
                let optional = action.optional == Some(true);
                let id = match resolve_template_json(&Value::String(id_template.to_string()), ctx, runtime, item_opt.as_ref())? {
                    Value::Null => String::new(),
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                if id.trim().is_empty() {
                    return if optional {
                        Ok(item_opt)
                    } else {
                        Err(format!("delete_via_route '{}': id '{}' is empty", route, id_template))
                    };
                }
                let reason = trigger_audit_reason(runtime);
                let delete = crate::nocode::services::data_delete_service::RouteDelete {
                    route,
                    id: &id,
                    as_caller: action.as_caller == Some(true),
                    actor_id: ctx.actor_id.filter(|s| !matches!(*s, "" | "0" | crate::nocode::scheduler::SYSTEM_ROLE)),
                    claims: ctx.claims,
                    auth_token: env.auth_token,
                    audit_ctx: crate::nocode::audit_trail::AuditContext {
                        action: crate::nocode::audit_trail::TRIGGER_ACTIONS.delete,
                        actor_id: ctx.actor_id.filter(|s| !s.is_empty()).unwrap_or("0"),
                        actor_custom: runtime.audit.actor_custom.as_deref(),
                        reason: Some(reason.as_str()),
                        request_id: runtime.audit.request_id.as_deref(),
                    },
                    depth: env.depth + 1,
                };
                match crate::nocode::services::data_delete_service::delete_route_in_tx(env.state, tx, &schema, delete).await {
                    Ok(touched) => {
                        let mut effects = env.effects();
                        effects.touched_routes.push(route.to_string());
                        effects.touched_routes.extend(touched);
                    }
                    Err(e) if optional && e.starts_with(crate::nocode::repositories::data_update_repo::NOT_FOUND_PREFIX) => {}
                    Err(e) => return Err(wrap_error(&format!("delete_via_route '{}'", route), &e)),
                }
                Ok(item_opt)
            }

            // ── 11. Messages, sent by the outbox worker after the commit ─────────
            "email" | "webhook" => {
                let (def, url) = (&action.email, action.url.as_deref().unwrap_or(""));
                for text in def.to.as_slice().iter().chain([&def.subject, &def.text, &def.html]) {
                    ensure_sequences(tx, db_type.as_str(), runtime, text, ctx.parent_table, "").await?;
                }
                let route = crate::registry::route_of_table(ctx.parent_table).map_or_else(|| ctx.parent_table.to_string(), |(route, _)| route);
                let event = action.event.as_deref().filter(|e| !e.trim().is_empty()).unwrap_or(&runtime.trigger_name).to_string();
                let resolve = |token: &str| interpolate_string_full(token, ctx, Some(runtime), item_opt.as_ref());
                if action_type == "email" {
                    match def.render(&resolve)? {
                        Some(job) => crate::nocode::outbox::enqueue_email_in_tx(tx, &route, &event, &job)
                            .await
                            .map_err(|e| format!("Error queueing e-mail: {}", e))?,
                        None => log_output("WARN", "TRIGGER", &runtime.trigger_name, format!("e-mail of {} {} has no recipient", route, ctx.parent_pk), true),
                    }
                    return Ok(item_opt);
                }
                let url = crate::nocode::message::webhook_url(url, &resolve)?;
                let body = match &action.body {
                    Some(template) => {
                        let mut body = Map::with_capacity(template.len());
                        for (key, value) in template {
                            body.insert(key.clone(), resolve_template_json(value, ctx, runtime, item_opt.as_ref())?);
                        }
                        Some(Value::Object(body))
                    }
                    None => None,
                };
                let what = crate::nocode::outbox::Event {
                    route: &route,
                    table: ctx.parent_table,
                    event: &event,
                    id: ctx.parent_pk,
                    actor_id: ctx.actor_id,
                    record: ctx.new_record,
                    old_record: Some(ctx.old_record).filter(|r| !r.is_empty()),
                };
                let target = crate::nocode::outbox::Target { url: &url, headers: &action.headers, secret_env: action.secret_env.as_deref() };
                crate::nocode::outbox::enqueue_direct_in_tx(tx, &what, &target, body)
                    .await
                    .map_err(|e| format!("Error queueing webhook: {}", e))?;
                Ok(item_opt)
            }

            // ── 12. Raw/Parameterized SQL ────────────────────────────────────────
            "sql" => {
                let stmt = action
                    .statement
                    .as_deref()
                    .ok_or_else(|| "Action 'sql' requires 'statement'".to_string())?;

                let mut params = Vec::new();
                if let Some(param_templates) = &action.params {
                    for tmpl in param_templates {
                        let (_, param) = resolve_template_dbparam(tmpl, ctx, Some(runtime), item_opt.as_ref())?;
                        params.push(param);
                    }
                }

                let built_sql = crate::database::state::rehydrate_placeholders(stmt, db_type.as_str());
                tx.raw_sql(&built_sql, params)
                    .await
                    .map_err(|e| format!("Custom SQL action failed: {}", e))?;
                if let Some(env) = ctx.env {
                    env.effects().touched_routes.extend(crate::registry::routes_written_by(stmt));
                }

                Ok(item_opt)
            }

            unsupported => Err(format!("Unsupported action type: '{}'", unsupported)),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Local;

    #[test]
    fn trigger_event_names_are_normalized() {
        assert_eq!(normalize_trigger_event("on_update"), "update");
        assert_eq!(normalize_trigger_event("update"), "update");
        assert_eq!(normalize_trigger_event("ON_UPDATE "), "update");
        assert_eq!(normalize_trigger_event("insert"), "create");
        assert_eq!(normalize_trigger_event("on_create"), "create");
        assert_eq!(normalize_trigger_event("*"), "any");
        assert_eq!(normalize_trigger_event("on_status_change"), "status_change");
    }
    use crate::model::ActionTrigger;

    #[test]
    fn test_evaluate_condition_matches_field_change() {
        let cond = TriggerCondition {
            field: "status".to_string(),
            from: Some(serde_json::json!(["APPROVED", "PENDING"])),
            to: Some(serde_json::json!("SHIPPED")),
            expression: None,
        };

        let mut old_rec = Map::new();
        old_rec.insert("status".to_string(), serde_json::json!("APPROVED"));

        let mut new_rec = Map::new();
        new_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));

        assert!(evaluate_condition(&Some(cond.clone()), "on_update", &old_rec, &new_rec));

        // When old status is not in allowed `from` list
        old_rec.insert("status".to_string(), serde_json::json!("CANCELLED"));
        assert!(!evaluate_condition(&Some(cond.clone()), "on_update", &old_rec, &new_rec));

        // When status didn't change (idempotency check)
        old_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));
        assert!(!evaluate_condition(&Some(cond), "on_update", &old_rec, &new_rec));
    }

    #[test]
    fn test_interpolate_string_parent_and_item() {
        let mut old_rec = Map::new();
        old_rec.insert("customer_id".to_string(), serde_json::json!(3));
        let mut new_rec = old_rec.clone();
        new_rec.insert("total_net".to_string(), serde_json::json!(250000));

        let req_body = serde_json::json!({ "status": "SHIPPED" });
        let ctx = TriggerContext {
            parent_table: "transaction_sales_order",
            parent_pk: "105",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: Some("1"),
            claims: None,
            env: None,
        };

        let mut item = Map::new();
        item.insert("product_id".to_string(), serde_json::json!(12));
        item.insert("qty".to_string(), serde_json::json!(5));

        let tmpl = "UPDATE lot SET qty = qty - {item.qty} WHERE product_id = {item.product_id} AND so = {parent.customer_id}";
        let res = interpolate_string(tmpl, &ctx, Some(&item));
        assert_eq!(res, "UPDATE lot SET qty = qty - 5 WHERE product_id = 12 AND so = 3");
    }

    #[test]
    fn test_compute_set_value_deduction() {
        let old_rec = Map::new();
        let new_rec = Map::new();
        let req_body = serde_json::json!({});
        let ctx = TriggerContext {
            parent_table: "test",
            parent_pk: "1",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: None,
            claims: None,
            env: None,
        };

        let mut item = Map::new();
        item.insert("qty".to_string(), serde_json::json!(5));

        let res = compute_set_value("qty", Decimal::from(100), "qty - {item.qty}", &ctx, None, Some(&item)).unwrap();
        assert_eq!(res, Decimal::from(95));
    }

    // ── Mock TxStore for end-to-end ERP trigger testing ─────────────────────
    struct MockTxStore {
        pub executed_sqls: Vec<(String, Vec<DbParam>)>,
        pub lot_stock_12: f64,
        pub lot_stock_14: f64,
    }

    #[async_trait::async_trait]
    impl TxStore for MockTxStore {
        async fn query(&mut self, q: &crate::storage::ast::Query) -> anyhow::Result<Vec<Value>> {
            if q.collection == "transaction_account_receivable" {
                return Ok(vec![serde_json::json!({
                    "faktur_no": format!("INV/{}/0042", Local::now().format("%Y/%m"))
                })]);
            }
            Ok(vec![])
        }
        async fn insert(&mut self, _collection: &str, doc: Value) -> anyhow::Result<Value> {
            Ok(doc)
        }
        async fn update(&mut self, _collection: &str, _filter: Option<crate::storage::ast::Filter>, _patch: Value) -> anyhow::Result<u64> {
            Ok(1)
        }
        async fn delete(&mut self, _collection: &str, _filter: Option<crate::storage::ast::Filter>) -> anyhow::Result<u64> {
            Ok(0)
        }
        /// No sequence row exists yet: every counter starts from the target table.
        async fn raw_execute(&mut self, sql: &str, params: Vec<DbParam>) -> anyhow::Result<u64> {
            self.executed_sqls.push((sql.to_string(), params));
            Ok(0)
        }
        async fn raw_sql(&mut self, sql: &str, params: Vec<DbParam>) -> anyhow::Result<Vec<Value>> {
            self.executed_sqls.push((sql.to_string(), params.clone()));

            // Detail items for Sales Order
            if sql.contains("SELECT * FROM transaction_sales_order_item") {
                for p in &params {
                    let p_str = match p {
                        DbParam::Str(s) => s.clone(),
                        DbParam::I64(n) => n.to_string(),
                        _ => "".to_string(),
                    };
                    if p_str == "10" {
                        return Ok(vec![serde_json::json!({
                            "id": 10,
                            "sales_order_id": 105,
                            "product_id": 12,
                            "qty": 10,
                            "qty_delivered": 0,
                            "fulfillment_status": "PENDING"
                        })]);
                    }
                }
                return Ok(vec![
                    serde_json::json!({
                        "id": 10,
                        "sales_order_id": 105,
                        "product_id": 12,
                        "product_name": "Paracetamol 500mg",
                        "qty": 5
                    }),
                    serde_json::json!({
                        "id": 11,
                        "sales_order_id": 105,
                        "product_id": 14,
                        "product_name": "Amoxicillin 500mg",
                        "qty": 10
                    }),
                ]);
            }

            // Master Product lookup
            if sql.contains("SELECT * FROM master_product") {
                for p in &params {
                    let p_str = match p {
                        DbParam::Str(s) => s.clone(),
                        DbParam::I64(n) => n.to_string(),
                        _ => "".to_string(),
                    };
                    if p_str == "12" {
                        return Ok(vec![serde_json::json!({
                            "id": 12,
                            "name": "Paracetamol 500mg",
                            "cost_price": 12000,
                            "cogs_account_code": "5101",
                            "inventory_account_code": "1103"
                        })]);
                    }
                    if p_str == "14" {
                        return Ok(vec![serde_json::json!({
                            "id": 14,
                            "name": "Amoxicillin 500mg",
                            "cost_price": 15000,
                            "cogs_account_code": "5101",
                            "inventory_account_code": "1103"
                        })]);
                    }
                }
            }

            // Detail items for Delivery Order
            if sql.contains("SELECT * FROM transaction_delivery_order_item") {
                return Ok(vec![
                    serde_json::json!({
                        "id": 1,
                        "delivery_order_id": 501,
                        "sales_order_item_id": 10,
                        "product_id": 12,
                        "qty_shipped": 5,
                        "qty_ordered": 10
                    })
                ]);
            }

            // Current inventory lot stock query
            if sql.contains("SELECT * FROM transaction_product_lot") {
                for p in &params {
                    let p_str = match p {
                        DbParam::Str(s) => s.clone(),
                        DbParam::I64(n) => n.to_string(),
                        _ => "".to_string(),
                    };
                    if p_str == "12" {
                        return Ok(vec![serde_json::json!({
                            "id": 1,
                            "product_id": 12,
                            "qty": self.lot_stock_12,
                        })]);
                    }
                    if p_str == "14" {
                        return Ok(vec![serde_json::json!({
                            "id": 2,
                            "product_id": 14,
                            "qty": self.lot_stock_14,
                        })]);
                    }
                }
            }

            Ok(vec![])
        }
        async fn commit(self: Box<Self>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn rollback(self: Box<Self>) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_sales_order_fulfillment_end_to_end() {
        let trigger_json = r#"{
            "name": "sales_order_fulfillment",
            "event": "on_update",
            "condition": {
                "field": "status",
                "from": ["APPROVED", "PENDING"],
                "to": "SHIPPED"
            },
            "actions": [
                {
                    "name": "deduct_inventory_stock",
                    "type": "iterate_detail",
                    "detail_table": "transaction_sales_order_item",
                    "foreign_key": "sales_order_id",
                    "actions": [
                        {
                            "type": "update",
                            "target_table": "transaction_product_lot",
                            "filter": { "product_id": "{item.product_id}" },
                            "set": { "qty": "qty - {item.qty}" },
                            "validate": { "min": { "qty": 0 } }
                        }
                    ]
                },
                {
                    "name": "generate_ar_invoice",
                    "type": "insert",
                    "target_table": "transaction_account_receivable",
                    "fields": {
                        "customer_id": "{parent.customer_id}",
                        "total_receivable": "{parent.total_net}",
                        "status": "UNPAID"
                    }
                },
                {
                    "name": "post_gl_entries",
                    "type": "insert_batch",
                    "target_table": "transaction_general_ledger_line",
                    "rows": [
                        {
                            "account_code": "1103",
                            "account_name": "Accounts Receivable (AR)",
                            "debit": "{parent.total_net}",
                            "credit": 0
                        },
                        {
                            "account_code": "4101",
                            "account_name": "Sales Revenue",
                            "debit": 0,
                            "credit": "{parent.total_net}"
                        }
                    ]
                }
            ]
        }"#;

        let trigger: ActionTrigger = serde_json::from_str(trigger_json).unwrap();
        let schema = TableSchema {
            table: "transaction_sales_order".to_string(),
            action_triggers: vec![trigger],
            ..Default::default()
        };

        let mut old_rec = Map::new();
        old_rec.insert("id".to_string(), serde_json::json!(105));
        old_rec.insert("status".to_string(), serde_json::json!("APPROVED"));
        old_rec.insert("customer_id".to_string(), serde_json::json!(3));
        old_rec.insert("total_net".to_string(), serde_json::json!(250000));

        let mut new_rec = old_rec.clone();
        new_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));

        let req_body = serde_json::json!({ "status": "SHIPPED" });
        let ctx = TriggerContext {
            parent_table: "transaction_sales_order",
            parent_pk: "105",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: Some("1"),
            claims: None,
            env: None,
        };

        let mut mock_tx = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 100.0,
            lot_stock_14: 50.0,
        };

        let res = execute_triggers(DbType::Sqlite, &mut mock_tx, &schema, &ctx, "on_update").await;
        assert!(res.is_ok(), "Trigger execution should succeed: {:?}", res.err());
        let executed = res.unwrap();
        assert_eq!(executed, vec!["sales_order_fulfillment"]);

        // Verify SQL queries executed:
        // 1. SELECT items from detail
        assert!(mock_tx.executed_sqls.iter().any(|(s, _)| s.contains("SELECT * FROM transaction_sales_order_item")));

        // 2. Stock deductions: lot 12 deducted from 100 -> 95, lot 14 deducted from 50 -> 40
        let updates: Vec<&(String, Vec<DbParam>)> = mock_tx.executed_sqls.iter()
            .filter(|(s, _)| s.contains("UPDATE transaction_product_lot"))
            .collect();
        assert_eq!(updates.len(), 2, "Should execute 2 lot stock updates (1 per item)");

        // Product 12 lot update (95)
        let has_update_12 = updates.iter().any(|(_, params)| {
            params.iter().any(|p| match p { DbParam::I64(n) => *n == 95, DbParam::F64(f) => *f == 95.0, _ => false })
        });
        assert!(has_update_12, "Lot 12 should be updated to 95");

        // Product 14 lot update (40)
        let has_update_14 = updates.iter().any(|(_, params)| {
            params.iter().any(|p| match p { DbParam::I64(n) => *n == 40, DbParam::F64(f) => *f == 40.0, _ => false })
        });
        assert!(has_update_14, "Lot 14 should be updated to 40");

        // 3. AR invoice creation
        let ar_inserts: Vec<&(String, Vec<DbParam>)> = mock_tx.executed_sqls.iter()
            .filter(|(s, _)| s.contains("INSERT INTO transaction_account_receivable"))
            .collect();
        assert_eq!(ar_inserts.len(), 1, "Should create 1 AR invoice draft");
        let ar_has_total = ar_inserts[0].1.iter().any(|p| match p { DbParam::I64(n) => *n == 250000, _ => false });
        assert!(ar_has_total, "AR invoice should have total 250000");

        // 4. GL Journal entries
        let gl_inserts: Vec<&(String, Vec<DbParam>)> = mock_tx.executed_sqls.iter()
            .filter(|(s, _)| s.contains("INSERT INTO transaction_general_ledger_line"))
            .collect();
        assert_eq!(gl_inserts.len(), 2, "Should post 2 GL journal lines (debit & credit)");
    }

    #[tokio::test]
    async fn test_sales_order_fulfillment_fails_on_insufficient_stock() {
        let trigger_json = r#"{
            "name": "sales_order_fulfillment",
            "event": "on_update",
            "condition": {
                "field": "status",
                "to": "SHIPPED"
            },
            "actions": [
                {
                    "type": "iterate_detail",
                    "detail_table": "transaction_sales_order_item",
                    "actions": [
                        {
                            "type": "update",
                            "target_table": "transaction_product_lot",
                            "filter": { "product_id": "{item.product_id}" },
                            "set": { "qty": "qty - {item.qty}" },
                            "validate": { "min": { "qty": 0 } }
                        }
                    ]
                }
            ]
        }"#;

        let trigger: ActionTrigger = serde_json::from_str(trigger_json).unwrap();
        let schema = TableSchema {
            table: "transaction_sales_order".to_string(),
            action_triggers: vec![trigger],
            ..Default::default()
        };

        let mut old_rec = Map::new();
        old_rec.insert("status".to_string(), serde_json::json!("APPROVED"));
        let mut new_rec = old_rec.clone();
        new_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));

        let req_body = serde_json::json!({ "status": "SHIPPED" });
        let ctx = TriggerContext {
            parent_table: "transaction_sales_order",
            parent_pk: "105",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: None,
            claims: None,
            env: None,
        };

        // Insufficient stock: lot 12 has only 2 items in stock, but order item requires 5
        let mut mock_tx = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 2.0,
            lot_stock_14: 50.0,
        };

        let res = execute_triggers(DbType::Sqlite, &mut mock_tx, &schema, &ctx, "on_update").await;
        assert!(res.is_err(), "Trigger execution must fail when stock is insufficient");
        let err_msg = res.unwrap_err();
        assert!(err_msg.contains("Validation failed on 'transaction_product_lot'"), "Error should mention validation failure: {}", err_msg);
    }

    #[actix_web::test]
    async fn test_gl_posting_fails_on_unbalanced_double_entry() {
        let trigger_json = r#"{
            "name": "auto_gl",
            "event": "on_update",
            "condition": {
                "field": "status",
                "to": "SHIPPED"
            },
            "actions": [
                {
                    "type": "insert_batch",
                    "target_table": "transaction_general_ledger_line",
                    "validate": {
                        "assert_balanced": {
                            "debit_field": "debit",
                            "credit_field": "credit"
                        }
                    },
                    "rows": [
                        { "account_code": "1103", "debit": 250000, "credit": 0 },
                        { "account_code": "4101", "debit": 0, "credit": 200000 }
                    ]
                }
            ]
        }"#;

        let trigger: ActionTrigger = serde_json::from_str(trigger_json).unwrap();
        let schema = TableSchema {
            table: "transaction_sales_order".to_string(),
            action_triggers: vec![trigger],
            ..Default::default()
        };

        let mut old_rec = Map::new();
        old_rec.insert("status".to_string(), serde_json::json!("APPROVED"));
        let mut new_rec = old_rec.clone();
        new_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));

        let req_body = serde_json::json!({ "status": "SHIPPED" });
        let ctx = TriggerContext {
            parent_table: "transaction_sales_order",
            parent_pk: "105",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: None,
            claims: None,
            env: None,
        };

        let mut mock_tx = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 100.0,
            lot_stock_14: 100.0,
        };

        let res = execute_triggers(DbType::Sqlite, &mut mock_tx, &schema, &ctx, "on_update").await;
        assert!(res.is_err(), "Trigger execution must fail when GL is unbalanced");
        let err = res.unwrap_err();
        assert!(err.contains("Double-entry balancing validation failed"), "Error: {}", err);
    }

    #[actix_web::test]
    async fn test_gl_posting_succeeds_on_balanced_double_entry() {
        let trigger_json = r#"{
            "name": "auto_gl",
            "event": "on_update",
            "condition": {
                "field": "status",
                "to": "SHIPPED"
            },
            "actions": [
                {
                    "type": "insert_batch",
                    "target_table": "transaction_general_ledger_line",
                    "validate": {
                        "assert_balanced": {
                            "debit_field": "debit",
                            "credit_field": "credit"
                        }
                    },
                    "rows": [
                        { "account_code": "1103", "debit": 250000, "credit": 0 },
                        { "account_code": "4101", "debit": 0, "credit": 250000 }
                    ]
                }
            ]
        }"#;

        let trigger: ActionTrigger = serde_json::from_str(trigger_json).unwrap();
        let schema = TableSchema {
            table: "transaction_sales_order".to_string(),
            action_triggers: vec![trigger],
            ..Default::default()
        };

        let mut old_rec = Map::new();
        old_rec.insert("status".to_string(), serde_json::json!("APPROVED"));
        let mut new_rec = old_rec.clone();
        new_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));

        let req_body = serde_json::json!({ "status": "SHIPPED" });
        let ctx = TriggerContext {
            parent_table: "transaction_sales_order",
            parent_pk: "105",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: None,
            claims: None,
            env: None,
        };

        let mut mock_tx = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 100.0,
            lot_stock_14: 100.0,
        };

        let res = execute_triggers(DbType::Sqlite, &mut mock_tx, &schema, &ctx, "on_update").await;
        assert!(res.is_ok(), "Trigger execution must succeed when GL is balanced: {:?}", res.err());
    }

    #[test]
    fn test_interpolate_string_with_calc_and_nested_properties() {
        let mut old_rec = Map::new();
        old_rec.insert("customer_id".to_string(), serde_json::json!(3));
        let mut new_rec = old_rec.clone();
        new_rec.insert("subtotal".to_string(), serde_json::json!(200000));

        let req_body = serde_json::json!({});
        let ctx = TriggerContext {
            parent_table: "transaction_sales_order",
            parent_pk: "105",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: None,
            claims: None,
            env: None,
        };

        let mut item = Map::new();
        item.insert("qty".to_string(), serde_json::json!(5));
        item.insert("product".to_string(), serde_json::json!({
            "cost_price": 12000,
            "cogs_account_code": "5101"
        }));

        let mut runtime = TriggerRuntime::default();
        runtime.accumulated.insert("total_cogs".to_string(), Decimal::from(60000));

        // 1. Nested lookup property
        let res1 = interpolate_string_full("COGS Account: {product.cogs_account_code}", &ctx, Some(&runtime), Some(&item));
        assert_eq!(res1, "COGS Account: 5101");

        // 2. Dynamic formula calculation without braces
        let res2 = interpolate_string_full("Line COGS: {calc: item.qty * product.cost_price}", &ctx, Some(&runtime), Some(&item));
        assert_eq!(res2, "Line COGS: 60000");

        // 3. Dynamic formula with inner braces
        let res3 = interpolate_string_full("Line COGS: {calc: {item.qty} * {product.cost_price}}", &ctx, Some(&runtime), Some(&item));
        assert_eq!(res3, "Line COGS: 60000");

        // 4. Tax calculation on parent
        let res4 = interpolate_string_full("Tax: {calc: parent.subtotal * 0.11}", &ctx, Some(&runtime), Some(&item));
        assert_eq!(res4, "Tax: 22000");

        // 5. Reading accumulator
        let res5 = interpolate_string_full("Total COGS: {acc.total_cogs}", &ctx, Some(&runtime), Some(&item));
        assert_eq!(res5, "Total COGS: 60000");
    }

    #[test]
    fn test_conditional_if_token_evaluation() {
        let old_rec = Map::new();
        let new_rec = Map::new();
        let req_body = serde_json::json!({});
        let ctx = TriggerContext {
            parent_table: "test",
            parent_pk: "1",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: None,
            claims: None,
            env: None,
        };

        let mut item = Map::new();
        item.insert("qty".to_string(), serde_json::json!(10));
        item.insert("qty_shipped".to_string(), serde_json::json!(6));

        // When qty_shipped < qty
        let res1 = interpolate_string_full(
            "Status: {if: item.qty_shipped >= item.qty ? 'COMPLETED' : 'PARTIALLY_SHIPPED'}",
            &ctx,
            None,
            Some(&item),
        );
        assert_eq!(res1, "Status: PARTIALLY_SHIPPED");

        // When qty_shipped == qty
        item.insert("qty_shipped".to_string(), serde_json::json!(10));
        let res2 = interpolate_string_full(
            "Status: {if: item.qty_shipped >= item.qty ? 'COMPLETED' : 'PARTIALLY_SHIPPED'}",
            &ctx,
            None,
            Some(&item),
        );
        assert_eq!(res2, "Status: COMPLETED");
    }

    #[tokio::test]
    async fn test_dynamic_cogs_lookup_and_gl_posting_end_to_end() {
        let trigger_json = r#"{
            "name": "sales_order_fulfillment_dynamic",
            "event": "on_update",
            "condition": {
                "field": "status",
                "to": "SHIPPED"
            },
            "actions": [
                {
                    "name": "process_details",
                    "type": "iterate_detail",
                    "detail_table": "transaction_sales_order_item",
                    "foreign_key": "sales_order_id",
                    "accumulate": {
                        "total_cogs": "{calc: item.qty * product.cost_price}"
                    },
                    "actions": [
                        {
                            "name": "lookup_master_product",
                            "type": "lookup",
                            "target_table": "master_product",
                            "as": "product",
                            "filter": { "id": "{item.product_id}" }
                        },
                        {
                            "name": "deduct_stock",
                            "type": "update",
                            "target_table": "transaction_product_lot",
                            "filter": { "product_id": "{item.product_id}" },
                            "set": { "qty": "qty - {item.qty}" },
                            "validate": { "min": { "qty": 0 } }
                        }
                    ]
                },
                {
                    "name": "post_cogs_gl_journal",
                    "type": "insert_batch",
                    "target_table": "transaction_general_ledger_line",
                    "validate": {
                        "assert_balanced": {
                            "debit_field": "debit",
                            "credit_field": "credit"
                        }
                    },
                    "rows": [
                        {
                            "account_code": "5101",
                            "account_name": "Cost of Goods Sold (COGS)",
                            "debit": "{acc.total_cogs}",
                            "credit": 0
                        },
                        {
                            "account_code": "1103",
                            "account_name": "Merchandise Inventory",
                            "debit": 0,
                            "credit": "{acc.total_cogs}"
                        }
                    ]
                },
                {
                    "name": "generate_tax_invoice",
                    "type": "insert",
                    "target_table": "transaction_account_receivable",
                    "fields": {
                        "customer_id": "{parent.customer_id}",
                        "subtotal": "{parent.total_net}",
                        "tax_amount": "{calc: parent.total_net * 0.11}",
                        "grand_total": "{calc: parent.total_net * 1.11}",
                        "status": "UNPAID"
                    }
                }
            ]
        }"#;

        let trigger: ActionTrigger = serde_json::from_str(trigger_json).unwrap();
        let schema = TableSchema {
            table: "transaction_sales_order".to_string(),
            action_triggers: vec![trigger],
            ..Default::default()
        };

        let mut old_rec = Map::new();
        old_rec.insert("id".to_string(), serde_json::json!(105));
        old_rec.insert("status".to_string(), serde_json::json!("APPROVED"));
        old_rec.insert("customer_id".to_string(), serde_json::json!(3));
        old_rec.insert("total_net".to_string(), serde_json::json!(250000));

        let mut new_rec = old_rec.clone();
        new_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));

        let req_body = serde_json::json!({ "status": "SHIPPED" });
        let ctx = TriggerContext {
            parent_table: "transaction_sales_order",
            parent_pk: "105",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: Some("1"),
            claims: None,
            env: None,
        };

        let mut mock_tx = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 100.0,
            lot_stock_14: 50.0,
        };

        let res = execute_triggers(DbType::Sqlite, &mut mock_tx, &schema, &ctx, "on_update").await;
        assert!(res.is_ok(), "Dynamic COGS trigger should succeed: {:?}", res.err());

        // Calculation check:
        // Item 1: Product 12, qty 5 * cost_price 12000 = 60000
        // Item 2: Product 14, qty 10 * cost_price 15000 = 150000
        // Expected total_cogs = 210000

        // Verify GL Lines had exact dynamic total_cogs of 210000
        let gl_inserts: Vec<&(String, Vec<DbParam>)> = mock_tx.executed_sqls.iter()
            .filter(|(s, _)| s.contains("INSERT INTO transaction_general_ledger_line"))
            .collect();
        assert_eq!(gl_inserts.len(), 2, "Should insert 2 GL journal rows");
        let has_cogs_debit = gl_inserts[0].1.iter().any(|p| match p { DbParam::I64(n) => *n == 210000, _ => false });
        assert!(has_cogs_debit, "COGS GL line must have debit 210000 calculated dynamically");
        let has_inventory_credit = gl_inserts[1].1.iter().any(|p| match p { DbParam::I64(n) => *n == 210000, _ => false });
        assert!(has_inventory_credit, "Inventory GL line must have credit 210000 calculated dynamically");

        // Verify AR Invoice had calculated tax: 250000 * 0.11 = 27500, grand total = 277500
        let ar_inserts: Vec<&(String, Vec<DbParam>)> = mock_tx.executed_sqls.iter()
            .filter(|(s, _)| s.contains("INSERT INTO transaction_account_receivable"))
            .collect();
        assert_eq!(ar_inserts.len(), 1, "Should insert 1 AR invoice");
        let has_tax = ar_inserts[0].1.iter().any(|p| match p { DbParam::I64(n) => *n == 27500, _ => false });
        assert!(has_tax, "AR invoice must have tax calculated as 27500");
        let has_grand_total = ar_inserts[0].1.iter().any(|p| match p { DbParam::I64(n) => *n == 277500, _ => false });
        assert!(has_grand_total, "AR invoice must have grand total calculated as 277500");
    }

    #[tokio::test]
    async fn test_two_step_delivery_partial_fulfillment() {
        let trigger_json = r#"{
            "name": "confirm_delivery_order",
            "event": "on_update",
            "condition": {
                "field": "status",
                "to": "CONFIRMED"
            },
            "actions": [
                {
                    "name": "process_delivery_items",
                    "type": "iterate_detail",
                    "detail_table": "transaction_delivery_order_item",
                    "foreign_key": "delivery_order_id",
                    "actions": [
                        {
                            "name": "update_sales_order_item_progress",
                            "type": "update",
                            "target_table": "transaction_sales_order_item",
                            "filter": { "id": "{item.sales_order_item_id}" },
                            "set": {
                                "qty_delivered": "qty_delivered + {item.qty_shipped}"
                            }
                        }
                    ]
                }
            ]
        }"#;

        let trigger: ActionTrigger = serde_json::from_str(trigger_json).unwrap();
        let schema = TableSchema {
            table: "transaction_delivery_order".to_string(),
            action_triggers: vec![trigger],
            ..Default::default()
        };

        let mut old_rec = Map::new();
        old_rec.insert("id".to_string(), serde_json::json!(501));
        old_rec.insert("status".to_string(), serde_json::json!("DRAFT"));

        let mut new_rec = old_rec.clone();
        new_rec.insert("status".to_string(), serde_json::json!("CONFIRMED"));

        let req_body = serde_json::json!({ "status": "CONFIRMED" });
        let ctx = TriggerContext {
            parent_table: "transaction_delivery_order",
            parent_pk: "501",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: None,
            claims: None,
            env: None,
        };

        let mut mock_tx = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 100.0,
            lot_stock_14: 100.0,
        };

        let res = execute_triggers(DbType::Sqlite, &mut mock_tx, &schema, &ctx, "on_update").await;
        assert!(res.is_ok(), "Delivery order confirmation trigger should succeed: {:?}", res.err());

        // Verify update to sales order item: qty_delivered was 0, ships 5 -> updated to 5
        let so_updates: Vec<&(String, Vec<DbParam>)> = mock_tx.executed_sqls.iter()
            .filter(|(s, _)| s.contains("UPDATE transaction_sales_order_item"))
            .collect();
        assert_eq!(so_updates.len(), 1, "Should update Sales Order item fulfillment");
        let has_qty_5 = so_updates[0].1.iter().any(|p| match p { DbParam::I64(n) => *n == 5, _ => false });
        assert!(has_qty_5, "Sales Order item qty_delivered should be incremented to 5");
    }

    #[test]
    fn test_parse_sequence_pattern_and_date_tokens() {
        let pattern = "INV/{YYYY}/{MM}/{0000ID}";
        let (prefix, width, suffix) = parse_sequence_pattern(pattern);
        let now = Local::now();
        let expected_prefix = format!("INV/{}/{}/", now.format("%Y"), now.format("%m"));
        assert_eq!(prefix, expected_prefix);
        assert_eq!(width, 4);
        assert_eq!(suffix, "");

        let pattern_with_suffix = "JV/{YYYY}/{000ID}-TEST";
        let (prefix2, width2, suffix2) = parse_sequence_pattern(pattern_with_suffix);
        assert_eq!(prefix2, format!("JV/{}/", now.format("%Y")));
        assert_eq!(width2, 3);
        assert_eq!(suffix2, "-TEST");
    }

    #[test]
    fn test_coerce_dbparam_preserves_data_types() {
        // Integer
        match coerce_dbparam("105") {
            DbParam::I64(n) => assert_eq!(n, 105),
            other => panic!("Expected I64, got {:?}", other),
        }

        // Float
        match coerce_dbparam("12500.50") {
            DbParam::F64(f) => assert!((f - 12500.50).abs() < 1e-6),
            other => panic!("Expected F64, got {:?}", other),
        }

        // Date string must NOT be parsed as number or subtraction!
        match coerce_dbparam("2026-09-06") {
            DbParam::Str(s) => assert_eq!(s, "2026-09-06"),
            other => panic!("Expected Str for date, got {:?}", other),
        }

        // Boolean
        match coerce_dbparam("true") {
            DbParam::Bool(b) => assert!(b),
            other => panic!("Expected Bool, got {:?}", other),
        }

        // String text
        match coerce_dbparam("SHIPPED") {
            DbParam::Str(s) => assert_eq!(s, "SHIPPED"),
            other => panic!("Expected Str, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_trigger_update_supports_non_numeric_and_status_and_dates() {
        let trigger_json = r#"{
            "name": "close_sales_order_and_stamp_date",
            "event": "on_update",
            "condition": {
                "field": "status",
                "to": "COMPLETED"
            },
            "actions": [
                {
                    "name": "update_target_status_and_date",
                    "type": "update",
                    "target_table": "transaction_sales_order_item",
                    "filter": { "sales_order_id": "{parent.id}" },
                    "set": {
                        "fulfillment_status": "FULFILLED",
                        "completed_at": "{now:YYYY-MM-DD}",
                        "is_active": false
                    }
                }
            ]
        }"#;

        let trigger: ActionTrigger = serde_json::from_str(trigger_json).unwrap();
        let schema = TableSchema {
            table: "transaction_sales_order".to_string(),
            action_triggers: vec![trigger],
            ..Default::default()
        };

        let mut old_rec = Map::new();
        old_rec.insert("id".to_string(), serde_json::json!(105));
        old_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));

        let mut new_rec = old_rec.clone();
        new_rec.insert("status".to_string(), serde_json::json!("COMPLETED"));

        let req_body = serde_json::json!({ "status": "COMPLETED" });
        let ctx = TriggerContext {
            parent_table: "transaction_sales_order",
            parent_pk: "105",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: None,
            claims: None,
            env: None,
        };

        let mut mock_tx = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 100.0,
            lot_stock_14: 100.0,
        };

        let res = execute_triggers(DbType::Postgres, &mut mock_tx, &schema, &ctx, "on_update").await;
        assert!(res.is_ok(), "Non-numeric update action must succeed without crash: {:?}", res.err());

        // Verify UPDATE query was executed with string, date, and bool params
        let updates: Vec<&(String, Vec<DbParam>)> = mock_tx.executed_sqls.iter()
            .filter(|(s, _)| s.contains("UPDATE transaction_sales_order_item"))
            .collect();
        assert_eq!(updates.len(), 2, "Should update each of the 2 matching rows");

        let params = &updates[0].1;
        let has_fulfilled = params.iter().any(|p| match p { DbParam::Str(s) => s == "FULFILLED", _ => false });
        assert!(has_fulfilled, "Must bind 'FULFILLED' string parameter");

        let today = Local::now().format("%Y-%m-%d").to_string();
        let has_today = params.iter().any(|p| match p { DbParam::Str(s) => s == &today, _ => false });
        assert!(has_today, "Must bind today's date formatted as string");

        let has_false = params.iter().any(|p| match p { DbParam::Bool(b) => !*b, _ => false });
        assert!(has_false, "Must bind boolean false parameter");
    }

    #[tokio::test]
    async fn test_trigger_running_sequence_generation_and_shared_reference() {
        let trigger_json = r#"{
            "name": "generate_invoice_and_journal_with_sequence",
            "event": "on_update",
            "condition": {
                "field": "status",
                "to": "SHIPPED"
            },
            "actions": [
                {
                    "name": "create_ar_invoice_with_sequence",
                    "type": "insert",
                    "target_table": "transaction_account_receivable",
                    "fields": {
                        "faktur_no": "{seq:AR_INVOICE:INV/{YYYY}/{MM}/{0000ID}}",
                        "total_amount": 250000
                    }
                },
                {
                    "name": "post_matching_gl_journal",
                    "type": "insert_batch",
                    "target_table": "transaction_general_ledger_line",
                    "rows": [
                        {
                            "voucher_no": "{seq:AR_INVOICE}",
                            "debit": 250000,
                            "credit": 0
                        },
                        {
                            "voucher_no": "{seq:AR_INVOICE}",
                            "debit": 0,
                            "credit": 250000
                        }
                    ]
                }
            ]
        }"#;

        let trigger: ActionTrigger = serde_json::from_str(trigger_json).unwrap();
        let schema = TableSchema {
            table: "transaction_sales_order".to_string(),
            action_triggers: vec![trigger],
            ..Default::default()
        };

        let mut old_rec = Map::new();
        old_rec.insert("id".to_string(), serde_json::json!(105));
        old_rec.insert("status".to_string(), serde_json::json!("APPROVED"));

        let mut new_rec = old_rec.clone();
        new_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));

        let req_body = serde_json::json!({ "status": "SHIPPED" });
        let ctx = TriggerContext {
            parent_table: "transaction_sales_order",
            parent_pk: "105",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: None,
            claims: None,
            env: None,
        };

        let mut mock_tx = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 100.0,
            lot_stock_14: 100.0,
        };

        let res = execute_triggers(DbType::Postgres, &mut mock_tx, &schema, &ctx, "on_update").await;
        assert!(res.is_ok(), "Trigger with sequence generation should succeed: {:?}", res.err());

        // Expected sequence derived from the latest number of this month in the mock (0042) + 1
        let now = Local::now();
        let expected_seq = format!("INV/{}/{}/0043", now.format("%Y"), now.format("%m"));

        // Verify AR Invoice insert received the generated sequence number
        let ar_inserts: Vec<&(String, Vec<DbParam>)> = mock_tx.executed_sqls.iter()
            .filter(|(s, _)| s.contains("INSERT INTO transaction_account_receivable"))
            .collect();
        assert_eq!(ar_inserts.len(), 1);
        let ar_has_seq = ar_inserts[0].1.iter().any(|p| match p { DbParam::Str(s) => s == &expected_seq, _ => false });
        assert!(ar_has_seq, "AR Invoice must have generated sequence '{}'", expected_seq);

        // Verify GL Journal inserts shared the EXACT SAME voucher number
        let gl_inserts: Vec<&(String, Vec<DbParam>)> = mock_tx.executed_sqls.iter()
            .filter(|(s, _)| s.contains("INSERT INTO transaction_general_ledger_line"))
            .collect();
        assert_eq!(gl_inserts.len(), 2);
        for ins in &gl_inserts {
            let gl_has_seq = ins.1.iter().any(|p| match p { DbParam::Str(s) => s == &expected_seq, _ => false });
            assert!(gl_has_seq, "GL line must reuse shared voucher number '{}'", expected_seq);
        }
    }

    #[tokio::test]
    async fn test_mssql_concurrency_lock_hint_syntax() {
        let trigger_json = r#"{
            "name": "mssql_lock_test",
            "event": "on_update",
            "condition": { "field": "status", "to": "SHIPPED" },
            "actions": [
                {
                    "name": "deduct_stock_mssql",
                    "type": "update",
                    "target_table": "transaction_product_lot",
                    "atomic": true,
                    "filter": { "product_id": 12 },
                    "set": { "qty": "qty - 5" }
                }
            ]
        }"#;

        let trigger: ActionTrigger = serde_json::from_str(trigger_json).unwrap();
        let schema = TableSchema {
            table: "transaction_sales_order".to_string(),
            action_triggers: vec![trigger],
            ..Default::default()
        };

        let mut old_rec = Map::new();
        old_rec.insert("status".to_string(), serde_json::json!("APPROVED"));
        let mut new_rec = old_rec.clone();
        new_rec.insert("status".to_string(), serde_json::json!("SHIPPED"));
        let req_body = serde_json::json!({ "status": "SHIPPED" });
        let ctx = TriggerContext {
            parent_table: "transaction_sales_order",
            parent_pk: "105",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: None,
            claims: None,
            env: None,
        };

        // 1. Run with MSSQL
        let mut mock_tx_mssql = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 100.0,
            lot_stock_14: 100.0,
        };
        let res_mssql = execute_triggers(DbType::Mssql, &mut mock_tx_mssql, &schema, &ctx, "on_update").await;
        assert!(res_mssql.is_ok());
        let mssql_select = mock_tx_mssql.executed_sqls.iter().find(|(s, _)| s.contains("SELECT * FROM transaction_product_lot")).unwrap();
        assert!(mssql_select.0.contains("WITH (UPDLOCK, ROWLOCK)"), "MSSQL must include table hint WITH (UPDLOCK, ROWLOCK)");

        // 2. Run with Postgres
        let mut mock_tx_pg = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 100.0,
            lot_stock_14: 100.0,
        };
        let res_pg = execute_triggers(DbType::Postgres, &mut mock_tx_pg, &schema, &ctx, "on_update").await;
        assert!(res_pg.is_ok());
        let pg_select = mock_tx_pg.executed_sqls.iter().find(|(s, _)| s.contains("SELECT * FROM transaction_product_lot")).unwrap();
        assert!(pg_select.0.ends_with(" FOR UPDATE"), "Postgres must append FOR UPDATE");
    }

    #[test]
    fn test_interpolate_and_conditional_with_user_placeholders() {
        let claims = crate::auth::Claims {
            id: "42".to_string(),
            nm: "Dr. Rina".to_string(),
            exp: 9999999999,
            at: 0,
            rl: "plant_qa_manager/127,auditor".to_string(),
            cs: "00198801".to_string(),
            jti: None,
            typ: None,
            ext: Default::default(),
        };
        let old_rec = Map::new();
        let new_rec = Map::new();
        let req_body = serde_json::json!({});
        let ctx = TriggerContext {
            parent_table: "plant_capas",
            parent_pk: "9",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: Some("42"),
            claims: Some(&claims),
            env: None,
        };

        let rendered = interpolate_string_full(
            "id={user.id} name={user.name} nip={user.custom} roles={user.roles} qa={user.has_role:plant_qa_manager} adm={user.has_role:admin}",
            &ctx,
            None,
            None,
        );
        assert_eq!(
            rendered,
            "id=42 name=Dr. Rina nip=00198801 roles=plant_qa_manager,auditor qa=1 adm=0"
        );

        let cond_true = interpolate_string_full(
            "{if: user.has_role:plant_qa_manager == 1 ? 'QA_APPROVED' : 'NEEDS_QA'}",
            &ctx,
            None,
            None,
        );
        assert_eq!(cond_true, "QA_APPROVED");

        let cond_false = interpolate_string_full(
            "{if: user.has_role:superadmin == 1 ? 'YES' : 'NO'}",
            &ctx,
            None,
            None,
        );
        assert_eq!(cond_false, "NO");
    }

    #[test]
    fn test_if_condition_compares_user_custom_with_record_column() {
        let claims = crate::auth::Claims {
            id: "42".to_string(),
            nm: "Dr. Rina".to_string(),
            exp: 9999999999,
            at: 0,
            rl: "plant_qa_manager".to_string(),
            cs: "00198801".to_string(),
            jti: None,
            typ: None,
            ext: Default::default(),
        };
        let old_rec = Map::new();
        let mut new_rec = Map::new();
        new_rec.insert("pic_nip".to_string(), serde_json::json!("00198801"));
        new_rec.insert("prepared_by".to_string(), serde_json::json!("00177777"));
        let req_body = serde_json::json!({});
        let ctx = TriggerContext {
            parent_table: "plant_capas",
            parent_pk: "9",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: Some("42"),
            claims: Some(&claims),
            env: None,
        };

        let is_pic = interpolate_string_full(
            "{if: {user.custom} == {parent.pic_nip} ? 'PIC' : 'OTHER'}",
            &ctx,
            None,
            None,
        );
        assert_eq!(is_pic, "PIC");

        let is_preparer = interpolate_string_full(
            "{if: {user.custom} == {parent.prepared_by} ? 'SAME' : 'DIFF'}",
            &ctx,
            None,
            None,
        );
        assert_eq!(is_preparer, "DIFF");
    }

    #[tokio::test]
    async fn test_execute_triggers_binds_user_placeholders_as_params() {
        let claims = crate::auth::Claims {
            id: "42".to_string(),
            nm: "Dr. Rina".to_string(),
            exp: 9999999999,
            at: 0,
            rl: "plant_qa_manager,reviewer".to_string(),
            cs: "00198801".to_string(),
            jti: None,
            typ: None,
            ext: Default::default(),
        };
        let trigger: crate::model::ActionTrigger = serde_json::from_value(serde_json::json!({
            "name": "log_qa_actor",
            "event": "on_update",
            "actions": [
                {
                    "type": "sql",
                    "statement": "INSERT INTO capa_log(capa_id, actor_id, actor_nip, actor_roles, is_qa) VALUES (?, ?, ?, ?, ?)",
                    "params": [
                        "{parent.id}",
                        "{user.id}",
                        "{user.custom}",
                        "{user.roles}",
                        "{user.has_role:plant_qa_manager}"
                    ]
                }
            ]
        }))
        .unwrap();

        let schema = TableSchema {
            table: "plant_capas".to_string(),
            action_triggers: vec![trigger],
            ..Default::default()
        };
        let old_rec = Map::new();
        let mut new_rec = Map::new();
        new_rec.insert("id".to_string(), serde_json::json!(9));
        let req_body = serde_json::json!({});
        let ctx = TriggerContext {
            parent_table: "plant_capas",
            parent_pk: "9",
            old_record: &old_rec,
            new_record: &new_rec,
            request_body: &req_body,
            actor_id: Some("42"),
            claims: Some(&claims),
            env: None,
        };

        let mut mock_tx = MockTxStore {
            executed_sqls: Vec::new(),
            lot_stock_12: 0.0,
            lot_stock_14: 0.0,
        };
        let res = execute_triggers(DbType::Postgres, &mut mock_tx, &schema, &ctx, "on_update").await;
        assert!(res.is_ok(), "trigger failed: {:?}", res);

        let (sql, params) = mock_tx
            .executed_sqls
            .iter()
            .find(|(s, _)| s.contains("INSERT INTO capa_log"))
            .expect("expected INSERT INTO capa_log");
        assert_eq!(
            sql,
            "INSERT INTO capa_log(capa_id, actor_id, actor_nip, actor_roles, is_qa) VALUES ($1, $2, $3, $4, $5)"
        );
        assert_eq!(params.len(), 5);
        assert!(matches!(&params[0], DbParam::I64(9)));
        assert!(matches!(&params[1], DbParam::I64(42)));
        assert!(matches!(&params[2], DbParam::Str(s) if s == "00198801"));
        assert!(matches!(&params[3], DbParam::Str(s) if s == "plant_qa_manager,reviewer"));
        assert!(matches!(&params[4], DbParam::I64(1)));
    }
}



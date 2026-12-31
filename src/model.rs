use serde::{Deserialize, Serialize};

use crate::auth::ClaimsConverter;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DbType {
    Mysql,
    Postgres,
    Sqlite,
    Mssql,
}

impl DbType {
    pub fn as_str(&self) -> &'static str {
        match self {
            DbType::Mysql => "mysql",
            DbType::Postgres => "postgres",
            DbType::Sqlite => "sqlite",
            DbType::Mssql => "mssql",
        }
    }
    
}

impl std::fmt::Display for DbType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}


/// `route_publics` entry: `"news"` (read only) or
/// `{ "route": "contact", "methods": ["GET", "POST"] }`.
#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(untagged)]
pub enum PublicRoute {
    ReadOnly(String),
    Methods { route: String, methods: Vec<String> },
}

impl PublicRoute {
    pub fn route(&self) -> &str {
        match self {
            PublicRoute::ReadOnly(route) | PublicRoute::Methods { route, .. } => route,
        }
    }

    pub fn allows(&self, method: &str) -> bool {
        // HEAD is a GET without the body.
        let method = if method.eq_ignore_ascii_case("HEAD") { "GET" } else { method };
        match self {
            PublicRoute::ReadOnly(_) => method.eq_ignore_ascii_case("GET"),
            PublicRoute::Methods { methods, .. } => methods.iter().any(|m| m.trim().eq_ignore_ascii_case(method)),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Config {
    #[serde(default)]
    pub routes: Vec<String>,
    #[serde(default)]
    pub route_publics: Vec<PublicRoute>,
    #[serde(default)]
    pub converter_token: ClaimsConverter,
    #[serde(default)]
    pub schedules: Vec<ScheduleDef>,
    /// OpenID Connect providers whose tokens are accepted.
    #[serde(default)]
    pub oidc: Vec<crate::oidc::Provider>,
}

pub struct ParamJoin {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ForeignKey {
    #[serde(default)]
    pub column: String,
    #[serde(default)]
    pub reference_table: String,
    #[serde(default)]
    pub reference_column: String,
    #[serde(default)]
    pub on_delete: String, // "cascade", "restrict", "set null", "no action"
    #[serde(default)]
    pub on_update: String, // "cascade", "restrict", "set null", "no action"
}

#[derive(Debug, Serialize, Deserialize, Clone)]
// create struct pivot ForeingKey to triger action in reference table
pub struct ReferenceForeignKey {
    #[serde(default)]
    pub table: String,
    #[serde(default)]
    pub column: String,
    #[serde(default)]
    pub on_delete_action: ReferenceForeignKeyAction,
    #[serde(default)]
    pub on_update_action: ReferenceForeignKeyAction,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct ReferenceForeignKeyAction {
    #[serde(default)]
    pub table: String,
    #[serde(default)]
    pub column: String,
    #[serde(default)]
    pub action: String,      // "cascade", "restrict", "set null", "no action"
    #[serde(default)]
    pub type_delete: String, // soft or hard
}

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct DetailSchema {
    /// Field name in the request JSON payload (e.g. "items", "details", "lines")
    #[serde(default)]
    pub field: String,
    /// Target detail table / entity name (e.g. "transaction_purchase_order_item")
    #[serde(default)]
    pub target_table: String,
    /// Foreign key column in the detail table referencing the parent header (e.g. "po_id")
    #[serde(default)]
    pub foreign_key_column: String,
    /// Parent primary key column to reference (default: "id")
    #[serde(default)]
    pub parent_key_column: Option<String>,
    /// Optional column whitelist/mapping for the detail table
    #[serde(default)]
    pub columns: Vec<String>,
    /// Update strategy on PUT: "upsert" (default), "replace", "append"
    #[serde(default)]
    pub update_strategy: Option<String>,
    /// For "upsert": delete existing child rows omitted from payload (default: true).
    /// When `false`, missing child rows are left untouched.
    #[serde(default)]
    pub delete_missing: Option<bool>,
    /// Lines cannot be added, changed or deleted while the parent is locked by `locked_when`
    /// (default: true). List `field` in the rule's `except_columns` to exempt one rule.
    #[serde(default)]
    pub lock_with_parent: Option<bool>,
    /// Cascade delete detail records when parent header is deleted (default: true)
    #[serde(default)]
    pub cascade_delete: Option<bool>,
}

/// Outbound webhook fired through the transactional outbox (`flx_outbox`).
#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct Webhook {
    /// `on_create` | `on_update` | `on_delete` | `*`
    #[serde(default)]
    pub event: String,
    pub url: String,
    /// Extra HTTP headers sent with every delivery.
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    /// Environment variable with the signing secret (default: `WEBHOOK_SECRET`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_env: Option<String>,
}

fn default_schedule_timezone() -> String {
    "UTC".to_string()
}

fn default_true() -> bool {
    true
}

/// Declarative cron-based scheduled job (`schedules[]`).
///
/// Can be declared inside an entity JSON (`entity/<route>.json`), inside
/// `routes.json`, or in an optional `config/schedules.json` file.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct ScheduleDef {
    /// Unique name of the schedule (used in lock keys, audit trail, and
    /// `POST /admin/schedules/<name>/run`).
    pub name: String,
    /// 5-field cron expression (`min hour dom month dow`) or macro (`@daily`, etc.).
    pub cron: String,
    /// IANA timezone name or fixed offset (e.g. `"Asia/Jakarta"`, `"UTC"`, `"+07:00"`).
    #[serde(default = "default_schedule_timezone")]
    pub timezone: String,
    /// Toggle schedule execution without removing the definition (default `true`).
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Read-only `SELECT` query (with optional `"SQL:"` prefix) whose rows drive `actions`.
    /// When empty, `actions` execute once with an empty row object.
    #[serde(default)]
    pub select: String,
    /// Sequential actions executed per selected row inside a database transaction.
    #[serde(default)]
    pub actions: Vec<ScheduleAction>,
    /// Run-lease TTL in seconds (default `SCHEDULER_LOCK_TTL_SECS`, 900): while
    /// a run holds the lease no other run of the same schedule (cron or manual,
    /// on any replica) may start. Must exceed the longest expected run.
    #[serde(default)]
    pub lock_ttl_secs: Option<u64>,
    /// How far back (seconds) a missed cron slot is still executed — after a
    /// restart, deploy, or a long-running previous run (default
    /// `SCHEDULER_CATCH_UP_SECS`, 3600; `0` = run only in the exact minute).
    #[serde(default)]
    pub catch_up_secs: Option<u64>,
    /// Maximum rows processed per run from `select` (default
    /// `SCHEDULER_MAX_ROWS`, 10000). Remaining rows are picked up next run.
    #[serde(default)]
    pub max_rows: Option<usize>,
    /// Owning entity route when declared inside `entity/<route>.json`.
    #[serde(skip)]
    pub owner_route: Option<String>,
}

/// Single action inside a [`ScheduleDef`].
#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct ScheduleAction {
    /// `"update"` | `"delete"` | `"insert"` | `"create_via_route"` | `"webhook"` | `"email"` | `"sql"`
    #[serde(default, rename = "type")]
    pub action_type: String,
    /// Target table (used by `update`, `insert`, and optional entity override for `webhook`).
    #[serde(default, alias = "target_table", alias = "entity")]
    pub table: String,
    /// Equality filter map for `update` and `delete` (e.g. `{ "id": "{row.id}" }`).
    #[serde(default, rename = "where", alias = "filter")]
    pub r#where: Option<serde_json::Map<String, serde_json::Value>>,
    /// Column assignments for `update` (e.g. `{ "status": "OVERDUE" }`).
    #[serde(default)]
    pub set: Option<serde_json::Map<String, serde_json::Value>>,
    /// Column values for `insert`.
    #[serde(default, alias = "values")]
    pub fields: Option<serde_json::Map<String, serde_json::Value>>,
    /// Webhook event name (e.g. `"capa_overdue"`).
    #[serde(default)]
    pub event: Option<String>,
    /// Optional direct webhook URL (overrides entity `webhooks[]` lookup).
    #[serde(default)]
    pub url: Option<String>,
    /// Optional extra HTTP headers when `url` is specified directly.
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    /// Environment variable with the signing secret of `url`.
    #[serde(default)]
    pub secret_env: Option<String>,
    /// Route whose POST pipeline creates the record (`create_via_route`).
    #[serde(default)]
    pub route: Option<String>,
    /// Request body for `route`, or the payload of a `webhook` with `url`.
    #[serde(default)]
    pub body: Option<serde_json::Map<String, serde_json::Value>>,
    /// `to`, `cc`, `subject` and `text`, `html` or `template` of an `email`.
    #[serde(flatten)]
    pub email: crate::nocode::message::EmailDef,
    /// Parameterized SQL statement for `type: "sql"`.
    #[serde(default)]
    pub statement: Option<String>,
    /// Parameter templates for `type: "sql"`.
    #[serde(default)]
    pub params: Option<Vec<String>>,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct ActionTrigger {
    #[serde(default)]
    pub name: String,
    /// Event type: "on_update", "on_status_change", "on_create", "on_delete"
    #[serde(default = "default_trigger_event")]
    pub event: String,
    /// Condition to evaluate before executing actions
    #[serde(default)]
    pub condition: Option<TriggerCondition>,
    /// List of actions to execute sequentially within the same database transaction
    #[serde(default)]
    pub actions: Vec<TriggerAction>,
}

fn default_trigger_event() -> String {
    "on_update".to_string()
}

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct TriggerCondition {
    /// Field to check for changes (e.g. "status")
    #[serde(default)]
    pub field: String,
    /// Expected previous value or list of allowed previous values (e.g. ["APPROVED", "PENDING"])
    #[serde(default)]
    pub from: Option<serde_json::Value>,
    /// Target value that triggers the action (e.g. "SHIPPED")
    #[serde(default)]
    pub to: Option<serde_json::Value>,
    /// Condition in the expression language (e.g. "total > 0 and old.total == 0"), see `nocode::expr`
    #[serde(default)]
    pub expression: Option<String>,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct TriggerAction {
    #[serde(default)]
    pub name: Option<String>,
    /// Action type: "iterate_detail", "update", "insert", "insert_batch", "create_via_route", "update_via_route",
    /// "delete", "delete_via_route", "email", "webhook", "sql"
    #[serde(default, rename = "type")]
    pub action_type: String,
    /// Target table
    #[serde(default)]
    pub target_table: String,
    /// Detail table to iterate over (used when type is "iterate_detail")
    #[serde(default)]
    pub detail_table: Option<String>,
    /// Foreign key column in detail table pointing to parent (e.g. "sales_order_id")
    #[serde(default)]
    pub foreign_key: Option<String>,
    /// Lines an "iterate_detail" of an update runs over: "new" (default) or "old", as they were before it
    #[serde(default)]
    pub lines: Option<String>,
    /// Filter condition for update (e.g. { "product_id": "{item.product_id}" })
    #[serde(default)]
    pub filter: Option<serde_json::Map<String, serde_json::Value>>,
    /// Set map for updates (e.g. { "qty": "qty - {item.qty}" })
    #[serde(default)]
    pub set: Option<serde_json::Map<String, serde_json::Value>>,
    /// Single row fields for insert (e.g. { "customer_id": "{parent.customer_id}", ... })
    #[serde(default, alias = "values")]
    pub fields: Option<serde_json::Map<String, serde_json::Value>>,
    /// Multiple rows for insert_batch (e.g. GL journal lines)
    #[serde(default)]
    pub rows: Option<Vec<serde_json::Map<String, serde_json::Value>>>,
    /// Sub-actions for iterate_detail
    #[serde(default)]
    pub actions: Option<Vec<TriggerAction>>,
    /// Raw or parameterized SQL statement (for type "sql")
    #[serde(default)]
    pub statement: Option<String>,
    /// SQL parameters (for type "sql")
    #[serde(default)]
    pub params: Option<Vec<String>>,
    /// Optional validations (e.g. min quantity checks)
    #[serde(default)]
    pub validate: Option<TriggerValidation>,
    /// Execute update with row-level lock (FOR UPDATE) or atomic guard
    #[serde(default)]
    pub atomic: Option<bool>,
    /// Alias for lookup result (e.g. "product", "customer", "category")
    #[serde(default, rename = "as")]
    pub alias: Option<String>,
    /// Accumulate expressions across detail iterations (e.g. { "total_cogs": "item.qty * product.cost_price" })
    #[serde(default)]
    pub accumulate: Option<serde_json::Map<String, serde_json::Value>>,
    /// Optional condition to guard this specific action
    #[serde(default)]
    pub condition: Option<TriggerCondition>,
    /// Whether lookup is optional (if false/omitted, failure returns error and aborts tx)
    #[serde(default)]
    pub optional: Option<bool>,
    /// Route whose pipeline is used (for the types "*_via_route")
    #[serde(default)]
    pub route: Option<String>,
    /// Key of the record (for types "update_via_route" and "delete_via_route"), e.g. "{parent.po_id}"
    #[serde(default)]
    pub id: Option<String>,
    /// Request body template for `route`, may contain `details[]` arrays; payload of a "webhook"
    #[serde(default)]
    pub body: Option<serde_json::Map<String, serde_json::Value>>,
    /// Also apply the caller's rules.json access / allowed_fields for `POST /<route>` (or `PUT`)
    #[serde(default)]
    pub as_caller: Option<bool>,
    /// Columns written back to the triggering record (e.g. { "capa_no": "{capa.id}" })
    #[serde(default)]
    pub then_set_parent: Option<serde_json::Map<String, serde_json::Value>>,
    /// Target of a "webhook"; tokens may follow the host
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    /// Environment variable with the signing secret of `url`
    #[serde(default)]
    pub secret_env: Option<String>,
    /// Event name in the payload of a "webhook" (default: the trigger's name)
    #[serde(default)]
    pub event: Option<String>,
    /// `to`, `cc`, `subject` and `text`, `html` or `template` of an "email"
    #[serde(flatten)]
    pub email: crate::nocode::message::EmailDef,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct TriggerValidation {
    /// Minimum allowed values per column after update (e.g. { "qty": 0 })
    #[serde(default)]
    pub min: Option<serde_json::Map<String, serde_json::Value>>,
    /// Custom error message if validation fails
    #[serde(default)]
    pub error_message: Option<String>,
    /// Assert balanced double-entry (e.g. GL journal debit == credit)
    #[serde(default)]
    pub assert_balanced: Option<AssertBalanced>,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct AssertBalanced {
    #[serde(default)]
    pub debit_field: String,
    #[serde(default)]
    pub credit_field: String,
    #[serde(default)]
    pub tolerance: Option<f64>,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct StateMachine {
    #[serde(default)]
    pub field: String,
    #[serde(default)]
    pub initial: Option<String>,
    /// Optional default caller JWT claim (`"id"` or `"cs"`) used by
    /// `transitions[].actor_column` and `transitions[].not_same_as` when a
    /// transition does not specify its own `actor_claim`. Defaults to `"id"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_claim: Option<String>,
    #[serde(default)]
    pub transitions: Vec<StateTransition>,
}

/// Electronic signature requirement (GxP / CPOB / 21 CFR Part 11) on a
/// `state_machine` transition.
#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct RequireSignature {
    /// Column populated with the signature meaning from `X-Signature-Token`
    /// (e.g. `"approved_meaning"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meaning_column: Option<String>,
    /// Column populated with the signer's identity (`id` or `cs`/NIP per
    /// `actor_claim`, e.g. `"approved_by"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by_column: Option<String>,
    /// Column populated with the server timestamp of signing
    /// (e.g. `"approved_at"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at_column: Option<String>,
    /// Optional list of allowed signature meanings (matched case-insensitively).
    /// When empty, any non-empty meaning in the verified token is accepted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_meanings: Vec<String>,
    /// Refuse tokens that were not issued for this record and target state.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub bind_record: bool,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct StateTransition {
    pub from: serde_json::Value,
    pub to: String,
    #[serde(default)]
    pub roles: Vec<String>,
    /// Record-level actor guard: transition is permitted only when the current
    /// row's value in this column equals the caller's identity (`id` or `cs`,
    /// selected via `actor_claim`). Rejected with HTTP 403 otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_column: Option<String>,
    /// Caller JWT claim used to evaluate `actor_column` and `not_same_as`:
    /// `"id"` (default) or `"cs"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_claim: Option<String>,
    /// Separation-of-duties guard: transition is rejected with HTTP 403 when
    /// the caller's identity matches the current row's value in any of these
    /// columns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub not_same_as: Vec<String>,
    /// Electronic signature requirement (GxP / CPOB / 21 CFR Part 11): demands
    /// a valid `X-Signature-Token` header for the same caller, populates
    /// `by_column` / `at_column` / `meaning_column`, and writes a `SIGN` row to
    /// `flx_audit_trail`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_signature: Option<RequireSignature>,
    /// Business-rule guards: read-only SQL conditions over the record and
    /// related rows, evaluated inside the update transaction after `details[]`
    /// are written and before `action_triggers`. Every failing guard adds its
    /// `message` to the HTTP 400 response.
    #[serde(default, alias = "guards", skip_serializing_if = "Vec::is_empty")]
    pub guard: Vec<TransitionGuard>,
    /// Columns that must be non-empty after the request body is applied to the
    /// current row. Rejected with HTTP 400 otherwise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub require_columns: Vec<String>,
    /// Demands a change reason for this transition only (HTTP 400 otherwise).
    /// Accepts an object or `true` (header only, no column).
    #[serde(default, deserialize_with = "de_require_reason", skip_serializing_if = "Option::is_none")]
    pub require_reason: Option<RequireReason>,
    /// People who must agree before the record moves (see `nocode::approval`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval: Option<crate::nocode::approval::Approval>,
}

/// `state_machine.transitions[].require_reason`.
#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RequireReason {
    /// Column that may carry the reason in the body instead of the
    /// `X-Change-Reason` header, and in which the reason is stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
}

fn de_require_reason<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<RequireReason>, D::Error> {
    match serde_json::Value::deserialize(d)? {
        serde_json::Value::Null | serde_json::Value::Bool(false) => Ok(None),
        serde_json::Value::Bool(true) => Ok(Some(RequireReason::default())),
        other => serde_json::from_value(other).map(Some).map_err(serde::de::Error::custom),
    }
}

/// One SQL condition of `state_machine.transitions[].guard`.
#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct TransitionGuard {
    /// Single `SELECT` whose first row / first column must be truthy.
    /// Placeholders: `{record.<col>}`, `{request.<path>}`, `{user.<claim>}`.
    #[serde(default)]
    pub sql: String,
    /// Text returned verbatim to the client when the condition is not met.
    #[serde(default)]
    pub message: String,
}

/// One immutability rule of `locked_when`. The record is locked by the rule
/// when any of its conditions matches.
#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct LockedWhen {
    #[serde(default)]
    pub except_columns: Vec<String>,
    #[serde(flatten)]
    pub conditions: serde_json::Map<String, serde_json::Value>,
}

/// Per-entity CPOB/GxP structured audit trail configuration (`flx_audit_trail`).
///
/// ```json
/// "audit_trail": {
///   "enabled": true,
///   "columns": ["status", "problem", "evaluation"],
///   "require_reason_when": { "status": ["CLOSED", "IMPLEMENTATION"] },
///   "readers": ["qa_reviewer", "auditor"]
/// }
/// ```
#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct AuditTrailConfig {
    /// Enable structured row/column audit logging into `flx_audit_trail`.
    #[serde(default)]
    pub enabled: bool,
    /// Columns tracked on PUT/PATCH/POST/DELETE. When empty, all changed
    /// business columns (excluding `updated_at`, `updated_by_id`, `version`)
    /// are tracked.
    #[serde(default)]
    pub columns: Vec<String>,
    /// Columns and target values that require a non-empty `X-Change-Reason`
    /// header on PUT/PATCH (returns `400 Bad Request` when missing/empty).
    #[serde(default)]
    pub require_reason_when: std::collections::BTreeMap<String, serde_json::Value>,
    /// Additional roles (beyond `ADMIN_ROLES`) permitted to read this entity's
    /// rows via `GET /audit_trail`.
    #[serde(default)]
    pub readers: Vec<String>,
}

impl LockedWhen {
    pub fn get_conditions(&self) -> &serde_json::Map<String, serde_json::Value> {
        &self.conditions
    }

    pub fn get_except_columns(&self) -> &[String] {
        &self.except_columns
    }

    /// First condition matched by `record`, as `(column, current value)`.
    pub fn matched_condition<'a>(
        &'a self,
        record: &'a serde_json::Map<String, serde_json::Value>,
    ) -> Option<(&'a str, &'a serde_json::Value)> {
        self.conditions.iter().find_map(|(field, expected)| {
            let actual = record.get(field)?;
            condition_matches(expected, Some(actual)).then_some((field.as_str(), actual))
        })
    }
}

/// `expected` is one value or a list of accepted values.
pub fn condition_matches(expected: &serde_json::Value, actual: Option<&serde_json::Value>) -> bool {
    use crate::nocode::trigger_engine::value_matches;
    match expected {
        serde_json::Value::Array(any_of) => any_of.iter().any(|v| value_matches(v, actual)),
        single => value_matches(single, actual),
    }
}

/// `locked_when` is one rule object or an ordered array of rules.
fn de_locked_when<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<LockedWhen>, D::Error> {
    match serde_json::Value::deserialize(d)? {
        serde_json::Value::Null => Ok(Vec::new()),
        rules @ serde_json::Value::Array(_) => serde_json::from_value(rules),
        rule => serde_json::from_value(rule).map(|r| vec![r]),
    }
    .map_err(serde::de::Error::custom)
}

/// Keeps the object form for a single rule, as written in existing configs.
fn ser_locked_when<S: serde::Serializer>(rules: &[LockedWhen], s: S) -> Result<S::Ok, S::Error> {
    match rules {
        [] => s.serialize_none(),
        [rule] => rule.serialize(s),
        many => many.serialize(s),
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct TableSchema {
    #[serde(default)]
    pub table: String,
    /// Name shown to people (`GET /meta`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub label: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Free-form hints for the client (menu group, icon, ...), passed on by `GET /meta`.
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub ui: serde_json::Value,
    #[serde(default)]
    pub primary_key: PrimaryKey,
    #[serde(default)]
    pub columns: Vec<Column>,
    #[serde(default)]
    pub foreign_keys: Vec<ForeignKey>,
    #[serde(default)]
    pub details: Vec<DetailSchema>,
    #[serde(default, alias = "triggers")]
    pub action_triggers: Vec<ActionTrigger>,
    #[serde(default)]
    pub indexes: Vec<Index>,
    #[serde(default)]
    pub redis: Redis,
    #[serde(default)]
    pub get: OperationGet,
    #[serde(default)]
    pub post: OperationPost,
    #[serde(default)]
    pub put: OperationPut,
    #[serde(default)]
    pub del: OperationDelete,
    #[serde(default)]
    pub patch: Patch,
    #[serde(default)]
    pub trace: Trace,
    /// Immutability rules, first match wins.
    #[serde(default, deserialize_with = "de_locked_when", serialize_with = "ser_locked_when")]
    pub locked_when: Vec<LockedWhen>,
    /// Records dated in a closed period do not change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_lock: Option<crate::nocode::period_lock::PeriodLock>,
    #[serde(default)]
    pub state_machine: Option<StateMachine>,
    /// Structured CPOB/GxP column-level audit trail into `flx_audit_trail`.
    #[serde(default)]
    pub audit_trail: Option<AuditTrailConfig>,
    #[serde(default)]
    pub auto_generate: bool,
    #[serde(default)]
    pub seed: bool,
    #[serde(default)]
    pub collate: String,
    /// Columns searched by `?search=`. When set they replace the legacy
    /// "primary key + indexed columns" rule, and the generator creates a
    /// trigram index for them (PostgreSQL, `pg_trgm`) so `ILIKE '%term%'`
    /// uses an index instead of scanning the table.
    #[serde(default)]
    pub search_columns: Vec<String>,
    /// Webhooks delivered asynchronously via the transactional outbox.
    #[serde(default)]
    pub webhooks: Vec<Webhook>,
    /// Declarative cron schedules attached to this entity.
    #[serde(default)]
    pub schedules: Vec<ScheduleDef>,
    /// Browser/proxy cache lifetime for GET responses in seconds
    /// (`Cache-Control: private, max-age=N`). 0 (default) sends `no-cache`:
    /// the client may keep the page but must revalidate with `If-None-Match`,
    /// which the server answers with a cheap `304`.
    #[serde(default)]
    pub http_cache_secs: u64,
    /// Reject GET/export requests carrying a filter key that `get.parameters`
    /// does not declare (400). `false` ignores the key and logs a warning, so
    /// the response then holds rows the client asked to filter out.
    #[serde(default = "default_true")]
    pub strict_filters: bool,
    /// Rows a caller may read and write, from the claims of its token.
    #[serde(default)]
    pub row_scope: Option<crate::nocode::row_scope::RowScopeDef>,
    /// A query instead of a table: the route is a read-only report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<crate::nocode::report::ReportDef>,
    /// Conditions every saved record meets.
    #[serde(default)]
    pub validations: Vec<crate::nocode::computed::Validation>,
    /// Allow-list of filterable column identities (`table.col`, `table.col->path`,
    /// `table.col->*`) derived from `get.parameters`. Computed once per schema on
    /// first use instead of on every GET request.
    #[serde(skip)]
    pub declared_cols: std::sync::OnceLock<std::collections::HashSet<String>>,
}

// default value for TableSchema
impl Default for TableSchema {
    fn default() -> Self {
        TableSchema {
            label: String::new(),
            description: String::new(),
            ui: serde_json::Value::Null,
            table: "".to_string(),
            primary_key: PrimaryKey { columns: vec![] },
            columns: vec![],
            foreign_keys: vec![],
            details: vec![],
            action_triggers: vec![],
            indexes: vec![],
            redis: Redis {
                keys: vec![],
                ttl: 0,
            },
            get: OperationGet {
                aggregate: None,
                enable_method: false,
                columns: vec![],
                parameters: vec![],
                join_tables: vec![],
                column_groups: vec![],
                having: vec![],
                order_by: vec![],
                where_clause: vec![],
            },
            post: OperationPost {
                enable_method: false,
                validate_data: "".to_string(),
                pre_process: "".to_string(),
                columns: vec![],
                post_process: "".to_string(),
            },
            put: OperationPut {
                enable_method: false,
                validate_data: "".to_string(),
                pre_process: "".to_string(),
                columns: vec![],
                post_process: "".to_string(),
                require_version: false,
            },
            del: OperationDelete {
                enable_method: false,
                pre_process: "".to_string(),
                columns: vec![],
                type_delete: "soft".to_string(),
                post_process: "".to_string(),
                allowed_when: Default::default(),
            },
            patch: Patch {
                enable_method: false,
                pre_process_sp: "".to_string(),
                parameters: vec![],
                return_mode: "".to_string(),
                touches: vec![],
            },
            trace: Trace {
                enable_method: false,
                insert_into: "".to_string(),
                column_inserts: vec![],
                column_selects: vec![],
                parameters: vec![],
                join_tables: vec![],
                column_groups: vec![],
                column_conflicts: vec![],
            },
            locked_when: vec![],
            state_machine: None,
            audit_trail: None,
            period_lock: None,
            auto_generate: false,
            seed: false,
            collate: "".to_string(),
            search_columns: vec![],
            webhooks: vec![],
            schedules: vec![],
            http_cache_secs: 0,
            strict_filters: true,
            row_scope: None,
            report: None,
            validations: vec![],
            declared_cols: std::sync::OnceLock::new(),
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct PrimaryKey {
    #[serde(default)]
    pub columns: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct Column {
    #[serde(default)]
    pub name: String,
    /// Name shown to people (`GET /meta`); derived from `name` when empty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub label: String,
    /// The column holds a file: its key, with the content in the file store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<crate::files::FileRule>,
    /// Free-form hints for the client (`widget`, `help`, `group`, ...), passed on by `GET /meta`.
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub ui: serde_json::Value,
    #[serde(default)]
    pub auto_increment: bool,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default)]
    pub type_data: String,
    #[serde(default)]
    pub function: String,
    /// Optional endpoint to generate the numeric running-number for the `ID` token in `function`.
    /// When non-empty, the `000ID`-style token fetches the number from this endpoint instead of
    /// querying MAX(id)+1. Supports `{request.field}` interpolation in the URL.
    /// Empty string (the default, also used when the key is absent in JSON) disables it.
    #[serde(default)]
    pub function_endpoint: String,
    /// Dotted JSON path inside the endpoint response that holds the number.
    /// Empty (the default) is treated as "data". Ignored when `function_endpoint` is empty.
    #[serde(default)]
    pub function_endpoint_path: String,
    /// Store the value encrypted (AES-256-GCM, `ENCRYPT_KEY`). Reads return the
    /// ciphertext except to callers holding one of `decrypt_roles`.
    #[serde(default)]
    pub encrypt: bool,
    /// Roles that read the plaintext of an encrypted column (`*` = any authenticated caller).
    #[serde(default)]
    pub decrypt_roles: Vec<String>,
    #[serde(default)]
    pub collate: String,
    /// Column default for DDL. Entity files may spell this `default` or `default_value`.
    /// A NOT NULL column with a default is no longer mandatory on POST: when the key is
    /// absent from the body the column is omitted from the INSERT so the DB default applies.
    #[serde(default, alias = "default_value")]
    pub default: Option<String>,
    /// Expression that gives the value of the column; see [`crate::nocode::computed`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub compute: String,
    /// Condition under which the column must have a value.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub required_when: String,
    /// Declarative validation rules written directly on the column object:
    /// `enum` (alias `values`), `pattern`, `min`, `max`, `min_length`, `max_length`,
    /// `email`, `url`, `message`. See `nocode::field_rules::validate_field`.
    #[serde(flatten)]
    pub rules: FieldRules,
}

/// Declarative per-column validation rules. All keys are optional and live directly on the
/// column object (flattened), e.g.
/// `{ "name": "status", "type_data": "varchar(20)", "enum": ["DRAFT", "APPROVED"] }`
/// `{ "name": "qty", "type_data": "int", "min": 0, "max": 1000 }`
/// `{ "name": "email", "type_data": "varchar(100)", "email": true, "message": "Email tidak valid" }`
#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
pub struct FieldRules {
    /// Allowed values. Compared loosely: `1` and `"1"` are equal.
    #[serde(default, rename = "enum", alias = "values", alias = "enum_values", skip_serializing_if = "Option::is_none")]
    pub enum_values: Option<Vec<serde_json::Value>>,
    /// Regex the string form of the value must match (compiled once and cached).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    /// Minimum numeric value (numbers or numeric strings).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    /// Maximum numeric value (numbers or numeric strings).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    /// Minimum string length in characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_length: Option<usize>,
    /// Maximum string length in characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_length: Option<usize>,
    /// Require a syntactically valid e-mail address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<bool>,
    /// Require a syntactically valid absolute URL (`scheme://...`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<bool>,
    /// Custom error message returned instead of the generated reason.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl FieldRules {
    /// True when no rule is configured.
    pub fn is_empty(&self) -> bool {
        self.enum_values.is_none()
            && self.pattern.is_none()
            && self.min.is_none()
            && self.max.is_none()
            && self.min_length.is_none()
            && self.max_length.is_none()
            && self.email.is_none()
            && self.url.is_none()
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Index {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default)]
    pub unique: bool,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct Redis {
    #[serde(default)]
    pub keys: Vec<String>,
    #[serde(default)]
    pub ttl: u32,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct OperationGet {
    
    #[serde(default)]
    pub enable_method: bool,
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default)]
    pub parameters: Vec<String>,
    #[serde(default)]
    pub join_tables: Vec<JoinTable>,
    #[serde(default)]
    pub column_groups: Vec<String>,
    #[serde(default)]
    pub having: Vec<String>,
    #[serde(default)]
    pub order_by: Vec<String>,
    /// Static WHERE fragments. Entity files may spell this `where_clause` or `where_clauses`.
    #[serde(default, alias = "where_clauses")]
    pub where_clause: Vec<String>,
    /// Columns for `?group_by=` and `?agg=`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aggregate: Option<crate::nocode::report::AggregateDef>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct JoinTable {
    #[serde(default)]
    pub table: String,
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default)]
    pub logical: String,
    #[serde(default)]
    pub type_join: String,
}

#[allow(dead_code)]
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Operation {
    #[serde(default)]
    pub columns: Vec<String>,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct OperationPost {
    #[serde(default)]
    pub enable_method: bool,
    #[serde(default)]
    pub validate_data: String,
    #[serde(default)]
    pub pre_process: String,
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default)]
    pub post_process: String,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct OperationPut {
    #[serde(default)]
    pub enable_method: bool,
    #[serde(default)]
    pub validate_data: String,
    #[serde(default)]
    pub pre_process: String,
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default)]
    pub post_process: String,
    /// Refuse a change (428) that does not say which `version` of the record it is based on.
    #[serde(default)]
    pub require_version: bool,
}


#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct OperationDelete {
    #[serde(default)]
    pub enable_method: bool,
    #[serde(default)]
    pub pre_process: String,
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default)]
    pub type_delete: String,
    #[serde(default)]
    pub post_process: String,
    /// Column → accepted value(s). When set, DELETE is rejected with HTTP 400
    /// unless the current row matches every listed column.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub allowed_when: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct Patch {
    #[serde(default)]
    pub enable_method: bool,
    #[serde(default)]
    pub pre_process_sp: String,
    #[serde(default)]
    pub parameters: Vec<String>,
    #[serde(default)]
    pub return_mode: String, // "" | "rows" | "affected"
    /// Other routes whose data the procedure changes, so their cached pages are dropped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub touches: Vec<String>,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct Trace {
    #[serde(default)]
    pub enable_method: bool,
    #[serde(default)]
    pub insert_into: String,
    #[serde(default)]
    pub column_inserts: Vec<String>,
    #[serde(default)]
    pub column_selects: Vec<String>,
    #[serde(default)]
    pub parameters: Vec<String>,
    #[serde(default)]
    pub join_tables: Vec<JoinTable>,
    #[serde(default)]
    pub column_groups: Vec<String>,
    #[serde(default)]
    pub column_conflicts: Vec<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct WebResponse {
    #[serde(default)]
    pub success: bool,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub total_data: i32,
    #[serde(default)]
    pub data: serde_json::Value,
}

// create struct for logging
#[allow(dead_code)]
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Log {
    #[serde(default)]
    pub level: String,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub timestamp: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- DbType ---

    #[test]
    fn test_db_type_as_str() {
        assert_eq!(DbType::Mysql.as_str(), "mysql");
        assert_eq!(DbType::Postgres.as_str(), "postgres");
        assert_eq!(DbType::Sqlite.as_str(), "sqlite");
        assert_eq!(DbType::Mssql.as_str(), "mssql");
    }

    #[test]
    fn test_db_type_display() {
        assert_eq!(format!("{}", DbType::Mysql), "mysql");
        assert_eq!(format!("{}", DbType::Postgres), "postgres");
    }

    #[test]
    fn test_db_type_serde_roundtrip() {
        for (variant, expected) in [
            (DbType::Mysql, "\"mysql\""),
            (DbType::Postgres, "\"postgres\""),
            (DbType::Sqlite, "\"sqlite\""),
            (DbType::Mssql, "\"mssql\""),
        ] {
            let serialized = serde_json::to_string(&variant).unwrap();
            assert_eq!(serialized, expected);
            let deserialized: DbType = serde_json::from_str(&serialized).unwrap();
            assert_eq!(deserialized, variant);
        }
    }

    #[test]
    fn test_db_type_equality() {
        assert_eq!(DbType::Mysql, DbType::Mysql);
        assert_ne!(DbType::Mysql, DbType::Postgres);
        assert_ne!(DbType::Sqlite, DbType::Mssql);
    }

    // --- TableSchema default ---

    #[test]
    fn test_table_schema_default_values() {
        let schema = TableSchema::default();
        assert!(schema.table.is_empty(), "Default table name should be empty");
        assert!(schema.columns.is_empty(), "Default columns should be empty");
        assert!(schema.primary_key.columns.is_empty(), "Default PK should be empty");
        assert!(schema.foreign_keys.is_empty());
        assert!(schema.details.is_empty());
        assert!(schema.indexes.is_empty());
        assert!(!schema.auto_generate);
        assert!(!schema.seed);
        assert!(!schema.get.enable_method);
        assert!(!schema.post.enable_method);
        assert!(!schema.put.enable_method);
        assert!(!schema.del.enable_method);
    }

    #[test]
    fn test_detail_schema_serde() {
        let json = r#"{
            "field": "items",
            "target_table": "transaction_purchase_order_item",
            "foreign_key_column": "po_id",
            "parent_key_column": "id",
            "columns": ["material_id", "qty_ordered", "unit_price"],
            "update_strategy": "replace",
            "cascade_delete": true
        }"#;
        let detail: DetailSchema = serde_json::from_str(json).unwrap();
        assert_eq!(detail.field, "items");
        assert_eq!(detail.target_table, "transaction_purchase_order_item");
        assert_eq!(detail.foreign_key_column, "po_id");
        assert_eq!(detail.parent_key_column.as_deref(), Some("id"));
        assert_eq!(detail.columns, vec!["material_id", "qty_ordered", "unit_price"]);
        assert_eq!(detail.update_strategy.as_deref(), Some("replace"));
        assert_eq!(detail.delete_missing, None);
        assert_eq!(detail.cascade_delete, Some(true));

        let upsert_json = r#"{
            "field": "actions",
            "target_table": "plant_capa_actions",
            "foreign_key_column": "capa_id",
            "update_strategy": "upsert",
            "delete_missing": false
        }"#;
        let upsert_detail: DetailSchema = serde_json::from_str(upsert_json).unwrap();
        assert_eq!(upsert_detail.update_strategy.as_deref(), Some("upsert"));
        assert_eq!(upsert_detail.delete_missing, Some(false));
    }

    // --- Column default ---

    #[test]
    fn test_column_default_values() {
        let col = Column::default();
        assert!(col.name.is_empty());
        assert!(!col.auto_increment);
        assert!(!col.nullable);
        assert!(col.type_data.is_empty());
        assert!(!col.encrypt);
    }

    #[test]
    fn test_column_rules_flattened_keys() {
        let json = r#"{
            "name": "status",
            "type_data": "varchar(20)",
            "nullable": false,
            "default": "DRAFT",
            "enum": ["DRAFT", "APPROVED", 1],
            "pattern": "^[A-Z]+$",
            "min": 0, "max": 10,
            "min_length": 1, "max_length": 20,
            "email": false, "url": false,
            "message": "custom"
        }"#;
        let col: Column = serde_json::from_str(json).unwrap();
        assert_eq!(col.default.as_deref(), Some("DRAFT"));
        assert_eq!(col.rules.enum_values.as_ref().unwrap().len(), 3);
        assert_eq!(col.rules.pattern.as_deref(), Some("^[A-Z]+$"));
        assert_eq!(col.rules.min, Some(0.0));
        assert_eq!(col.rules.max, Some(10.0));
        assert_eq!(col.rules.min_length, Some(1));
        assert_eq!(col.rules.max_length, Some(20));
        assert_eq!(col.rules.email, Some(false));
        assert_eq!(col.rules.message.as_deref(), Some("custom"));
        assert!(!col.rules.is_empty());

        // `values` alias and no rules at all
        let col2: Column = serde_json::from_str(r#"{"name":"a","values":["x"]}"#).unwrap();
        assert_eq!(col2.rules.enum_values.as_ref().unwrap().len(), 1);
        let col3: Column = serde_json::from_str(r#"{"name":"a","type_data":"int"}"#).unwrap();
        assert!(col3.rules.is_empty());
    }

    // --- WebResponse ---

    #[test]
    fn test_web_response_serialization() {
        let resp = WebResponse {
            success: true,
            message: "OK".to_string(),
            total_data: 1,
            data: serde_json::json!({"id": 1}),
        };
        let json = serde_json::to_value(&resp).unwrap();
        assert_eq!(json["success"], true);
        assert_eq!(json["message"], "OK");
        assert_eq!(json["total_data"], 1);
    }

    // --- ActionTrigger Serde ---

    #[test]
    fn test_action_trigger_serde_roundtrip() {
        let json = r#"{
            "name": "sales_order_fulfillment",
            "event": "on_update",
            "condition": {
                "field": "status",
                "from": ["APPROVED", "PENDING"],
                "to": "SHIPPED"
            },
            "actions": [
                {
                    "type": "iterate_detail",
                    "detail_table": "transaction_sales_order_item",
                    "foreign_key": "sales_order_id",
                    "actions": [
                        {
                            "type": "update",
                            "target_table": "transaction_product_lot",
                            "filter": { "product_id": "{item.product_id}" },
                            "set": { "qty": "qty - {item.qty}" },
                            "validate": { "min": { "qty": 0 }, "error_message": "Insufficient stock" }
                        }
                    ]
                },
                {
                    "type": "insert",
                    "target_table": "transaction_account_receivable",
                    "fields": {
                        "customer_id": "{parent.customer_id}",
                        "total_receivable": "{parent.total_net}",
                        "status": "UNPAID"
                    }
                }
            ]
        }"#;

        let trigger: ActionTrigger = serde_json::from_str(json).unwrap();
        assert_eq!(trigger.name, "sales_order_fulfillment");
        assert_eq!(trigger.event, "on_update");
        let cond = trigger.condition.unwrap();
        assert_eq!(cond.field, "status");
        assert_eq!(cond.to, Some(serde_json::json!("SHIPPED")));
        assert_eq!(trigger.actions.len(), 2);
        assert_eq!(trigger.actions[0].action_type, "iterate_detail");
        assert_eq!(trigger.actions[0].detail_table.as_deref(), Some("transaction_sales_order_item"));
        assert_eq!(trigger.actions[1].action_type, "insert");
        assert_eq!(trigger.actions[1].target_table, "transaction_account_receivable");
    }

    #[test]
    fn test_table_schema_backward_compatibility_without_triggers() {
        let json = r#"{
            "table": "legacy_table",
            "columns": []
        }"#;
        let schema: TableSchema = serde_json::from_str(json).unwrap();
        assert_eq!(schema.table, "legacy_table");
        assert!(schema.action_triggers.is_empty(), "Schemas without action_triggers should default to empty vec");
    }

    #[test]
    fn test_table_schema_with_triggers_alias() {
        let json = r#"{
            "table": "sample_table",
            "triggers": [
                {
                    "name": "auto_log",
                    "event": "on_update",
                    "actions": []
                }
            ]
        }"#;
        let schema: TableSchema = serde_json::from_str(json).unwrap();
        assert_eq!(schema.action_triggers.len(), 1);
        assert_eq!(schema.action_triggers[0].name, "auto_log");
    }

    #[test]
    fn test_erp_state_machine_and_locked_when_serde() {
        let json = r#"{
            "table": "transaction_sales_order",
            "locked_when": {
                "status": ["SHIPPED", "PAID", "VOID"]
            },
            "state_machine": {
                "field": "status",
                "initial": "DRAFT",
                "transitions": [
                    { "from": "DRAFT", "to": "APPROVED", "roles": ["manager"] },
                    { "from": "APPROVED", "to": "SHIPPED", "roles": ["warehouse"] },
                    { "from": ["DRAFT", "APPROVED"], "to": "CANCELLED", "roles": ["admin"] }
                ]
            }
        }"#;

        let schema: TableSchema = serde_json::from_str(json).unwrap();
        assert_eq!(schema.table, "transaction_sales_order");

        let lock_cfg = &schema.locked_when[0];
        let conds = lock_cfg.get_conditions();
        assert!(conds.contains_key("status"));

        let sm = schema.state_machine.unwrap();
        assert_eq!(sm.field, "status");
        assert_eq!(sm.transitions.len(), 3);
        assert_eq!(sm.transitions[0].to, "APPROVED");
        assert_eq!(sm.transitions[0].roles, vec!["manager"]);
        assert_eq!(sm.transitions[0].actor_column, None);
        assert_eq!(sm.transitions[0].actor_claim, None);
        assert!(sm.transitions[0].not_same_as.is_empty());
    }

    #[test]
    fn locked_when_accepts_object_or_array_and_round_trips() {
        let object = serde_json::json!({ "status": ["CLOSED"], "except_columns": ["notes"] });
        let array = serde_json::json!([object.clone(), { "status": "VOID", "except_columns": [] }]);
        for (cfg, len) in [(object, 1), (array, 2)] {
            let s: TableSchema = serde_json::from_value(serde_json::json!({ "locked_when": cfg.clone() })).unwrap();
            assert_eq!(s.locked_when.len(), len);
            assert_eq!(serde_json::to_value(&s).unwrap()["locked_when"], cfg);
        }
        for cfg in [serde_json::json!({}), serde_json::json!({ "locked_when": null })] {
            let s: TableSchema = serde_json::from_value(cfg).unwrap();
            assert!(s.locked_when.is_empty());
            let back: TableSchema = serde_json::from_value(serde_json::to_value(&s).unwrap()).unwrap();
            assert!(back.locked_when.is_empty());
        }
        assert!(serde_json::from_value::<TableSchema>(serde_json::json!({ "locked_when": ["CLOSED"] })).is_err());
    }

    #[test]
    fn require_reason_serde_forms() {
        let parse = |v: serde_json::Value| {
            serde_json::from_value::<StateTransition>(serde_json::json!({ "from": "A", "to": "B", "require_reason": v }))
                .map(|t| t.require_reason)
        };
        assert_eq!(parse(serde_json::json!(true)).unwrap(), Some(RequireReason { column: None }));
        assert_eq!(parse(serde_json::json!(false)).unwrap(), None);
        assert_eq!(parse(serde_json::json!({ "column": "r" })).unwrap(), Some(RequireReason { column: Some("r".into()) }));
        assert!(parse(serde_json::json!({ "colum": "r" })).is_err(), "typo must not be ignored");
    }

    #[test]
    fn test_state_machine_record_level_guards_serde() {
        let json = r#"{
            "table": "plant_capas",
            "state_machine": {
                "field": "status",
                "initial": "ROOT_CAUSE_ANALYSIS",
                "actor_claim": "cs",
                "transitions": [
                    {
                        "from": "ROOT_CAUSE_ANALYSIS",
                        "to": "ACTION_PLANNING",
                        "actor_column": "pic_nip"
                    },
                    {
                        "from": "EVALUATION_APPROVAL",
                        "to": "IMPLEMENTATION",
                        "roles": ["plant_qa_manager"],
                        "actor_claim": "id",
                        "not_same_as": ["prepared_by", "pic_nip"]
                    }
                ]
            }
        }"#;

        let schema: TableSchema = serde_json::from_str(json).unwrap();
        let sm = schema.state_machine.unwrap();
        assert_eq!(sm.actor_claim.as_deref(), Some("cs"));
        assert_eq!(sm.transitions.len(), 2);
        assert_eq!(sm.transitions[0].actor_column.as_deref(), Some("pic_nip"));
        assert_eq!(sm.transitions[0].actor_claim, None);
        assert!(sm.transitions[0].not_same_as.is_empty());
        assert_eq!(sm.transitions[1].roles, vec!["plant_qa_manager"]);
        assert_eq!(sm.transitions[1].actor_claim.as_deref(), Some("id"));
        assert_eq!(sm.transitions[1].not_same_as, vec!["prepared_by", "pic_nip"]);
    }

    #[test]
    fn test_state_machine_require_signature_serde() {
        let json = r#"{
            "table": "plant_capas",
            "state_machine": {
                "field": "status",
                "transitions": [
                    {
                        "from": "EVALUATION_APPROVAL",
                        "to": "IMPLEMENTATION",
                        "roles": ["plant_qa_manager"],
                        "require_signature": {
                            "meaning_column": "approved_meaning",
                            "by_column": "approved_by",
                            "at_column": "approved_at"
                        }
                    }
                ]
            }
        }"#;
        let schema: TableSchema = serde_json::from_str(json).unwrap();
        let sig = schema.state_machine.unwrap().transitions[0]
            .require_signature
            .clone()
            .expect("require_signature parsed");
        assert_eq!(sig.meaning_column.as_deref(), Some("approved_meaning"));
        assert_eq!(sig.by_column.as_deref(), Some("approved_by"));
        assert_eq!(sig.at_column.as_deref(), Some("approved_at"));
        assert!(sig.allowed_meanings.is_empty());
    }

    #[test]
    fn test_trigger_action_assert_balanced_serde() {
        let json = r#"{
            "name": "gl_posting",
            "type": "insert_batch",
            "target_table": "transaction_general_ledger_line",
            "atomic": true,
            "validate": {
                "assert_balanced": {
                    "debit_field": "debit",
                    "credit_field": "credit",
                    "tolerance": 0.01
                }
            }
        }"#;

        let action: TriggerAction = serde_json::from_str(json).unwrap();
        assert_eq!(action.action_type, "insert_batch");
        assert_eq!(action.atomic, Some(true));
        let validate = action.validate.unwrap();
        let balanced = validate.assert_balanced.unwrap();
        assert_eq!(balanced.debit_field, "debit");
        assert_eq!(balanced.credit_field, "credit");
        assert_eq!(balanced.tolerance, Some(0.01));
    }

    #[test]
    fn test_trigger_action_lookup_and_accumulate_serde() {
        let json = r#"{
            "name": "lookup_product_cost",
            "type": "lookup",
            "target_table": "master_product",
            "as": "product",
            "filter": { "id": "{item.product_id}" },
            "optional": false,
            "accumulate": {
                "total_cogs": "item.qty * product.cost_price"
            }
        }"#;

        let action: TriggerAction = serde_json::from_str(json).unwrap();
        assert_eq!(action.action_type, "lookup");
        assert_eq!(action.target_table, "master_product");
        assert_eq!(action.alias, Some("product".to_string()));
        assert_eq!(action.optional, Some(false));
        let acc = action.accumulate.unwrap();
        assert_eq!(acc.get("total_cogs").unwrap(), "item.qty * product.cost_price");
    }
}


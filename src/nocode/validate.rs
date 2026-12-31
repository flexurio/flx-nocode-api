use actix_web::{web::Data, HttpResponse, Responder};
use serde_json::{json, Value};

use crate::nocode::id_pattern::IdPattern;
use crate::nocode::repositories::data_read_repo::{parse_param_key, RESERVED_PARAMS};
use crate::{
    AppState, auth::{check_access, get_user_info_from_token}, log::log_output, model::{
        TableSchema, WebResponse,
    }
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

// NCO-VALIDATE
pub async fn check_table_design(
    state: Data<AppState>,
    route: String,
    table_schema_in: Arc<TableSchema>,
    req: actix_web::HttpRequest,
) -> impl Responder {
    if state.require_auth {
        let claims = match get_user_info_from_token(&req, state.clone()) {
            Ok(c) => c,
            Err(_) => {
                return HttpResponse::Unauthorized().json(WebResponse {
                    success: false,
                    message: "Invalid token".to_string(),
                    total_data: 0,
                    data: Value::Null,
                });
            }
        };

        if let Err(e) = check_access(&claims, &req) {
            return HttpResponse::Unauthorized().json(WebResponse {
                success: false,
                message: format!("Unauthorized: {}", e),
                total_data: 0,
                data: Value::Null,
            });
        }
    }

    // get table schema from table_schemas where table = route
    // let table_schema = filter_table_schema(&table_schemas, route.clone()).await; -- Use passed schema
    let table_schema = table_schema_in.as_ref().clone(); // Clone for validation mutation or just deref? validate_table_design takes value
    if table_schema.table.is_empty() {
        let message_error = format!("Entity {} on folder config/{}.json not found", route, route);
        return HttpResponse::FailedDependency().json(WebResponse {
            success: false,
            message: message_error,
            total_data: 0,
            data: Value::Null,
        });
    }

    // Check table schema
    let mut design = validate_table_design(&table_schema);
    let mut guard_errors = crate::nocode::transition_guard::lint(&table_schema);
    guard_errors.extend(
        crate::nocode::transition_guard::check_against_database(
            state.db.as_ref(),
            state.db_type.as_str(),
            &table_schema,
        )
        .await,
    );
    if table_schema.report.is_some() {
        // A report has neither keys nor storage types of its own.
        design = Ok(());
        guard_errors.extend(crate::nocode::report::lint(&table_schema));
        guard_errors.extend(crate::nocode::report::check_against_database(state.db.as_ref(), state.db_type.as_str(), &table_schema).await);
    }
    if !guard_errors.is_empty() {
        let mut errors = design.err().unwrap_or_default();
        errors.extend(guard_errors);
        design = Err(errors);
    }
    match design {
        Ok(_) => HttpResponse::Ok().json(WebResponse {
            success: true,
            message: "Table validated".to_string(),
            total_data: 1,
            data: json!(table_schema),
        }),
        Err(errors) => HttpResponse::BadRequest().json(WebResponse {
            success: false,
            message: "Schema validation failed".to_string(),
            total_data: 0,
            data: json!({ "errors": errors }),
        }),
    }
}

pub fn validate_table_design(design: &TableSchema) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();

    // Check if table exists
    if design.table.is_empty() {
        errors.push("Table name cannot be empty".to_string());
    }

    // Check primary key
    if design.primary_key.columns.is_empty() {
        errors.push("Primary key columns cannot be empty".to_string());
    } else {
        for pk_col in &design.primary_key.columns {
            if !design.columns.iter().any(|col| col.name == *pk_col) {
                errors.push(format!("Primary key column '{}' does not exist in columns", pk_col));
            }
        }
    }

    // Check columns
    if design.columns.is_empty() {
        errors.push("Columns cannot be empty".to_string());
    } else {
        // Validasi type_data
        let allowed_types = [
            "char", "varchar", "text", "longtext", "mediumtext", "tinytext",
            "int", "tinyint", "smallint", "mediumint", "bigint",
            "float", "double", "decimal",
            "date", "datetime", "timestamp", "time", "year",
            "blob", "longblob", "mediumblob", "tinyblob",
            "json", "boolean", "bool", "enum"
        ];

        for col in &design.columns {
            let lower_type = col.type_data.to_lowercase();
            let is_valid = allowed_types.iter().any(|&t| lower_type.starts_with(t));
            
            if !is_valid {
                 errors.push(format!(
                    "Column '{}' has invalid type_data '{}'. Allowed types are: {:?}", 
                    col.name, col.type_data, allowed_types
                ));
            }
        }
    }

    // Check indexes
    for index in &design.indexes {
        for index_col in &index.columns {
            if !design.columns.iter().any(|col| col.name == *index_col) {
                errors.push(format!("Index column '{}' does not exist in columns", index_col));
            }
            if design.primary_key.columns.contains(index_col) {
                errors.push(format!("Primary key column '{}' should not be indexed", index_col));
            }
        }
    }

    // Check GET parameters
    let required_params = ["search", "page", "sort", "ascending", "limit"];
    let has_required_params = required_params
        .iter()
        .all(|p| design.get.parameters.contains(&p.to_string()));

    if !has_required_params && design.get.enable_method {
         errors.push("GET parameters must contain search, page, sort, ascending, limit".to_string());
    }

    // Declarations are parsed with the same function the runtime uses to build
    // filters, so `/validate` and `GET /<route>` cannot disagree on the format:
    // `col.op` is a column of this entity, `table.col.op` names a joined table.
    for param in &design.get.parameters {
        let clean = param.trim_start_matches('*');
        if RESERVED_PARAMS.contains(&clean) || clean.contains("paramjoin") || clean.contains("deleted_at") {
            continue;
        }
        for part in clean.split('|') {
            let col = match parse_param_key(part, &design.table, "", true) {
                Ok((col, _, _)) => col,
                Err(e) => {
                    errors.push(format!("GET parameter '{}' is invalid: {}", param, e));
                    continue;
                }
            };
            let qualified = col.key.split("->").next().unwrap_or_default();
            let (table, column) = qualified.rsplit_once('.').unwrap_or((design.table.as_str(), qualified));

            if table != design.table {
                // Joined columns are indexed by their own entity, not this one.
                let joined = design.get.join_tables.iter()
                    .any(|jt| jt.table == table && jt.columns.iter().any(|c| c == column));
                if !joined {
                    errors.push(format!("GET parameter '{}' does not exist in columns or joined tables", param));
                }
            } else if !design.columns.iter().any(|c| c.name == column) {
                errors.push(format!("GET parameter '{}' does not exist in columns or joined tables", param));
            } else if col.json_path.is_none()
                && !design.primary_key.columns.iter().any(|c| c == column)
                && !design.indexes.iter().any(|idx| idx.columns.iter().any(|c| c == column))
            {
                errors.push(format!("GET parameter '{}' is not indexed (and not PK)", param));
            }
        }
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

// ── Startup configuration linter (NCO-LINT) ───────────────────────────────────
//
// Pure, DB-free checks over every loaded entity schema. Runs once at boot
// (see `startup::run_config_lint`) so semantic config mistakes surface as a
// clear startup failure instead of a runtime SQL error or a silent no-op.

/// Result of [`lint_schemas`] / [`lint_raw_entity`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct LintReport {
    /// Fatal problems: in strict mode the process refuses to start.
    pub errors: Vec<String>,
    /// Suspicious but tolerated configuration.
    pub warnings: Vec<String>,
}

impl LintReport {
    pub fn is_clean(&self) -> bool {
        self.errors.is_empty()
    }

    fn error(&mut self, route: &str, msg: impl AsRef<str>) {
        self.errors.push(format!("[{}] {}", route, msg.as_ref()));
    }

    fn warn(&mut self, route: &str, msg: impl AsRef<str>) {
        self.warnings.push(format!("[{}] {}", route, msg.as_ref()));
    }

    /// Append another report's findings.
    pub fn merge(&mut self, other: LintReport) {
        self.errors.extend(other.errors);
        self.warnings.extend(other.warnings);
    }
}

/// Operator suffixes understood by `helpers::split_column_operator` /
/// `helpers::operator_query`. Anything else silently degrades to `=` at
/// runtime, which is exactly the kind of mistake the linter must catch.
pub const SUPPORTED_PARAM_OPERATORS: &[&str] = crate::helpers::SUPPORTED_OPERATORS;

/// GET parameters with special meaning (not column filters).
pub const RESERVED_GET_PARAMS: &[&str] = &["search", "page", "sort", "ascending", "limit", "redis"];

/// Trigger events after `normalize_trigger_event`.
pub const SUPPORTED_TRIGGER_EVENTS: &[&str] = &["update", "create", "delete", "restore", "status_change", "any"];

/// Top-level keys an entity JSON file may contain.
pub const KNOWN_TOP_LEVEL_KEYS: &[&str] = &[
    "table", "primary_key", "foreign_keys", "columns", "indexes", "details",
    "action_triggers", "triggers", "redis", "get", "post", "put", "del", "patch", "trace",
    "locked_when", "period_lock", "state_machine", "audit_trail", "auto_generate", "seed", "collate", "position", "search_columns", "webhooks", "schedules", "http_cache_secs", "strict_filters", "row_scope", "validations", "report", "label", "description", "ui",
];

/// Keys a `columns[]` object may contain (mirrors `model::Column` + aliases).
pub const KNOWN_COLUMN_KEYS: &[&str] = &[
    "name", "auto_increment", "nullable", "type_data", "function", "function_endpoint",
    "function_endpoint_path", "encrypt", "decrypt_roles", "collate", "default", "default_value", "compute", "required_when", "label", "ui", "file",
    // flattened `model::FieldRules`
    "enum", "values", "enum_values", "pattern", "min", "max", "min_length", "max_length",
    "email", "url", "message",
];

/// Keys a `state_machine.transitions[]` object may contain (mirrors `model::StateTransition`).
pub const KNOWN_TRANSITION_KEYS: &[&str] = &[
    "from", "to", "roles", "actor_column", "actor_claim", "not_same_as", "require_signature", "guard", "guards",
    "require_columns", "require_reason", "approval",
];

/// Keys the `del` object may contain (mirrors `model::OperationDelete`).
pub const KNOWN_DELETE_KEYS: &[&str] = &[
    "enable_method", "pre_process", "columns", "type_delete", "post_process", "allowed_when",
];

/// `^[A-Za-z_][A-Za-z0-9_]*$` without pulling in a regex at startup.
pub fn is_valid_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Outcome of resolving a column reference against a schema set.
enum ColRef {
    /// Resolved to a column of the entity itself (or skipped: expression).
    Ok,
    /// Unqualified / self-qualified column that the entity does not define.
    MissingLocal(String),
    /// `other_table.col` where the qualifier is not the entity: the table is
    /// loaded but has no such column, or the qualifier is unknown altogether.
    UnknownQualified(String),
}

/// Strip `table.` qualifier / ` as alias` / trailing `*` / ORDER BY direction.
fn normalize_column_ref(raw: &str) -> Option<(Option<String>, String)> {
    let mut s = raw.trim();
    if s.is_empty() || s.contains('(') {
        return None; // expression / aggregate: cannot be linted statically
    }
    // "col as alias" / "col AS alias"
    let lower = s.to_ascii_lowercase();
    if let Some(pos) = lower.find(" as ") {
        s = s[..pos].trim();
    }
    // ORDER BY: "-col", "col desc", "col ASC"
    if let Some((name, dir)) = s.rsplit_once(' ') {
        let d = dir.trim().to_ascii_lowercase();
        if d == "asc" || d == "desc" {
            s = name.trim();
        }
    }
    let s = s.trim_start_matches('-').trim_start_matches('*').trim_end_matches('*').trim();
    if s.is_empty() {
        return None;
    }
    match s.rsplit_once('.') {
        Some((q, c)) => Some((Some(q.trim().to_string()), c.trim().to_string())),
        None => Some((None, s.to_string())),
    }
}

struct LintCtx<'a> {
    schemas: &'a HashMap<String, Arc<TableSchema>>,
    /// Every route key and every `table` value, plus a map table→schema.
    by_table: HashMap<String, &'a TableSchema>,
}

impl<'a> LintCtx<'a> {
    fn find_schema(&self, name: &str) -> Option<&'a TableSchema> {
        if let Some(s) = self.schemas.get(name) {
            return Some(s.as_ref());
        }
        self.by_table.get(name).copied()
    }

    fn has_column(schema: &TableSchema, col: &str) -> bool {
        schema.columns.iter().any(|c| c.name == col)
    }

    fn resolve(&self, route: &str, schema: &TableSchema, raw: &str) -> ColRef {
        let (qualifier, col) = match normalize_column_ref(raw) {
            Some(x) => x,
            None => return ColRef::Ok,
        };
        match qualifier {
            None => {
                if Self::has_column(schema, &col) {
                    ColRef::Ok
                } else {
                    ColRef::MissingLocal(col)
                }
            }
            Some(q) if q == schema.table || q == route => {
                if Self::has_column(schema, &col) {
                    ColRef::Ok
                } else {
                    ColRef::MissingLocal(col)
                }
            }
            Some(q) => {
                // Join alias: "join_tables[].table" may be "tbl" or "tbl alias".
                let is_join_alias = schema.get.join_tables.iter().any(|jt| {
                    jt.table
                        .split_whitespace()
                        .any(|tok| tok == q)
                });
                match self.find_schema(&q) {
                    Some(other) if Self::has_column(other, &col) => ColRef::Ok,
                    Some(_) => ColRef::UnknownQualified(format!(
                        "'{}.{}' (table '{}' is loaded but has no column '{}')",
                        q, col, q, col
                    )),
                    None if is_join_alias => ColRef::Ok,
                    None => ColRef::UnknownQualified(format!(
                        "'{}.{}' (unknown table/alias '{}')",
                        q, col, q
                    )),
                }
            }
        }
    }

    /// Column reference that must be local: ERROR when missing locally,
    /// WARN when it points at an unknown join table.
    fn check_col(
        &self,
        report: &mut LintReport,
        route: &str,
        schema: &TableSchema,
        what: &str,
        raw: &str,
    ) {
        match self.resolve(route, schema, raw) {
            ColRef::Ok => {}
            ColRef::MissingLocal(c) => report.error(
                route,
                format!("{} '{}' refers to column '{}' which is not defined in columns", what, raw, c),
            ),
            ColRef::UnknownQualified(d) => {
                report.warn(route, format!("{} references {}", what, d))
            }
        }
    }
}

/// True when `raw` (a post/put column entry) is not a stored column but is read
/// by a column generator through `{request.<name>}`.
fn is_request_input(schema: &TableSchema, raw: &str) -> bool {
    let name = raw.trim().trim_end_matches('*').trim();
    if name.is_empty() || schema.columns.iter().any(|c| c.name == name) {
        return false;
    }
    let token = format!("{{request.{}}}", name);
    schema
        .columns
        .iter()
        .any(|c| c.function.contains(&token) || c.function_endpoint.contains(&token))
}

fn check_identifier(report: &mut LintReport, route: &str, what: &str, value: &str) {
    if !is_valid_identifier(value) {
        report.error(
            route,
            format!(
                "{} '{}' is not a valid SQL identifier (expected ^[A-Za-z_][A-Za-z0-9_]*$)",
                what, value
            ),
        );
    }
}

fn is_text_type(type_data: &str) -> bool {
    let t = type_data.trim().to_ascii_lowercase();
    t.starts_with("varchar") || t.starts_with("char") || t.ends_with("text") || t.starts_with("nvarchar")
}

/// A string default that DDL would emit raw and that is neither quoted, a
/// function/keyword, nor numeric/boolean — on a text column it is almost
/// certainly a forgotten pair of quotes.
fn default_looks_like_bare_literal(default: &str) -> bool {
    let d = default.trim();
    if d.is_empty() {
        return false;
    }
    if d.starts_with('\'') || d.starts_with('"') || d.contains('(') {
        return false;
    }
    let lower = d.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "null" | "true" | "false" | "current_timestamp" | "current_date" | "current_time" | "now"
    ) {
        return false;
    }
    d.parse::<f64>().is_err()
}

const TRIGGER_ACTION_TYPES: &[&str] = &[
    "lookup", "fetch", "accumulate", "sum", "iterate_detail", "loop_detail", "for_each_detail", "update", "decrement",
    "insert", "create_record", "insert_batch", "create_records", "create_via_route", "update_via_route", "delete",
    "delete_via_route", "email", "webhook", "sql",
];

fn lint_trigger_actions(
    ctx: &LintCtx<'_>,
    report: &mut LintReport,
    route: &str,
    trigger_name: &str,
    actions: &[crate::model::TriggerAction],
) {
    for action in actions {
        let label = action
            .name
            .as_deref()
            .filter(|n| !n.is_empty())
            .unwrap_or(action.action_type.as_str());
        for (field, value) in [
            ("target_table", action.target_table.as_str()),
            ("detail_table", action.detail_table.as_deref().unwrap_or("")),
        ] {
            if value.is_empty() {
                continue;
            }
            check_identifier(
                report,
                route,
                &format!("action_triggers '{}' action '{}' {}", trigger_name, label, field),
                value,
            );
            if ctx.find_schema(value).is_none() {
                report.warn(
                    route,
                    format!(
                        "action_triggers '{}' action '{}' {} '{}' is not a loaded entity table",
                        trigger_name, label, field, value
                    ),
                );
            }
        }
        let action_type = action.action_type.to_ascii_lowercase();
        if matches!(action_type.as_str(), "update" | "decrement" | "insert" | "insert_batch")
            && let Some(target) = ctx.find_schema(&action.target_table)
        {
            let state = target.state_machine.as_ref().map(|s| s.field.as_str()).filter(|f| !f.is_empty());
            let update = matches!(action_type.as_str(), "update" | "decrement");
            let skipped = if update && !target.locked_when.is_empty() {
                Some("locked_when")
            } else if state.is_some_and(|s| !update || action.set.as_ref().is_some_and(|set| set.contains_key(s))) {
                Some("state_machine")
            } else {
                None
            };
            if let Some(rule) = skipped {
                report.warn(
                    route,
                    format!(
                        "action_triggers '{}' action '{}' writes '{}' directly and skips its {}; use {} to apply it",
                        trigger_name,
                        label,
                        action.target_table,
                        rule,
                        if update { "update_via_route" } else { "create_via_route" }
                    ),
                );
            }
        }
        let what = format!("action_triggers '{}' action '{}'", trigger_name, label);
        if let Some(lines) = action.lines.as_deref()
            && !matches!(lines.trim().to_ascii_lowercase().as_str(), "old" | "new")
        {
            report.error(route, format!("{} has unknown lines '{}' (expected 'new' or 'old')", what, lines));
        }
        if let Some(min) = action.validate.as_ref().and_then(|v| v.min.as_ref()) {
            for (col, value) in min {
                let text = value.as_str().map_or_else(|| value.to_string(), str::to_string);
                if text.trim().parse::<rust_decimal::Decimal>().is_err() {
                    report.error(route, format!("{} validate.min of '{}' is not a number: '{}'", what, col, text));
                }
            }
        }
        if matches!(action_type.as_str(), "update" | "decrement") {
            for (col, value) in action.set.iter().flatten() {
                // Written as `{current} - x` or `qty - x`.
                let rest = value.as_str().and_then(|v| v.split_once("{current}").map(|(_, rest)| rest).or_else(|| v.trim_start().strip_prefix(col.as_str())));
                let takes = rest.is_some_and(|rest| rest.trim_start().starts_with('-'));
                let floor = action.validate.as_ref().and_then(|v| v.min.as_ref()).is_some_and(|m| m.contains_key(col));
                if takes && !floor {
                    report.warn(route, format!("{} takes from '{}' without validate.min: it can fall below zero", what, col));
                }
            }
        }
        match action_type.as_str() {
            "email" => action.email.lint().into_iter().for_each(|e| report.error(route, format!("{} {}", what, e))),
            "webhook" => {
                if let Err(e) = crate::nocode::message::webhook_url(action.url.as_deref().unwrap_or(""), &|_| String::new()) {
                    report.error(route, format!("{} {}", what, e));
                }
            }
            "delete" => {
                if action.target_table.trim().is_empty() || action.filter.as_ref().is_none_or(|f| f.is_empty()) {
                    report.error(route, format!("{} requires 'target_table' and a non-empty 'filter'", what));
                }
                if ctx.find_schema(&action.target_table).is_some_and(|t| !t.locked_when.is_empty() || !t.del.allowed_when.is_empty()) {
                    report.warn(route, format!("{} deletes from '{}' directly and skips its locked_when / del.allowed_when; use delete_via_route to apply them", what, action.target_table));
                }
            }
            "delete_via_route" => {
                let target = action.route.as_deref().unwrap_or("");
                if !ctx.schemas.contains_key(target) {
                    report.error(route, format!("{} route '{}' is not a loaded route (routes.json)", what, target));
                }
            }
            _ => {}
        }
        if !TRIGGER_ACTION_TYPES.contains(&action_type.as_str()) {
            report.error(route, format!("action_triggers '{}' has unsupported action type '{}'", trigger_name, action.action_type));
        }
        if matches!(action_type.as_str(), "update_via_route" | "delete_via_route") && action.id.as_deref().is_none_or(|i| i.trim().is_empty()) {
            report.error(route, format!("action_triggers '{}' action '{}' requires 'id'", trigger_name, label));
        }
        if matches!(action_type.as_str(), "create_via_route" | "update_via_route") {
            lint_via_route(ctx, report, route, &format!("action_triggers '{}' action '{}'", trigger_name, label), action);
        }
        if let Some(e) = action.condition.as_ref().and_then(|c| c.expression.as_deref())
            && let Some(schema) = ctx.schemas.get(route)
        {
            let what = format!("action_triggers '{}' action '{}' condition.expression", trigger_name, label);
            lint_expression(ctx, report, route, &what, e, schema, &[], false);
        }
        if let Some(nested) = &action.actions {
            lint_trigger_actions(ctx, report, route, trigger_name, nested);
        }
    }
}

/// Parse `src` and check its names against `schema`. `prefixes` are the namespaces available where
/// the expression runs; with `strict` every other name must be a column or a detail.
#[allow(clippy::too_many_arguments)]
fn lint_expression(
    ctx: &LintCtx<'_>,
    report: &mut LintReport,
    route: &str,
    what: &str,
    src: &str,
    schema: &TableSchema,
    prefixes: &[&str],
    strict: bool,
) {
    let expr = match crate::nocode::expr::Expr::parse(src) {
        Ok(e) => e,
        Err(e) => return report.error(route, format!("{} '{}': {}", what, src, e)),
    };
    let detail = |name: &str| schema.details.iter().find(|d| d.field == name);
    for (name, list) in expr.names() {
        let (first, rest) = name.split_once('.').map_or((name.as_str(), None), |(a, b)| (a, Some(b)));
        if first == "user" {
            continue;
        }
        // `parent.<column>` on a line; in a trigger `parent` is the record itself.
        if first == "parent" && !prefixes.contains(&"parent") {
            let owners: Vec<&Arc<TableSchema>> =
                ctx.schemas.values().filter(|p| p.details.iter().any(|d| d.target_table.eq_ignore_ascii_case(&schema.table))).collect();
            let column = rest.unwrap_or("");
            if owners.is_empty() {
                report.error(route, format!("{} '{}': no entity has '{}' as details[], so there is no parent", what, src, schema.table));
            } else if owners.iter().any(|p| !LintCtx::has_column(p, column)) {
                report.error(route, format!("{} '{}': '{}' is not a column of the parent", what, src, column));
            }
            continue;
        }
        let (first, rest) = match rest {
            Some(rest) if prefixes.contains(&first) => rest.split_once('.').map_or((rest, None), |(a, b)| (a, Some(b))),
            _ => (first, rest),
        };
        let line = list.as_deref().and_then(detail).and_then(|d| ctx.find_schema(&d.target_table));
        if !strict || line.is_some_and(|l| LintCtx::has_column(l, first)) {
            continue;
        }
        if let (Some(d), Some(col)) = (detail(first), rest) {
            if ctx.find_schema(&d.target_table).is_some_and(|l| !LintCtx::has_column(l, col)) {
                report.error(route, format!("{} '{}': '{}' is not a column of '{}'", what, src, col, d.target_table));
            }
        } else if detail(first).is_none() && !LintCtx::has_column(schema, first) {
            report.error(route, format!("{} '{}': unknown name '{}'", what, src, name));
        }
    }
}

fn lint_via_route(
    ctx: &LintCtx<'_>,
    report: &mut LintReport,
    route: &str,
    what: &str,
    action: &crate::model::TriggerAction,
) {
    let target_route = action.route.as_deref().unwrap_or("");
    let Some(target) = ctx.schemas.get(target_route) else {
        report.error(route, format!("{} route '{}' is not a loaded route (routes.json)", what, target_route));
        return;
    };
    match &action.body {
        None => report.error(route, format!("{} requires 'body'", what)),
        Some(body) => {
            for key in body.keys() {
                if !LintCtx::has_column(target, key)
                    && !target.details.iter().any(|d| d.field == *key)
                    && !is_request_input(target, key)
                {
                    report.warn(
                        route,
                        format!("{} body key '{}' is neither a column nor a details field of '{}'", what, key, target_route),
                    );
                }
            }
        }
    }
    if let Some(alias) = action.alias.as_deref()
        && matches!(alias, "parent" | "item" | "lookup" | "request" | "user" | "acc" | "accumulated")
    {
        report.error(route, format!("{} alias '{}' is a reserved name", what, alias));
    }
    if let (Some(set), Some(parent)) = (&action.then_set_parent, ctx.schemas.get(route)) {
        for col in set.keys() {
            if !LintCtx::has_column(parent, col) {
                report.error(route, format!("{} then_set_parent '{}' is not a column of this entity", what, col));
            }
        }
    }
}

/// Column `col` of this entity is covered by an index (any position) or is the primary key.
fn is_indexed(schema: &TableSchema, col: &str) -> bool {
    schema.primary_key.columns.iter().any(|c| c == col)
        || schema.indexes.iter().any(|ix| ix.columns.iter().any(|c| c == col))
}

/// Performance advisory: every column a client may filter or sort on should be
/// indexed, otherwise each such request scans the table.
fn lint_index_coverage(report: &mut LintReport, route: &str, schema: &TableSchema) {
    let mut flagged: Vec<String> = Vec::new();
    let mut consider = |raw: &str, what: &str, flagged: &mut Vec<String>| {
        let clean = raw.trim_start_matches('*');
        if clean.is_empty() || clean.contains("paramjoin") || crate::nocode::repositories::data_read_repo::RESERVED_PARAMS.contains(&clean) {
            return;
        }
        for part in clean.split('|') {
            // `col.op` / `col->path.op` / `table.col.op`
            let key = part.split("->").next().unwrap_or(part);
            let col = match key.rsplit_once('.') {
                Some((c, op)) if crate::helpers::is_supported_operator(op) => c,
                _ => key,
            };
            let bare = col.rsplit('.').next().unwrap_or(col).trim().trim_start_matches('-');
            let qualifier = col.rsplit_once('.').map(|(q, _)| q);
            if let Some(q) = qualifier
                && q != schema.table
                && q != route
            {
                continue; // joined table: cannot judge here
            }
            if LintCtx::has_column(schema, bare) && !is_indexed(schema, bare) && !flagged.iter().any(|f| f == bare) {
                flagged.push(bare.to_string());
                report.warn(
                    route,
                    format!(
                        "{} '{}' allows filtering/sorting on column '{}' which has no index: every such request scans the table (add it to indexes[])",
                        what, raw, bare
                    ),
                );
            }
        }
    };
    for p in &schema.get.parameters {
        consider(p, "get.parameters", &mut flagged);
    }
    for o in &schema.get.order_by {
        consider(o, "get.order_by", &mut flagged);
    }
    for c in &schema.search_columns {
        if !LintCtx::has_column(schema, c) {
            report.error(route, format!("search_columns references unknown column '{}'", c));
        }
    }
    if !schema.search_columns.is_empty() {
        let dbt = std::env::var("DB_TYPE").unwrap_or_default().to_ascii_lowercase();
        if dbt != "postgres" {
            report.warn(
                route,
                format!(
                    "search_columns is configured but DB_TYPE={} has no transparent trigram index: `?search=` will use LIKE scans",
                    if dbt.is_empty() { "<unset>" } else { &dbt }
                ),
            );
        }
    }
}

fn lint_webhooks(report: &mut LintReport, route: &str, schema: &TableSchema) {
    for (i, w) in schema.webhooks.iter().enumerate() {
        if !(w.url.starts_with("http://") || w.url.starts_with("https://")) {
            report.error(route, format!("webhooks[{}].url '{}' must start with http:// or https://", i, w.url));
        }
        if !matches!(w.event.as_str(), "on_create" | "on_update" | "on_delete" | "on_restore" | "on_approval" | "*") {
            report.warn(route, format!("webhooks[{}].event '{}' is not on_create, on_update, on_delete, on_restore, on_approval or *; only a schedule can send it", i, w.event));
        }
    }
}

fn lint_computed(ctx: &LintCtx<'_>, report: &mut LintReport, route: &str, schema: &TableSchema) {
    let lint = |report: &mut LintReport, what: String, src: &str| {
        lint_expression(ctx, report, route, &what, src, schema, &["record", "old"], true);
    };
    for col in &schema.columns {
        if !col.required_when.is_empty() {
            lint(report, format!("required_when of '{}'", col.name), &col.required_when);
        }
        if col.compute.is_empty() {
            continue;
        }
        lint(report, format!("compute of '{}'", col.name), &col.compute);
        if col.encrypt || col.auto_increment || !col.function.is_empty() || schema.primary_key.columns.contains(&col.name) {
            report.error(route, format!("column '{}': compute cannot be combined with encrypt, auto_increment, function or the primary key", col.name));
        }
        if schema.post.columns.iter().chain(&schema.put.columns).any(|c| c.split_once('=').is_some_and(|(n, _)| n == col.name)) {
            report.error(route, format!("column '{}' has both compute and a formula in post/put.columns", col.name));
        }
    }
    for name in crate::nocode::computed::cycles(schema) {
        report.error(route, format!("compute of '{}' depends on itself", name));
    }
    for (i, rule) in schema.validations.iter().enumerate() {
        lint(report, format!("validations[{}].expr", i), &rule.expr);
        if let Some(when) = &rule.when {
            lint(report, format!("validations[{}].when", i), when);
        }
        if rule.message.trim().is_empty() {
            report.error(route, format!("validations[{}] needs a message", i));
        }
        for event in rule.on.iter().filter(|e| !["create", "update"].contains(&e.to_ascii_lowercase().as_str())) {
            report.error(route, format!("validations[{}].on: '{}' is not 'create' or 'update'", i, event));
        }
    }
}

fn lint_row_scope(ctx: &LintCtx<'_>, report: &mut LintReport, route: &str, schema: &TableSchema) {
    let Some(def) = &schema.row_scope else { return };
    for problem in crate::nocode::row_scope::lint(schema, &def.filter) {
        report.error(route, problem);
    }
    // `POST` keeps only its `columns`: a scope column missing there is never stored.
    let accepted = |name: &str| {
        schema.post.columns.is_empty()
            || schema.post.columns.iter().any(|c| c.split('=').next().unwrap_or(c).trim_end_matches('*').trim() == name)
    };
    for (column, _) in def.filter.as_object().into_iter().flatten() {
        if schema.post.enable_method && !accepted(column) && column != "created_by_id" {
            report.warn(route, format!("row_scope column '{}' is not in post.columns: a scoped caller cannot create records", column));
        }
    }
    for detail in &schema.details {
        let Some(child) = ctx.by_table.get(&detail.target_table) else { continue };
        if child.get.enable_method && child.row_scope.is_none() {
            report.warn(
                route,
                format!("'{}' has no row_scope: lines of records outside the scope can be read on its own route", detail.target_table),
            );
        }
    }
}

/// Lint `rules.json`: a rule that does not parse grants nothing, and `row_scope` must name columns.
pub fn lint_rules(raw: &Value, schemas: &HashMap<String, Arc<TableSchema>>) -> LintReport {
    let mut report = LintReport::default();
    let rules = crate::auth::parse_rules_value(raw);
    let declared = raw.get("rule").unwrap_or(raw).as_array().map_or(0, Vec::len);
    if rules.is_empty() && declared > 0 {
        report.error("rules.json", "the rules cannot be read (wrong type or missing key); every request would be refused");
    }
    let mut scoped: HashMap<String, Vec<(String, bool)>> = HashMap::new();
    for rule in &rules {
        let Some(route) = rule.endpoint.split('/').find(|s| !s.is_empty()) else { continue };
        let Some(schema) = schemas.get(route) else { continue };
        for allow in &rule.allows {
            for problem in allow.row_scope.iter().flat_map(|f| crate::nocode::row_scope::lint(schema, f)) {
                report.error(route, format!("rules.json {} {}: {}", allow.method, rule.endpoint, problem));
            }
            let methods = scoped.entry(route.to_string()).or_default();
            let name = format!("{} {}", allow.method.to_uppercase(), rule.endpoint);
            match methods.iter_mut().find(|(m, _)| *m == name) {
                Some((_, has)) => *has |= allow.row_scope.is_some(),
                None => methods.push((name, allow.row_scope.is_some())),
            }
        }
    }
    for (route, methods) in scoped {
        let open: Vec<&str> = methods.iter().filter(|(_, has)| !has).map(|(m, _)| m.as_str()).collect();
        if open.len() < methods.len() && !open.is_empty() {
            report.warn(&route, format!("rules.json limits rows on some endpoints but not on: {}", open.join(", ")));
        }
    }
    report
}

/// Every `template` of an `email` action has its file in `dir`.
pub fn lint_email_templates(dir: &str, schemas: &HashMap<String, Arc<TableSchema>>, schedules: &[crate::model::ScheduleDef]) -> LintReport {
    fn walk<'a>(actions: &'a [crate::model::TriggerAction], out: &mut Vec<&'a crate::nocode::message::EmailDef>) {
        for action in actions {
            out.push(&action.email);
            walk(action.actions.as_deref().unwrap_or(&[]), out);
        }
    }
    let mut report = LintReport::default();
    let mut check = |label: &str, emails: Vec<&crate::nocode::message::EmailDef>| {
        for name in emails.iter().map(|e| e.template.trim()).filter(|t| !t.is_empty()) {
            if let Err(e) = crate::nocode::message::template_file(dir, name) {
                report.error(label, e);
            }
        }
    };
    for (route, schema) in schemas {
        let mut emails = Vec::new();
        schema.action_triggers.iter().for_each(|t| walk(&t.actions, &mut emails));
        check(route, emails);
    }
    for schedule in schedules {
        check(&format!("schedule:{}", schedule.name), schedule.actions.iter().map(|a| &a.email).collect());
    }
    report
}

/// Does every way through a `row_scope` filter fix `column`?
fn scopes_by(filter: &Value, column: &str) -> bool {
    match filter {
        Value::Array(options) => !options.is_empty() && options.iter().all(|f| scopes_by(f, column)),
        Value::Object(map) => map.contains_key(column),
        _ => false,
    }
}

/// `TENANT_COLUMN=company_id`: rows of one company must not be shown to another.
fn lint_tenant(report: &mut LintReport, route: &str, schema: &TableSchema, tenant: Option<&str>) {
    let Some(column) = tenant.map(str::trim).filter(|c| !c.is_empty()) else { return };
    let scoped = schema.row_scope.as_ref().is_some_and(|s| scopes_by(&s.filter, column));
    if LintCtx::has_column(schema, column) && !scoped {
        report.error(route, format!("has the TENANT_COLUMN '{}' but no row_scope on it: callers of one company see and change the rows of all", column));
    } else if !scoped && !schema.table.starts_with("flx_") {
        report.warn(route, format!("has no TENANT_COLUMN '{}': every company shares its rows", column));
    }
}

/// Mistakes that show only with real books: rounded money, slow references, states nobody reaches.
fn lint_books(report: &mut LintReport, route: &str, schema: &TableSchema) {
    if schema.report.is_some() {
        return;
    }
    if schema.primary_key.columns.is_empty() {
        report.warn(route, "has no primary_key: 'id' is assumed, and nothing prevents two records with the same one");
    }
    const AMOUNTS: [&str; 16] = [
        "amount", "total", "price", "cost", "balance", "debit", "credit", "tax", "discount", "qty", "quantity", "stock", "salary", "paid", "rate", "value",
    ];
    for col in &schema.columns {
        let (kind, name) = (col.type_data.to_ascii_lowercase(), col.name.to_ascii_lowercase());
        if ["float", "double", "real"].iter().any(|t| kind.starts_with(t)) && name.split('_').any(|part| AMOUNTS.contains(&part)) {
            report.warn(route, format!("column '{}' is '{}', which rounds amounts; use decimal(18,2) or similar", col.name, col.type_data));
        }
    }
    let leads = |c: &str| {
        schema.primary_key.columns.first().is_some_and(|p| p == c) || schema.indexes.iter().any(|ix| ix.columns.first().is_some_and(|f| f == c))
    };
    for fk in schema.foreign_keys.iter().filter(|fk| !leads(&fk.column)) {
        report.warn(route, format!("foreign key '{}' has no index: deleting a record of '{}' scans this table", fk.column, fk.reference_table));
    }
    let Some(sm) = &schema.state_machine else { return };
    let Some(initial) = sm.initial.as_deref().filter(|s| !s.is_empty()) else { return };
    let sources = |from: &Value| -> Vec<String> {
        let one = |v: &Value| v.as_str().map_or_else(|| v.to_string(), str::to_string);
        match from {
            Value::Array(list) => list.iter().map(one).collect(),
            other => vec![one(other)],
        }
    };
    let mut reached = vec![initial.to_ascii_lowercase()];
    let mut grew = true;
    while grew {
        grew = false;
        for t in &sm.transitions {
            let to = t.to.to_ascii_lowercase();
            if !reached.contains(&to) && sources(&t.from).iter().any(|f| f == "*" || reached.contains(&f.to_ascii_lowercase())) {
                reached.push(to);
                grew = true;
            }
        }
    }
    let mut lost: Vec<String> = sm.transitions.iter().flat_map(|t| sources(&t.from)).filter(|f| f != "*" && !reached.contains(&f.to_ascii_lowercase())).collect();
    lost.sort();
    lost.dedup();
    for state in lost {
        report.warn(route, format!("state_machine: no transition leads from '{}' to '{}'", initial, state));
    }
}

fn lint_one(ctx: &LintCtx<'_>, report: &mut LintReport, route: &str, schema: &TableSchema) {
    lint_tenant(report, route, schema, std::env::var("TENANT_COLUMN").ok().as_deref());
    lint_books(report, route, schema);
    for problem in crate::nocode::period_lock::lint(schema, schema.period_lock.as_ref().and_then(|l| ctx.find_schema(&l.table))) {
        report.error(route, problem);
    }
    lint_index_coverage(report, route, schema);
    lint_webhooks(report, route, schema);
    lint_row_scope(ctx, report, route, schema);
    lint_computed(ctx, report, route, schema);
    if (schema.state_machine.is_some() || !schema.locked_when.is_empty())
        && !LintCtx::has_column(schema, "version")
    {
        report.warn(
            route,
            "state_machine/locked_when without a `version` column: concurrent PUTs are serialised by the row lock, but clients cannot detect lost updates (add `version` int and send If-Match)",
        );
    }

    // ── Identifiers (SQL-injection guard) ────────────────────────────────
    check_identifier(report, route, "table", &schema.table);
    for col in &schema.columns {
        check_identifier(report, route, "column", &col.name);
    }
    for pk in &schema.primary_key.columns {
        check_identifier(report, route, "primary_key column", pk);
    }
    for fk in &schema.foreign_keys {
        check_identifier(report, route, "foreign_key column", &fk.column);
        check_identifier(report, route, "foreign_key reference_table", &fk.reference_table);
        check_identifier(report, route, "foreign_key reference_column", &fk.reference_column);
    }
    for idx in &schema.indexes {
        if !idx.name.is_empty() {
            check_identifier(report, route, "index name", &idx.name);
        }
        for c in &idx.columns {
            check_identifier(report, route, &format!("index '{}' column", idx.name), c);
        }
    }

    // ── Generated id pattern ─────────────────────────────────────────────
    if schema.primary_key.columns.len() > 1
        && let Some(col) = schema.columns.iter().find(|c| c.function.contains('~') && schema.primary_key.columns.contains(&c.name))
    {
        report.error(
            route,
            format!("column '{}' function '{}' contains '~', which separates the parts of a composite key in URLs", col.name, col.function),
        );
    }
    for col in schema.columns.iter().filter(|c| !c.function.is_empty()) {
        if !crate::nocode::repositories::data_read_repo::is_text_type(&col.type_data) {
            report.error(route, format!("column '{}' has a function but type '{}'; generated values are text", col.name, col.type_data));
        }
        match IdPattern::parse(&col.function) {
            Err(e) => report.error(route, format!("column '{}': {}", col.name, e)),
            Ok(Some(_)) => {}
            Ok(None) => {
                for (segment, problem) in crate::nocode::id_pattern::misread_segments(&col.function) {
                    report.warn(
                        route,
                        format!(
                            "column '{}' function '{}': segment '{}' {}; use the brace syntax for other separators, e.g. \"DRAF-{{YYYY}}-{{0000ID}}\"",
                            col.name, col.function, segment, problem
                        ),
                    );
                }
            }
        }
    }

    // ── Duplicate columns ────────────────────────────────────────────────
    let mut seen = HashSet::new();
    for col in &schema.columns {
        if !seen.insert(col.name.as_str()) {
            report.error(route, format!("duplicate column name '{}'", col.name));
        }
    }

    // ── Column existence ─────────────────────────────────────────────────
    for pk in &schema.primary_key.columns {
        ctx.check_col(report, route, schema, "primary_key", pk);
    }
    for fk in &schema.foreign_keys {
        ctx.check_col(report, route, schema, "foreign_key", &fk.column);
    }
    for idx in &schema.indexes {
        for c in &idx.columns {
            ctx.check_col(report, route, schema, &format!("index '{}'", idx.name), c);
        }
    }
    for c in &schema.get.columns {
        ctx.check_col(report, route, schema, "get.columns", c);
    }
    // post/put columns may also be request-only inputs (not stored) that a column
    // generator consumes, e.g. `"function": "{request.code}/%Y/%m/000ID"`. The
    // create/update path skips them on insert, so they are not errors.
    for c in &schema.post.columns {
        if !is_request_input(schema, c) {
            ctx.check_col(report, route, schema, "post.columns", c);
        }
    }
    for c in &schema.put.columns {
        if !is_request_input(schema, c) {
            ctx.check_col(report, route, schema, "put.columns", c);
        }
    }
    for c in &schema.get.order_by {
        ctx.check_col(report, route, schema, "get.order_by", c);
    }

    // ── GET parameters ───────────────────────────────────────────────────
    if schema.get.enable_method && schema.get.parameters.is_empty() {
        report.warn(
            route,
            "get.enable_method is true but get.parameters is empty: page/limit/sort query params will be ignored",
        );
    }
    for raw_param in &schema.get.parameters {
        let param = raw_param.trim().trim_start_matches('*');
        if param.is_empty() {
            report.error(route, "get.parameters contains an empty entry");
            continue;
        }
        if RESERVED_GET_PARAMS.contains(&param) || param.contains("paramjoin") {
            continue;
        }
        for part in param.split('|') {
            let segs: Vec<&str> = part.split('.').collect();
            if segs.len() < 2 {
                // bare column: runtime falls back to `table.col = value`
                ctx.check_col(report, route, schema, "get.parameters", part);
                continue;
            }
            let op = segs[segs.len() - 1];
            let col = segs[segs.len() - 2];
            if !SUPPORTED_PARAM_OPERATORS.contains(&op) {
                report.error(
                    route,
                    format!(
                        "get.parameters '{}' uses unknown operator '{}' (supported: {})",
                        raw_param,
                        op,
                        SUPPORTED_PARAM_OPERATORS.join(", ")
                    ),
                );
            }
            let col_ref = if segs.len() >= 3 {
                format!("{}.{}", segs[segs.len() - 3], col)
            } else {
                col.to_string()
            };
            ctx.check_col(report, route, schema, "get.parameters", &col_ref);
        }
    }

    // ── Triggers ─────────────────────────────────────────────────────────
    for trig in &schema.action_triggers {
        let ev = crate::nocode::trigger_engine::normalize_trigger_event(&trig.event);
        if !SUPPORTED_TRIGGER_EVENTS.contains(&ev.as_str()) {
            report.error(
                route,
                format!(
                    "action_triggers '{}' has unknown event '{}' (supported: on_update, on_create/insert, on_delete, on_restore, on_status_change, any)",
                    trig.name, trig.event
                ),
            );
        }
        if let Some(cond) = &trig.condition
            && !cond.field.is_empty()
            && !LintCtx::has_column(schema, &cond.field)
        {
            report.warn(
                route,
                format!(
                    "action_triggers '{}' condition.field '{}' is not a column of this entity",
                    trig.name, cond.field
                ),
            );
        }
        if let Some(e) = trig.condition.as_ref().and_then(|c| c.expression.as_deref()) {
            let what = format!("action_triggers '{}' condition.expression", trig.name);
            // `request.` and `lookup.` names depend on the client and on earlier steps.
            let strict = !e.contains("request.") && !e.contains("lookup.");
            lint_expression(ctx, report, route, &what, e, schema, &["parent", "old"], strict);
        }
        lint_trigger_actions(ctx, report, route, &trig.name, &trig.actions);
    }

    // ── Foreign keys → other schemas ─────────────────────────────────────
    for fk in &schema.foreign_keys {
        match ctx.find_schema(&fk.reference_table) {
            None => report.warn(
                route,
                format!(
                    "foreign_key '{}' reference_table '{}' is not a loaded entity (external table?)",
                    fk.column, fk.reference_table
                ),
            ),
            Some(other) if !LintCtx::has_column(other, &fk.reference_column) => report.warn(
                route,
                format!(
                    "foreign_key '{}' reference_column '{}' does not exist in loaded entity '{}'",
                    fk.column, fk.reference_column, fk.reference_table
                ),
            ),
            Some(_) => {}
        }
    }

    // ── Details (header/detail documents) ────────────────────────────────
    for d in &schema.details {
        let label = if d.field.is_empty() { d.target_table.as_str() } else { d.field.as_str() };
        if d.target_table.is_empty() {
            report.error(route, format!("details '{}' has empty target_table", label));
            continue;
        }
        check_identifier(report, route, &format!("details '{}' target_table", label), &d.target_table);
        if !d.foreign_key_column.is_empty() {
            check_identifier(
                report,
                route,
                &format!("details '{}' foreign_key_column", label),
                &d.foreign_key_column,
            );
        }
        let target = match ctx.find_schema(&d.target_table) {
            Some(t) => t,
            None => {
                report.error(
                    route,
                    format!(
                        "details '{}' target_table '{}' is not a loaded entity (routes.json)",
                        label, d.target_table
                    ),
                );
                continue;
            }
        };
        if d.foreign_key_column.is_empty() {
            report.error(route, format!("details '{}' has empty foreign_key_column", label));
        } else if !LintCtx::has_column(target, &d.foreign_key_column) {
            report.error(
                route,
                format!(
                    "details '{}' foreign_key_column '{}' does not exist in target '{}'",
                    label, d.foreign_key_column, d.target_table
                ),
            );
        }
        if let Some(pk) = d.parent_key_column.as_deref().filter(|p| !p.is_empty()) {
            check_identifier(report, route, &format!("details '{}' parent_key_column", label), pk);
            if !LintCtx::has_column(schema, pk) {
                report.error(
                    route,
                    format!(
                        "details '{}' parent_key_column '{}' is not a column of this entity",
                        label, pk
                    ),
                );
            }
        }
        if let Some(strat) = d.update_strategy.as_deref().map(str::trim).filter(|s| !s.is_empty())
            && !matches!(strat.to_ascii_lowercase().as_str(), "replace" | "upsert" | "append")
        {
            report.error(
                route,
                format!(
                    "details '{}' has unknown update_strategy '{}' (expected 'replace', 'upsert', or 'append')",
                    label, strat
                ),
            );
        }
        for c in &d.columns {
            let stripped = c.trim().trim_end_matches('*');
            if stripped.is_empty() || stripped.contains('(') {
                continue;
            }
            if !LintCtx::has_column(target, stripped) {
                report.error(
                    route,
                    format!(
                        "details '{}' column '{}' does not exist in target '{}'",
                        label, c, d.target_table
                    ),
                );
            }
        }
    }

    // ── State machine / locked_when ──────────────────────────────────────
    if let Some(sm) = &schema.state_machine {
        if sm.field.is_empty() {
            report.error(route, "state_machine.field is empty");
        } else if !LintCtx::has_column(schema, &sm.field) {
            report.error(
                route,
                format!("state_machine.field '{}' is not a column of this entity", sm.field),
            );
        }
        // `initial` is enforced on POST/import and auto-filled when the status is
        // omitted; that fill is only written when the field is a POST column.
        if sm.initial.as_deref().is_some_and(|s| !s.trim().is_empty())
            && schema.post.enable_method
            && !schema.post.columns.iter().any(|c| c.trim_end_matches('*') == sm.field)
        {
            report.warn(
                route,
                format!(
                    "state_machine.initial is set but '{}' is not in post.columns: POST cannot write the initial state (the DB default decides); add '{}' to post.columns",
                    sm.field, sm.field
                ),
            );
        }
        if let Some(claim) = &sm.actor_claim {
            let c = claim.trim();
            if !c.eq_ignore_ascii_case("id") && !c.eq_ignore_ascii_case("cs") {
                report.error(
                    route,
                    format!(
                        "state_machine.actor_claim '{}' is invalid (must be 'id' or 'cs')",
                        claim
                    ),
                );
            }
        }
        for (idx, tr) in sm.transitions.iter().enumerate() {
            if let Some(claim) = &tr.actor_claim {
                let c = claim.trim();
                if !c.eq_ignore_ascii_case("id") && !c.eq_ignore_ascii_case("cs") {
                    report.error(
                        route,
                        format!(
                            "state_machine.transitions[{}].actor_claim '{}' is invalid (must be 'id' or 'cs')",
                            idx, claim
                        ),
                    );
                }
            }
            if let Some(col) = &tr.actor_column {
                let c = col.trim();
                if c.is_empty() {
                    report.error(
                        route,
                        format!("state_machine.transitions[{}].actor_column is empty", idx),
                    );
                } else if !LintCtx::has_column(schema, c) {
                    report.error(
                        route,
                        format!(
                            "state_machine.transitions[{}].actor_column '{}' is not a column of this entity",
                            idx, c
                        ),
                    );
                }
            }
            for col in &tr.not_same_as {
                let c = col.trim();
                if c.is_empty() {
                    report.error(
                        route,
                        format!(
                            "state_machine.transitions[{}].not_same_as contains an empty column name",
                            idx
                        ),
                    );
                } else if !LintCtx::has_column(schema, c) {
                    report.error(
                        route,
                        format!(
                            "state_machine.transitions[{}].not_same_as '{}' is not a column of this entity",
                            idx, c
                        ),
                    );
                }
            }
            for col in &tr.require_columns {
                if !LintCtx::has_column(schema, col.trim()) {
                    report.error(
                        route,
                        format!(
                            "state_machine.transitions[{}].require_columns '{}' is not a column of this entity",
                            idx, col
                        ),
                    );
                }
            }
            if let Some(col) = tr.require_reason.as_ref().and_then(|r| r.column.as_deref()) {
                let c = col.trim();
                match schema.columns.iter().find(|meta| meta.name == c) {
                    None => report.error(
                        route,
                        format!(
                            "state_machine.transitions[{}].require_reason.column '{}' is not a column of this entity",
                            idx, col
                        ),
                    ),
                    Some(meta) if meta.encrypt => report.error(
                        route,
                        format!(
                            "state_machine.transitions[{}].require_reason.column '{}' is encrypted: the reason is stored as plain text",
                            idx, c
                        ),
                    ),
                    Some(_) if !schema.put.columns.iter().any(|p| p.trim_end_matches('*') == c) => report.warn(
                        route,
                        format!(
                            "state_machine.transitions[{}].require_reason.column '{}' is not in put.columns: only the X-Change-Reason header can supply the reason",
                            idx, c
                        ),
                    ),
                    Some(_) => {}
                }
            }
            if let Some(sig) = &tr.require_signature {
                for (prop, col_opt) in [
                    ("meaning_column", &sig.meaning_column),
                    ("by_column", &sig.by_column),
                    ("at_column", &sig.at_column),
                ] {
                    if let Some(col) = col_opt {
                        let c = col.trim();
                        if c.is_empty() {
                            report.error(
                                route,
                                format!(
                                    "state_machine.transitions[{}].require_signature.{} is empty",
                                    idx, prop
                                ),
                            );
                        } else if !LintCtx::has_column(schema, c) {
                            report.error(
                                route,
                                format!(
                                    "state_machine.transitions[{}].require_signature.{} '{}' is not a column of this entity",
                                    idx, prop, c
                                ),
                            );
                        }
                    }
                }
            }
        }
    }
    for e in crate::nocode::transition_guard::lint(schema).into_iter().chain(crate::nocode::approval::lint(schema)).chain(crate::nocode::report::lint(schema)) {
        report.error(route, e);
    }
    for field in schema.del.allowed_when.keys() {
        if !LintCtx::has_column(schema, field) {
            report.error(route, format!("del.allowed_when field '{}' is not a column of this entity", field));
        }
    }
    for lw in &schema.locked_when {
        if lw.get_conditions().is_empty() {
            report.warn(route, "locked_when rule has no condition and never locks a record");
        }
        for field in lw.get_conditions().keys() {
            if !LintCtx::has_column(schema, field) {
                report.error(
                    route,
                    format!("locked_when field '{}' is not a column of this entity", field),
                );
            }
        }
        for c in lw.get_except_columns() {
            if !LintCtx::has_column(schema, c) {
                report.warn(
                    route,
                    format!("locked_when.except_columns '{}' is not a column of this entity", c),
                );
            }
        }
    }
    if let Some(at) = &schema.audit_trail
        && at.enabled
    {
        for c in &at.columns {
            if !LintCtx::has_column(schema, c) {
                report.error(
                    route,
                    format!("audit_trail.columns '{}' is not a column of this entity", c),
                );
            }
        }
        for c in at.require_reason_when.keys() {
            if !LintCtx::has_column(schema, c) {
                report.error(
                    route,
                    format!("audit_trail.require_reason_when '{}' is not a column of this entity", c),
                );
            }
        }
    }

    // ── Column defaults ──────────────────────────────────────────────────
    for col in &schema.columns {
        if let Some(def) = &col.default
            && is_text_type(&col.type_data)
            && default_looks_like_bare_literal(def)
        {
            report.warn(
                route,
                format!(
                    "column '{}' ({}) default '{}' is an unquoted string: DDL will treat it as an identifier/expression; use \"'{}'\"",
                    col.name, col.type_data, def, def
                ),
            );
        }
    }
}

/// Lint every loaded entity schema. Pure: no DB, no filesystem.
///
/// `routes` drives iteration order (deterministic output) and detects routes
/// without a schema; schemas not listed in `routes` are linted afterwards.
pub fn lint_schemas(schemas: &HashMap<String, Arc<TableSchema>>, routes: &[String]) -> LintReport {
    let mut report = LintReport::default();

    let mut by_table: HashMap<String, &TableSchema> = HashMap::with_capacity(schemas.len());
    let mut table_owner: HashMap<&str, &str> = HashMap::with_capacity(schemas.len());

    let mut order: Vec<&String> = routes.iter().collect();
    let mut extra: Vec<&String> = schemas.keys().filter(|k| !routes.contains(k)).collect();
    extra.sort();
    order.extend(extra);

    // Duplicate `table` across routes (and build lookup).
    for route in &order {
        if let Some(s) = schemas.get(*route) {
            if s.table.is_empty() {
                continue;
            }
            match table_owner.get(s.table.as_str()) {
                Some(first) => report.error(
                    route,
                    format!("table '{}' is already declared by route '{}'", s.table, first),
                ),
                None => {
                    table_owner.insert(s.table.as_str(), route.as_str());
                    by_table.insert(s.table.clone(), s.as_ref());
                }
            }
        }
    }

    let ctx = LintCtx { schemas, by_table };

    for route in order {
        match schemas.get(route) {
            None => report.error(route, "route is listed in routes.json but no entity schema was loaded"),
            Some(s) => {
                if s.table.is_empty() {
                    report.error(route, "table name is empty");
                    continue;
                }
                lint_one(&ctx, &mut report, route, s);
                for problem in crate::files::lint(s) {
                    report.error(route, problem);
                }
            }
        }
    }

    report
}

/// Lint declarative cron schedules (`schedules[]`) from `routes.json`,
/// `schedules.json`, and entity files. `schemas` (route → schema) is used to
/// check that action tables resolve to managed entities.
pub fn lint_schedules(
    schedules: &[crate::model::ScheduleDef],
    schemas: &HashMap<String, Arc<TableSchema>>,
) -> LintReport {
    let resolves = |name: &str| {
        let n = name.trim();
        schemas.contains_key(n) || schemas.values().any(|s| s.table.eq_ignore_ascii_case(n))
    };
    let mut report = LintReport::default();
    let mut seen_names: HashSet<String> = HashSet::new();

    for sched in schedules {
        let label = if sched.name.trim().is_empty() {
            "schedules".to_string()
        } else {
            format!("schedule:{}", sched.name)
        };

        if sched.name.trim().is_empty() {
            report.error(&label, "schedule name cannot be empty");
        } else {
            let valid_name = sched
                .name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
            if !valid_name {
                report.error(&label, "schedule name may only contain [A-Za-z0-9_.-]");
            }
            if !seen_names.insert(sched.name.clone()) {
                report.error(&label, format!("duplicate schedule name '{}'", sched.name));
            }
        }

        if let Err(e) = crate::nocode::scheduler::CronExpr::parse(&sched.cron) {
            report.error(&label, e);
        }
        if let Err(e) = crate::nocode::scheduler::parse_timezone(&sched.timezone) {
            report.error(&label, e);
        }
        if let Err(e) = crate::nocode::scheduler::extract_select_sql(&sched.select) {
            report.error(&label, e);
        }
        if sched.actions.is_empty() {
            report.warn(&label, "schedule has no actions");
        }
        if sched.catch_up_secs.is_some_and(|s| s > 7 * 86_400) {
            report.warn(&label, "catch_up_secs is capped at 604800 (7 days)");
        }
        if sched.lock_ttl_secs.is_some_and(|s| s < 60) {
            report.warn(&label, "lock_ttl_secs below 60 is raised to 60");
        }
        // Route/table a `webhook` without `url`/`table` would attach to.
        let mut webhook_target = sched.owner_route.is_some();
        for (idx, act) in sched.actions.iter().enumerate() {
            match act.action_type.trim().to_ascii_lowercase().as_str() {
                "update" => {
                    if act.table.trim().is_empty() || !is_valid_identifier(act.table.trim()) {
                        report.error(&label, format!("action[{}] update has invalid table '{}'", idx, act.table));
                    } else if !resolves(&act.table) {
                        report.warn(
                            &label,
                            format!(
                                "action[{}] update table '{}' is not a configured entity: state_machine, locked_when, action_triggers and webhooks are NOT applied",
                                idx, act.table
                            ),
                        );
                    } else {
                        webhook_target = true;
                    }
                    if act.r#where.as_ref().map(|m| m.is_empty()).unwrap_or(true) {
                        report.error(&label, format!("action[{}] update requires non-empty 'where'", idx));
                    }
                    if act.set.as_ref().map(|m| m.is_empty()).unwrap_or(true) {
                        report.error(&label, format!("action[{}] update requires non-empty 'set'", idx));
                    }
                }
                "webhook" => {
                    let has_event = act.event.as_deref().map(|s| !s.trim().is_empty()).unwrap_or(false);
                    let has_url = act.url.as_deref().map(|s| !s.trim().is_empty()).unwrap_or(false);
                    if !has_event && !has_url {
                        report.error(&label, format!("action[{}] webhook requires 'event' or 'url'", idx));
                    }
                    if has_url && let Err(e) = crate::nocode::message::webhook_url(act.url.as_deref().unwrap_or(""), &|_| String::new()) {
                        report.error(&label, format!("action[{}] webhook {}", idx, e));
                    }
                    let has_table = !act.table.trim().is_empty();
                    if has_table && !has_url && !resolves(&act.table) {
                        report.error(&label, format!("action[{}] webhook table '{}' is not a configured entity", idx, act.table));
                    }
                    if !has_url && !has_table && !webhook_target {
                        report.error(
                            &label,
                            format!("action[{}] webhook has no target: set 'url' or 'table', declare the schedule inside an entity file, or put an update action on an entity before it", idx),
                        );
                    }
                }
                "delete" => {
                    if !is_valid_identifier(act.table.trim()) {
                        report.error(&label, format!("action[{}] delete has invalid table '{}'", idx, act.table));
                    }
                    if act.r#where.as_ref().is_none_or(|m| m.is_empty()) {
                        report.error(&label, format!("action[{}] delete requires non-empty 'where'", idx));
                    }
                }
                "create_via_route" => {
                    let target = act.route.as_deref().unwrap_or("");
                    if !schemas.contains_key(target) {
                        report.error(&label, format!("action[{}] create_via_route route '{}' is not a loaded route", idx, target));
                    }
                    if act.body.is_none() {
                        report.error(&label, format!("action[{}] create_via_route requires 'body'", idx));
                    }
                }
                "email" => act.email.lint().into_iter().for_each(|e| report.error(&label, format!("action[{}] email {}", idx, e))),
                "insert" => {
                    if act.table.trim().is_empty() || !is_valid_identifier(act.table.trim()) {
                        report.error(&label, format!("action[{}] insert has invalid table '{}'", idx, act.table));
                    }
                    if act.fields.as_ref().map(|m| m.is_empty()).unwrap_or(true) {
                        report.error(&label, format!("action[{}] insert requires non-empty 'fields'", idx));
                    }
                }
                "sql" => {
                    if act.statement.as_deref().map(|s| s.trim().is_empty()).unwrap_or(true) {
                        report.error(&label, format!("action[{}] sql requires non-empty 'statement'", idx));
                    }
                }
                other => {
                    report.error(&label, format!("action[{}] has unsupported type '{}'", idx, other));
                }
            }
        }
    }

    report
}

/// Lint the raw JSON of one entity file for unknown keys (typos such as
/// `action_trigger` or `nullabel` deserialize silently into defaults).
pub fn lint_raw_entity(route: &str, raw: &Value) -> LintReport {
    let mut report = LintReport::default();
    let obj = match raw.as_object() {
        Some(o) => o,
        None => {
            report.error(route, "entity JSON root is not an object");
            return report;
        }
    };
    for key in obj.keys() {
        if !KNOWN_TOP_LEVEL_KEYS.contains(&key.as_str()) {
            report.warn(route, format!("unknown top-level key '{}' is ignored", key));
        }
    }
    // A misspelt key here would silently disable a transition rule.
    let transitions = obj.get("state_machine").and_then(|sm| sm.get("transitions")).and_then(|t| t.as_array());
    for (i, tr) in transitions.into_iter().flatten().enumerate() {
        for key in tr.as_object().into_iter().flat_map(|o| o.keys()) {
            if !KNOWN_TRANSITION_KEYS.contains(&key.as_str()) {
                report.warn(route, format!("state_machine.transitions[{}] has unknown key '{}' which is ignored", i, key));
            }
        }
    }
    for key in obj.get("del").and_then(|d| d.as_object()).into_iter().flat_map(|o| o.keys()) {
        if !KNOWN_DELETE_KEYS.contains(&key.as_str()) {
            report.warn(route, format!("del has unknown key '{}' which is ignored", key));
        }
    }
    if let Some(cols) = obj.get("columns").and_then(|c| c.as_array()) {
        for (i, col) in cols.iter().enumerate() {
            if let Some(co) = col.as_object() {
                let name = co.get("name").and_then(|n| n.as_str()).unwrap_or("");
                for key in co.keys() {
                    if !KNOWN_COLUMN_KEYS.contains(&key.as_str()) {
                        report.warn(
                            route,
                            format!("columns[{}] '{}' has unknown key '{}' which is ignored", i, name, key),
                        );
                    }
                }
            }
        }
    }
    report
}

pub async fn validate_api_formula(
    formula: &str,
    body: &Value,
    auth_token: Option<&str>,
    claims: Option<&crate::auth::Claims>,
) -> Result<(), String> {
    if !formula.starts_with("API:") {
        return Ok(());
    }

    // Check for suffix |operator:response_path:request_variable
    // Operator can be: eq, neq, in (formerly EXISTS)
    let (base_formula, validation_rule) = match formula.find('|') {
        Some(idx) => {
            let rule = &formula[idx + 1..];
            (&formula[..idx], Some(rule))
        },
        None => (formula, None),
    };

    let parts: Vec<&str> = base_formula.splitn(3, ':').collect();
    // API:METHOD:URL
    if parts.len() < 3 {
        return Err(format!("Validation '{}' is not of the form API:METHOD:URL", formula));
    }

    let method = parts[1].to_uppercase();
    let url_formula = parts[2];

    match crate::database::state::build_url_from_formula_with_claims(url_formula, body, claims) {
        Ok(url) => {
            // log_output untuk debug
            log_output("DEBUG", "API VALIDATION","URL", url.to_string(), true);
            crate::helpers::check_outbound(&url)?;
            let client = &*crate::helpers::OUTBOUND_HTTP;
            let mut builder = match method.as_str() {
                "GET" => client.get(&url),
                "POST" => client.post(&url).json(body),
                "PUT" => client.put(&url).json(body),
                "DELETE" => client.delete(&url),
                _ => client.get(&url),
            };

            if let Some(token) = auth_token {
                builder = builder.header("Authorization", token);
            }

            match builder.send().await {
                Ok(res) => {
                    if !res.status().is_success() {
                        let status = res.status();
                        let msg = res.text().await.unwrap_or_else(|_| "Unknown error".to_string());
                        return Err(format!("Validation failed (API {}): {}", status, msg));
                    }
                    
                    // Operator Check Logic
                    if let Some(rule_str) = validation_rule {
                        let rule_parts: Vec<&str> = rule_str.splitn(3, ':').collect();
                        if rule_parts.len() != 3 {
                            return Err(format!("Validation rule '{}' is not of the form operator:response_path:request_variable", rule_str));
                        }
                        {
                            let operator = rule_parts[0];
                            let resp_path = rule_parts[1];
                            let req_path = rule_parts[2];

                            let resp_json: Value = res.json().await.map_err(|e| format!("Failed to parse response JSON: {}", e))?;
                            
                            // Get value from response path
                            let resp_val_opt = crate::database::state::get_by_path_value(&resp_json, resp_path);

                            // Get value from request body or caller claims (`user.*`) to check
                            let owned_user_val: Option<Value>;
                            let req_val_opt = if let Some(user_key) = req_path.strip_prefix("user.") {
                                let resolved = crate::database::state::resolve_user_placeholder_str(user_key, claims)
                                    .map_err(|e| format!("Validation failed: {}", e))?;
                                owned_user_val = resolved.map(|s| {
                                    if user_key.trim().starts_with("has_role:") {
                                        Value::Number(serde_json::Number::from(if s == "1" { 1 } else { 0 }))
                                    } else {
                                        Value::String(s)
                                    }
                                });
                                owned_user_val.as_ref()
                            } else {
                                let req_key = req_path.strip_prefix("request.").unwrap_or(req_path);
                                crate::database::state::get_by_path_value(body, req_key)
                            };

                            // Handle unwrapping based on operator requirements
                            // 'eq', 'neq' need single values. 'in' needs array from response.

                            match operator {
                                "eq" => {
                                     let resp_val = resp_val_opt.ok_or_else(|| format!("Validation failed: Response path '{}' not found", resp_path))?;
                                     let req_val = req_val_opt.ok_or_else(|| format!("Validation failed: Request variable '{}' not found", req_path))?;
                                     if resp_val != req_val {
                                         return Err(format!("Validation failed: Response '{:?}' != Request '{:?}'", resp_val, req_val));
                                     }
                                },
                                "neq" => {
                                     let resp_val = resp_val_opt.ok_or_else(|| format!("Validation failed: Response path '{}' not found", resp_path))?;
                                     let req_val = req_val_opt.ok_or_else(|| format!("Validation failed: Request variable '{}' not found", req_path))?;
                                     if resp_val == req_val {
                                         return Err(format!("Validation failed: Response '{:?}' == Request '{:?}'", resp_val, req_val));
                                     }
                                },
                                "in" => {
                                    // Response must be array
                                    let target_array = match resp_val_opt {
                                        Some(Value::Array(arr)) => arr,
                                        _ => return Err(format!("Validation failed: Response path '{}' is not an array for 'in' operator", resp_path)),
                                    };
                                    let req_val = req_val_opt.ok_or_else(|| format!("Validation failed: Request variable '{}' not found", req_path))?;
                                    
                                    let found = target_array.iter().any(|item| item == req_val);
                                    if !found {
                                        return Err(format!("Validation failed: Value '{:?}' not found in allowed list", req_val));
                                    }
                                },
                                _ => {
                                    return Err(format!("Unknown validation operator: {}", operator));
                                }
                            }
                        }
                    }

                    Ok(())
                },
                Err(e) => {
                    Err(format!("Error calling validation API: {}", e))
                }
            }
        },
        Err(e) => {
            Err(format!("Error building validation URL: {}", e))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Column, Index, PrimaryKey, TableSchema};

    fn make_valid_schema() -> TableSchema {
        TableSchema {
            table: "test_table".to_string(),
            primary_key: PrimaryKey {
                columns: vec!["id".to_string()],
            },
            columns: vec![
                Column {
                    name: "id".to_string(),
                    type_data: "bigint".to_string(),
                    ..Default::default()
                },
                Column {
                    name: "name".to_string(),
                    type_data: "varchar(255)".to_string(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn test_valid_schema_passes_validation() {
        let schema = make_valid_schema();
        assert!(validate_table_design(&schema).is_ok());
    }

    #[test]
    fn test_empty_table_name_fails() {
        let mut schema = make_valid_schema();
        schema.table = "".to_string();
        let result = validate_table_design(&schema);
        assert!(result.is_err());
        let errors = result.unwrap_err();
        assert!(errors.iter().any(|e| e.contains("Table name cannot be empty")));
    }

    #[test]
    fn test_empty_primary_key_fails() {
        let mut schema = make_valid_schema();
        schema.primary_key.columns = vec![];
        let result = validate_table_design(&schema);
        assert!(result.is_err());
        let errors = result.unwrap_err();
        assert!(errors.iter().any(|e| e.contains("Primary key columns cannot be empty")));
    }

    #[test]
    fn test_pk_column_not_in_columns_list_fails() {
        let mut schema = make_valid_schema();
        schema.primary_key.columns = vec!["nonexistent_col".to_string()];
        let result = validate_table_design(&schema);
        assert!(result.is_err());
        let errors = result.unwrap_err();
        assert!(
            errors.iter().any(|e| e.contains("does not exist in columns")),
            "Expected error about missing PK column, got: {:?}",
            errors
        );
    }

    #[test]
    fn test_empty_columns_list_fails() {
        let schema = TableSchema {
            table: "t".to_string(),
            primary_key: PrimaryKey { columns: vec![] },
            columns: vec![],
            ..Default::default()
        };
        let result = validate_table_design(&schema);
        assert!(result.is_err());
    }

    #[test]
    fn test_invalid_column_type_fails() {
        let mut schema = make_valid_schema();
        schema.columns.push(Column {
            name: "bad_col".to_string(),
            type_data: "totally_fake_type".to_string(),
            ..Default::default()
        });
        let result = validate_table_design(&schema);
        assert!(result.is_err());
        let errors = result.unwrap_err();
        assert!(
            errors.iter().any(|e| e.contains("invalid type_data")),
            "Expected type validation error, got: {:?}",
            errors
        );
    }

    #[test]
    fn test_all_allowed_column_types_pass() {
        let base_types = [
            "varchar(255)",
            "int",
            "bigint",
            "tinyint",
            "smallint",
            "mediumint",
            "text",
            "longtext",
            "datetime",
            "date",
            "timestamp",
            "boolean",
            "bool",
            "decimal(10,2)",
            "float",
            "double",
            "json",
            "blob",
            "enum",
        ];
        for t in &base_types {
            let mut schema = make_valid_schema();
            schema.columns.push(Column {
                name: "test_col".to_string(),
                type_data: t.to_string(),
                ..Default::default()
            });
            let result = validate_table_design(&schema);
            assert!(
                result.is_ok(),
                "Type '{}' should be valid but got errors: {:?}",
                t,
                result.err()
            );
        }
    }

    #[test]
    fn test_index_on_nonexistent_column_fails() {
        let mut schema = make_valid_schema();
        schema.indexes = vec![Index {
            name: "idx_missing".to_string(),
            columns: vec!["missing_col".to_string()],
            unique: false,
        }];
        let result = validate_table_design(&schema);
        assert!(result.is_err());
        let errors = result.unwrap_err();
        assert!(
            errors.iter().any(|e| e.contains("does not exist in columns")),
            "Expected index column error, got: {:?}",
            errors
        );
    }

    #[test]
    fn test_index_on_pk_column_should_error() {
        let mut schema = make_valid_schema();
        // Index on the primary key column — should produce a warning/error
        schema.indexes = vec![Index {
            name: "idx_id".to_string(),
            columns: vec!["id".to_string()],
            unique: false,
        }];
        let result = validate_table_design(&schema);
        assert!(result.is_err(), "PK column should not be explicitly indexed");
    }

    #[test]
    fn test_multiple_errors_accumulated() {
        let schema = TableSchema {
            table: "".to_string(),
            primary_key: PrimaryKey { columns: vec![] },
            columns: vec![],
            ..Default::default()
        };
        let result = validate_table_design(&schema);
        assert!(result.is_err());
        let errors = result.unwrap_err();
        assert!(errors.len() >= 2, "Expected multiple accumulated errors, got: {:?}", errors);
    }

    #[test]
    fn test_composite_primary_key_valid() {
        let schema = TableSchema {
            table: "order_items".to_string(),
            primary_key: PrimaryKey {
                columns: vec!["order_id".to_string(), "product_id".to_string()],
            },
            columns: vec![
                Column {
                    name: "order_id".to_string(),
                    type_data: "bigint".to_string(),
                    ..Default::default()
                },
                Column {
                    name: "product_id".to_string(),
                    type_data: "bigint".to_string(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        assert!(validate_table_design(&schema).is_ok());
    }

    #[test]
    fn test_get_disabled_skip_parameter_checks() {
        // When GET is not enabled, parameter checks should be skipped
        let mut schema = make_valid_schema();
        schema.get.enable_method = false;
        schema.get.parameters = vec![]; // no standard params
        assert!(validate_table_design(&schema).is_ok());
    }

    fn plant_sites(extra: &[&str]) -> TableSchema {
        let mut parameters = vec!["search", "page", "sort", "ascending", "limit"];
        parameters.extend_from_slice(extra);
        serde_json::from_value(json!({
            "table": "plant_sites",
            "primary_key": {"columns": ["id"]},
            "columns": [
                {"name": "id", "type_data": "bigint"},
                {"name": "code", "type_data": "varchar(10)"},
                {"name": "name", "type_data": "varchar(50)"},
                {"name": "region_id", "type_data": "bigint"},
                {"name": "meta", "type_data": "json"}
            ],
            "indexes": [{"name": "ix", "columns": ["code", "region_id"]}],
            "get": {
                "enable_method": true,
                "parameters": parameters,
                "join_tables": [{"table": "regions", "columns": ["title"], "logical": "plant_sites.region_id = regions.id", "type_join": "left"}]
            }
        }))
        .unwrap()
    }

    #[test]
    fn get_parameter_forms_accepted_by_the_runtime_are_valid() {
        for p in [
            "code.eq", "*code.eq", "id.eq", "plant_sites.code.eq", "regions.title.like",
            "code.like|regions.title.like", "meta->*.eq", "meta->a.b.eq", "redis", "paramjoin1.eq",
        ] {
            assert_eq!(validate_table_design(&plant_sites(&[p])), Ok(()), "{}", p);
        }
    }

    #[test]
    fn wrong_get_parameters_are_reported() {
        for (p, want) in [
            ("ghost.eq", "does not exist"),
            ("regions.ghost.eq", "does not exist"),
            ("other.title.eq", "does not exist"),
            ("code.like|ghost.like", "does not exist"),
            ("name.eq", "is not indexed"),
            ("code.equals", "unsupported operator"),
        ] {
            let errors = validate_table_design(&plant_sites(&[p])).unwrap_err();
            assert!(errors.len() == 1 && errors[0].contains(want), "{}: {:?}", p, errors);
        }
    }
}

#[cfg(test)]
mod lint_tests {
    use super::*;
    use crate::model::TableSchema;
    use serde_json::json;

    fn schema(v: Value) -> Arc<TableSchema> {
        Arc::new(serde_json::from_value(v).expect("valid TableSchema JSON"))
    }

    fn order_json() -> Value {
        json!({
            "table": "sales_order",
            "primary_key": {"columns": ["id"]},
            "columns": [
                {"name": "id", "type_data": "bigint", "auto_increment": true},
                {"name": "so_number", "type_data": "varchar(30)"},
                {"name": "status", "type_data": "varchar(20)", "default": "'draft'"},
                {"name": "total", "type_data": "decimal(18,2)", "default": "0"},
                {"name": "created_at", "type_data": "datetime", "default": "CURRENT_TIMESTAMP"}
            ],
            "indexes": [{"name": "idx_so_number", "columns": ["so_number"], "unique": true}],
            "foreign_keys": [],
            "details": [{
                "field": "items",
                "target_table": "sales_order_item",
                "foreign_key_column": "sales_order_id",
                "columns": ["product_id", "qty"]
            }],
            "action_triggers": [{
                "name": "on_ship",
                "event": "on_status_change",
                "condition": {"field": "status", "to": "SHIPPED"},
                "actions": [{"type": "update", "target_table": "sales_order_item", "set": {"qty": 1}}]
            }],
            "state_machine": {"field": "status", "transitions": []},
            "locked_when": {"status": ["SHIPPED"], "except_columns": ["status"]},
            "get": {
                "enable_method": true,
                "columns": ["sales_order.id", "so_number as number", "COUNT(id) as n"],
                "parameters": ["search", "page", "limit", "sort", "ascending", "*so_number.eq", "status.eq|so_number.like", "sales_order.total.gte"],
                "order_by": ["-created_at", "so_number DESC"]
            },
            "post": {"enable_method": true, "columns": ["so_number*", "status"]},
            "put": {"enable_method": true, "columns": ["status*"]}
        })
    }

    fn item_json() -> Value {
        json!({
            "table": "sales_order_item",
            "primary_key": {"columns": ["id"]},
            "columns": [
                {"name": "id", "type_data": "bigint", "auto_increment": true},
                {"name": "sales_order_id", "type_data": "bigint"},
                {"name": "product_id", "type_data": "bigint"},
                {"name": "qty", "type_data": "int"}
            ],
            "foreign_keys": [{
                "column": "sales_order_id", "reference_table": "sales_order",
                "reference_column": "id", "on_delete": "cascade", "on_update": "cascade"
            }],
            "get": {"enable_method": true, "parameters": ["page", "limit"]}
        })
    }

    fn two() -> (HashMap<String, Arc<TableSchema>>, Vec<String>) {
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(order_json()));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        (m, vec!["sales_order".to_string(), "sales_order_item".to_string()])
    }

    #[test]
    fn valid_schemas_produce_no_errors() {
        let (m, r) = two();
        let rep = lint_schemas(&m, &r);
        assert!(rep.errors.is_empty(), "unexpected errors: {:?}", rep.errors);
        // The fixture filters/sorts on un-indexed columns on purpose: the
        // index-coverage advisory must fire for exactly those and nothing else.
        let (index_advice, other): (Vec<_>, Vec<_>) =
            rep.warnings.iter().partition(|w| w.contains("has no index"));
        // The fixture declares a state_machine without a `version` column: expected advisory.
        let other: Vec<_> = other.into_iter().filter(|w| !w.contains("`version` column")).collect();
        assert!(other.is_empty(), "unexpected warnings: {:?}", other);
        assert_eq!(index_advice.len(), 4, "{:?}", index_advice);
        assert!(index_advice.iter().any(|w| w.contains("foreign key 'sales_order_id'")));
        assert!(index_advice.iter().any(|w| w.contains("'status'")));
        assert!(index_advice.iter().any(|w| w.contains("'created_at'")));
    }

    #[test]
    fn post_column_used_as_request_input_is_not_error() {
        let mut v = order_json();
        v["columns"][0] = json!({"name": "id", "type_data": "varchar(50)", "function": "{request.code}/%Y/%m/000ID"});
        v["post"]["columns"] = json!(["so_number*", "status", "code"]);
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(v.clone()));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        let r = ["sales_order".to_string(), "sales_order_item".to_string()];
        let rep = lint_schemas(&m, &r);
        assert!(rep.errors.is_empty(), "unexpected errors: {:?}", rep.errors);

        // A post column that nothing reads is still a typo → error.
        v["post"]["columns"] = json!(["so_number*", "status", "cdoe"]);
        m.insert("sales_order".to_string(), schema(v));
        let rep = lint_schemas(&m, &r);
        assert!(rep.errors.iter().any(|e| e.contains("'cdoe'")), "{:?}", rep.errors);
    }

    #[test]
    fn id_function_pattern_is_linted() {
        let lint = |function: &str| {
            let mut v = order_json();
            v["columns"][0] = json!({"name": "id", "type_data": "varchar(50)", "function": function});
            let mut m = HashMap::new();
            m.insert("sales_order".to_string(), schema(v));
            m.insert("sales_order_item".to_string(), schema(item_json()));
            lint_schemas(&m, &["sales_order".to_string(), "sales_order_item".to_string()])
        };
        let warned = |r: &LintReport| r.warnings.iter().any(|w| w.contains("column 'id' function"));
        for ok in ["DRAF-{YYYY}-{0000ID}", "DRAF/%Y/0000ID"] {
            let r = lint(ok);
            assert!(r.errors.is_empty() && !warned(&r), "{ok}: {:?} {:?}", r.errors, r.warnings);
        }
        assert!(warned(&lint("DRAF-%Y-0000ID")));
        assert!(lint("DRAF-{YEAR}-{0000ID}").errors.iter().any(|e| e.contains("'{YEAR}'")));
    }

    #[test]
    fn invalid_identifier_is_error() {
        let mut v = order_json();
        v["columns"][1]["name"] = json!("so-number; DROP TABLE x");
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(v));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        let rep = lint_schemas(&m, &["sales_order".to_string(), "sales_order_item".to_string()]);
        assert!(
            rep.errors.iter().any(|e| e.contains("not a valid SQL identifier")),
            "{:?}",
            rep.errors
        );
    }

    #[test]
    fn unknown_parameter_operator_is_error() {
        let mut v = order_json();
        v["get"]["parameters"] = json!(["page", "status.equals", "so_number.regex"]);
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(v));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        let rep = lint_schemas(&m, &["sales_order".to_string(), "sales_order_item".to_string()]);
        let ops: Vec<_> = rep.errors.iter().filter(|e| e.contains("unknown operator")).collect();
        assert_eq!(ops.len(), 2, "{:?}", rep.errors);
        assert!(ops[0].contains("'equals'"));
        assert!(ops[1].contains("'regex'"));
    }

    #[test]
    fn missing_parameter_column_is_error() {
        let mut v = order_json();
        v["get"]["parameters"] = json!(["ghost.eq"]);
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(v));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        let rep = lint_schemas(&m, &["sales_order".to_string(), "sales_order_item".to_string()]);
        assert!(rep.errors.iter().any(|e| e.contains("column 'ghost'")), "{:?}", rep.errors);
    }

    #[test]
    fn bad_trigger_event_is_error() {
        let mut v = order_json();
        v["action_triggers"][0]["event"] = json!("on_approve");
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(v));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        let rep = lint_schemas(&m, &["sales_order".to_string(), "sales_order_item".to_string()]);
        assert!(rep.errors.iter().any(|e| e.contains("unknown event 'on_approve'")), "{:?}", rep.errors);
    }

    #[test]
    fn trigger_unknown_target_table_is_warning() {
        let mut v = order_json();
        v["action_triggers"][0]["actions"][0]["target_table"] = json!("ledger");
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(v));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        let rep = lint_schemas(&m, &["sales_order".to_string(), "sales_order_item".to_string()]);
        assert!(rep.errors.is_empty(), "{:?}", rep.errors);
        assert!(rep.warnings.iter().any(|w| w.contains("target_table 'ledger'")), "{:?}", rep.warnings);
    }

    #[test]
    fn create_via_route_is_linted() {
        let lint = |action: Value| {
            let (mut schemas, routes) = two();
            let mut so = order_json();
            so["action_triggers"] = json!([{ "name": "t", "event": "on_update", "actions": [action] }]);
            let route = routes.iter().find(|r| schemas[*r].table == so["table"].as_str().unwrap()).unwrap().clone();
            schemas.insert(route, schema(so));
            lint_schemas(&schemas, &routes)
        };
        let (schemas, routes) = two();
        let target = routes.iter().find(|r| schemas[*r].table == item_json()["table"].as_str().unwrap()).unwrap();

        let ok = lint(json!({ "type": "create_via_route", "route": target, "as": "x", "body": {}, "then_set_parent": { "status": "{x.id}" } }));
        assert!(ok.errors.is_empty(), "{:?}", ok.errors);

        for (bad, message) in [
            (json!({ "type": "create_via_route", "route": "nope", "body": {} }), "is not a loaded route"),
            (json!({ "type": "update_via_route", "route": "nope", "id": "1", "body": {} }), "is not a loaded route"),
            (json!({ "type": "update_via_route", "route": target, "body": {} }), "requires 'id'"),
            (json!({ "type": "create_via_route", "route": target }), "requires 'body'"),
            (json!({ "type": "create_via_route", "route": target, "body": {}, "as": "parent" }), "reserved name"),
            (json!({ "type": "create_via_route", "route": target, "body": {}, "then_set_parent": { "nope": "1" } }), "then_set_parent 'nope'"),
        ] {
            let r = lint(bad);
            assert!(r.errors.iter().any(|e| e.contains(message)), "{}: {:?}", message, r.errors);
        }
    }

    #[test]
    fn details_target_missing_is_error() {
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(order_json()));
        let rep = lint_schemas(&m, &["sales_order".to_string()]);
        assert!(
            rep.errors.iter().any(|e| e.contains("target_table 'sales_order_item' is not a loaded entity")),
            "{:?}",
            rep.errors
        );
    }

    #[test]
    fn details_fk_column_missing_in_target_is_error() {
        let mut v = order_json();
        v["details"][0]["foreign_key_column"] = json!("order_id");
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(v));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        let rep = lint_schemas(&m, &["sales_order".to_string(), "sales_order_item".to_string()]);
        assert!(rep.errors.iter().any(|e| e.contains("foreign_key_column 'order_id'")), "{:?}", rep.errors);
    }

    #[test]
    fn duplicate_table_across_routes_is_error() {
        let mut dup = item_json();
        dup["table"] = json!("sales_order");
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(order_json()));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        m.insert("orders_v2".to_string(), schema(dup));
        let rep = lint_schemas(
            &m,
            &["sales_order".to_string(), "sales_order_item".to_string(), "orders_v2".to_string()],
        );
        assert!(rep.errors.iter().any(|e| e.contains("already declared by route 'sales_order'")), "{:?}", rep.errors);
    }

    #[test]
    fn state_machine_record_guards_validation() {
        // Invalid actor_column, not_same_as column, and actor_claim
        let mut v = order_json();
        v["state_machine"] = json!({
            "field": "status",
            "actor_claim": "nip",
            "transitions": [
                {
                    "from": "DRAFT",
                    "to": "CONFIRMED",
                    "actor_column": "missing_pic",
                    "actor_claim": "email",
                    "not_same_as": ["missing_preparer"],
                    "require_signature": {
                        "meaning_column": "missing_meaning",
                        "by_column": "missing_by",
                        "at_column": "missing_at"
                    }
                }
            ]
        });
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(v));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        let rep = lint_schemas(&m, &["sales_order".to_string(), "sales_order_item".to_string()]);
        assert!(
            rep.errors.iter().any(|e| e.contains("state_machine.actor_claim 'nip'")),
            "{:?}",
            rep.errors
        );
        assert!(
            rep.errors.iter().any(|e| e.contains("transitions[0].actor_claim 'email'")),
            "{:?}",
            rep.errors
        );
        assert!(
            rep.errors.iter().any(|e| e.contains("transitions[0].actor_column 'missing_pic'")),
            "{:?}",
            rep.errors
        );
        assert!(
            rep.errors.iter().any(|e| e.contains("transitions[0].not_same_as 'missing_preparer'")),
            "{:?}",
            rep.errors
        );
        assert!(
            rep.errors.iter().any(|e| e.contains("require_signature.meaning_column 'missing_meaning'")),
            "{:?}",
            rep.errors
        );
        assert!(
            rep.errors.iter().any(|e| e.contains("require_signature.by_column 'missing_by'")),
            "{:?}",
            rep.errors
        );
        assert!(
            rep.errors.iter().any(|e| e.contains("require_signature.at_column 'missing_at'")),
            "{:?}",
            rep.errors
        );

        // Valid configuration with real columns and valid actor_claim
        let mut ok = order_json();
        ok["columns"].as_array_mut().unwrap().push(json!({
            "name": "pic_nip", "type_data": "varchar(40)", "nullable": true
        }));
        ok["columns"].as_array_mut().unwrap().push(json!({
            "name": "prepared_by", "type_data": "varchar(40)", "nullable": true
        }));
        ok["state_machine"] = json!({
            "field": "status",
            "actor_claim": "cs",
            "transitions": [
                {
                    "from": "DRAFT",
                    "to": "CONFIRMED",
                    "actor_column": "pic_nip"
                },
                {
                    "from": "CONFIRMED",
                    "to": "APPROVED",
                    "roles": ["plant_qa_manager"],
                    "not_same_as": ["prepared_by", "pic_nip"]
                }
            ]
        });
        let mut m2 = HashMap::new();
        m2.insert("sales_order".to_string(), schema(ok));
        m2.insert("sales_order_item".to_string(), schema(item_json()));
        let rep2 = lint_schemas(&m2, &["sales_order".to_string(), "sales_order_item".to_string()]);
        assert!(rep2.errors.is_empty(), "{:?}", rep2.errors);
    }

    #[test]
    fn transition_requirements_and_delete_guard_lint() {
        let schema = |reason_col: &str, req: &str, del: &str, lock: &str| -> Value {
            json!({
                "table": "t",
                "columns": [
                    {"name": "id", "type_data": "int"},
                    {"name": "status", "type_data": "varchar(20)"},
                    {"name": "reason", "type_data": "varchar(20)"},
                    {"name": "secret", "type_data": "varchar(200)", "encrypt": true}
                ],
                "primary_key": {"columns": ["id"]},
                "put": {"enable_method": true, "columns": ["status", "reason*", "secret"]},
                "state_machine": {"field": "status", "transitions": [
                    {"from": "A", "to": "B", "require_columns": [req], "require_reason": {"column": reason_col}}
                ]},
                "locked_when": [{"status": "A"}, {(lock): "B"}],
                "del": {"enable_method": true, "allowed_when": {(del): ["A"]}}
            })
        };
        let lint = |v: &Value| {
            let s: TableSchema = serde_json::from_value(v.clone()).unwrap();
            let schemas = HashMap::from([("t".to_string(), Arc::new(s))]);
            lint_schemas(&schemas, &["t".to_string()])
        };
        let ok = lint(&schema("reason", "reason", "status", "status"));
        let relevant = |r: &LintReport| {
            let all: Vec<String> = r.errors.iter().chain(&r.warnings).cloned().collect();
            all.into_iter()
                .filter(|m| ["require_", "allowed_when", "locked_when field"].iter().any(|k| m.contains(k)))
                .collect::<Vec<_>>()
        };
        assert!(relevant(&ok).is_empty(), "{:?}", relevant(&ok));

        let bad = lint(&schema("nope1", "nope2", "nope3", "nope4"));
        for col in ["nope1", "nope2", "nope3", "nope4"] {
            assert!(bad.errors.iter().any(|e| e.contains(col)), "{}: {:?}", col, bad.errors);
        }
        let encrypted = lint(&schema("secret", "reason", "status", "status"));
        assert!(encrypted.errors.iter().any(|e| e.contains("is encrypted")), "{:?}", encrypted.errors);
        let header_only = lint(&schema("id", "reason", "status", "status"));
        assert!(header_only.warnings.iter().any(|e| e.contains("not in put.columns")), "{:?}", header_only.warnings);

        let raw = lint_raw_entity("t", &json!({"del": {"enable_method": true, "allow_when": {}}}));
        assert!(raw.warnings.iter().any(|w| w.contains("'allow_when'")), "{:?}", raw.warnings);
    }

    #[test]
    fn transition_guard_lint_and_misspelt_transition_key() {
        let mut v = order_json();
        v["state_machine"]["transitions"] = json!([{
            "from": "DRAFT", "to": "SHIPPED", "gaurd": [],
            "guard": [{"sql": "SELECT {record.nope} = 1", "message": "m"}]
        }]);
        let raw = lint_raw_entity("sales_order", &v);
        assert!(raw.warnings.iter().any(|w| w.contains("transitions[0] has unknown key 'gaurd'")), "{:?}", raw.warnings);
        assert!(!raw.warnings.iter().any(|w| w.contains("'guard'")), "{:?}", raw.warnings);

        let (mut m, r) = two();
        m.insert("sales_order".to_string(), schema(v));
        let rep = lint_schemas(&m, &r);
        assert!(rep.errors.iter().any(|e| e.contains("transitions[0].guard[0].sql: {record.nope}")), "{:?}", rep.errors);
    }

    #[test]
    fn duplicate_column_and_missing_state_field_are_errors() {
        let mut v = order_json();
        v["columns"].as_array_mut().unwrap().push(json!({"name": "status", "type_data": "varchar(5)"}));
        v["state_machine"]["field"] = json!("state");
        let mut m = HashMap::new();
        m.insert("sales_order".to_string(), schema(v));
        m.insert("sales_order_item".to_string(), schema(item_json()));
        let rep = lint_schemas(&m, &["sales_order".to_string(), "sales_order_item".to_string()]);
        assert!(rep.errors.iter().any(|e| e.contains("duplicate column name 'status'")), "{:?}", rep.errors);
        assert!(rep.errors.iter().any(|e| e.contains("state_machine.field 'state'")), "{:?}", rep.errors);
    }

    #[test]
    fn warnings_for_empty_params_external_fk_and_bare_default() {
        let mut v = item_json();
        v["get"]["parameters"] = json!([]);
        v["foreign_keys"][0]["reference_table"] = json!("external_crm");
        v["columns"].as_array_mut().unwrap().push(json!({"name": "note", "type_data": "varchar(50)", "default": "none"}));
        let mut m = HashMap::new();
        m.insert("sales_order_item".to_string(), schema(v));
        let rep = lint_schemas(&m, &["sales_order_item".to_string()]);
        assert!(rep.errors.is_empty(), "{:?}", rep.errors);
        assert!(rep.warnings.iter().any(|w| w.contains("page/limit/sort")), "{:?}", rep.warnings);
        assert!(rep.warnings.iter().any(|w| w.contains("reference_table 'external_crm'")), "{:?}", rep.warnings);
        assert!(rep.warnings.iter().any(|w| w.contains("default 'none' is an unquoted string")), "{:?}", rep.warnings);
    }

    #[test]
    fn route_without_schema_is_error() {
        let m: HashMap<String, Arc<TableSchema>> = HashMap::new();
        let rep = lint_schemas(&m, &["ghost".to_string()]);
        assert_eq!(rep.errors.len(), 1);
        assert!(rep.errors[0].contains("no entity schema was loaded"));
    }

    #[test]
    fn raw_entity_unknown_keys_are_warnings() {
        let raw = json!({
            "table": "t",
            "action_trigger": [],
            "position": {"x": 1},
            "columns": [{"name": "id", "type_data": "int", "nullabel": true, "default_value": null}]
        });
        let rep = lint_raw_entity("t", &raw);
        assert!(rep.errors.is_empty());
        assert_eq!(rep.warnings.len(), 2, "{:?}", rep.warnings);
        assert!(rep.warnings[0].contains("'action_trigger'"));
        assert!(rep.warnings[1].contains("'nullabel'"));
    }

    #[test]
    fn identifier_regex_equivalent() {
        assert!(is_valid_identifier("_a1"));
        assert!(is_valid_identifier("Table_9"));
        assert!(!is_valid_identifier(""));
        assert!(!is_valid_identifier("9abc"));
        assert!(!is_valid_identifier("a b"));
        assert!(!is_valid_identifier("a;"));
        assert!(!is_valid_identifier("naïve"));
    }

    #[test]
    fn stock_without_a_floor_is_named() {
        let warned = |value: &str, validate: Value| {
            let mut v = order_json();
            v["action_triggers"] = json!([{ "name": "take", "event": "on_create", "actions": [{
                "type": "update", "target_table": "sales_order", "filter": { "id": "{parent.id}" }, "set": { "total": value }, "validate": validate
            }] }]);
            let schemas = HashMap::from([("sales_order".to_string(), schema(v))]);
            lint_schemas(&schemas, &["sales_order".to_string()]).warnings.iter().any(|w| w.contains("below zero"))
        };
        assert!(warned("{current} - {item.qty}", Value::Null) && warned("total - 1", Value::Null));
        assert!(!warned("{current} + 1", Value::Null) && !warned("total_old - 1", Value::Null));
        assert!(!warned("total - 1", json!({ "min": { "total": 0 } })));
    }

    #[test]
    fn mistakes_in_the_books_are_named() {
        let entity = |v: Value| -> TableSchema { serde_json::from_value(v).unwrap() };
        let s = entity(json!({
            "table": "inv", "columns": [
                { "name": "id", "type_data": "int" }, { "name": "company_id", "type_data": "int" },
                { "name": "net_amount", "type_data": "double" }, { "name": "width", "type_data": "float" }
            ],
            "foreign_keys": [{ "column": "company_id", "reference_table": "company", "reference_column": "id" }],
            "state_machine": { "field": "status", "initial": "DRAFT", "transitions": [
                { "from": ["DRAFT"], "to": "OPEN" }, { "from": "OPEN", "to": "PAID" }, { "from": "VOID", "to": "DRAFT" }
            ] }
        }));
        let mut report = LintReport::default();
        lint_books(&mut report, "inv", &s);
        for part in ["primary_key", "'net_amount'", "'company_id' has no index", "to 'VOID'"] {
            assert!(report.warnings.iter().any(|w| w.contains(part)), "{part}: {report:?}");
        }
        assert_eq!(report.warnings.len(), 4, "{report:?}");

        let tenant = |s: &TableSchema| {
            let mut report = LintReport::default();
            lint_tenant(&mut report, "inv", s, Some("company_id"));
            (report.errors.len(), report.warnings.len())
        };
        assert_eq!(tenant(&s), (1, 0));
        let scoped = |filter: Value| {
            let mut s = s.clone();
            s.row_scope = serde_json::from_value(json!({ "filter": filter })).unwrap();
            tenant(&s)
        };
        assert_eq!(scoped(json!({ "company_id": "{user.company_id}" })), (0, 0));
        assert_eq!(scoped(json!([{ "company_id": "{user.company_id}" }, { "created_by_id": "{user.id}" }])), (1, 0));
        assert_eq!(tenant(&entity(json!({ "table": "unit", "columns": [{ "name": "id", "type_data": "int" }] }))), (0, 1));
    }
}

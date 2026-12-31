use std::collections::HashSet;
use std::sync::Arc;
use once_cell::sync::Lazy;
use serde_json::Value;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

use crate::log::{log_output, log_output_lazy};
use crate::model::{ParamJoin, TableSchema};
use crate::AppState;
use crate::database::state::DbParam;
use crate::nocode::pk_utils::{dbparam_from_str_and_type, dbparam_from_value_and_type, validate_pk_path};
use crate::storage::ast::{Filter as QF, Query as QQ, Val as QV, Expr as QE, Join as QJ, JoinKind as QJK};
use crate::helpers::{escape_like, is_supported_operator, operator_query};

// Env vars are loaded once at process start (dotenv in main()) and never change
// afterward, so resolve these once instead of on every GET request.
static LIMIT_DEFAULT_ENV: Lazy<i32> = Lazy::new(|| {
    std::env::var("LIMIT_DEFAULT").ok().and_then(|s| s.parse().ok()).unwrap_or(200)
});
static LIMIT_MAX_ENV: Lazy<i32> = Lazy::new(|| {
    std::env::var("LIMIT_MAX").ok().and_then(|s| s.parse().ok()).unwrap_or(2000).max(1)
});

/// Query parameters with a fixed meaning on every GET route. They are processed
/// even when `get.parameters` does not list them and are never treated as filters.
pub const RESERVED_PARAMS: &[&str] = &[
    "page", "limit", "sort", "ascending", "search", "count", "with_count", "redis",
    "fields", "filter", "after", "agg", "group_by",
];

/// Maximum nesting depth of a `?filter=` JSON tree (`and`/`or` groups).
pub const FILTER_MAX_DEPTH: usize = 5;
/// Maximum number of leaf conditions in a `?filter=` JSON tree.
pub const FILTER_MAX_LEAVES: usize = 50;

pub fn is_reserved(name: &str) -> bool { RESERVED_PARAMS.contains(&name) }

/// Result of `build_read_query`: the AST query plus what the executor needs to
/// run an optional COUNT and to produce the next keyset cursor.
#[derive(Debug, Clone)]
pub struct ReadQueryPlan {
    pub query: QQ,
    pub count_query: Option<QQ>,
    /// `(field as used in ORDER BY, asc)` — the active sort, used for cursors.
    pub sort_keys: Vec<(String, bool)>,
    pub limit: u32,
}

// ---------------------------------------------------------------------------
// Value helpers
// ---------------------------------------------------------------------------

fn to_val(s: &str) -> QV {
    if s.eq_ignore_ascii_case("true") { return QV::Bool(true); }
    if s.eq_ignore_ascii_case("false") { return QV::Bool(false); }
    if let Ok(i) = s.parse::<i64>() { return QV::I64(i); }
    if let Ok(f) = s.parse::<f64>()
        && crate::database::numeric::fits_f64(s)
    {
        return QV::F64(f);
    }
    QV::Str(s.to_string())
}

fn json_to_qv(v: &Value) -> QV {
    match v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() { QV::I64(i) }
            else if let Some(f) = n.as_f64() { QV::F64(f) } else { QV::Str(n.to_string()) }
        }
        Value::Bool(b) => QV::Bool(*b),
        Value::String(s) => QV::Str(s.clone()),
        Value::Null => QV::Null,
        other => QV::Str(other.to_string()),
    }
}

/// How the value of a filter is bound, after the type of its column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// "0012" and "true" are text.
    Text,
    Bool,
    /// A date or time: text that the database converts.
    Moment,
    /// A number, or a column without a known type: what the value looks like.
    Guess,
}

fn kind_of_type(type_data: &str) -> Kind {
    let t = type_data.trim().to_ascii_lowercase();
    if is_text_type(&t) {
        Kind::Text
    } else if t.starts_with("bool") {
        Kind::Bool
    } else if t.starts_with("date") || t.starts_with("time") {
        Kind::Moment
    } else {
        Kind::Guess
    }
}

/// Kind of a column of `schema`, or of a joined table that has an entity.
fn column_kind(schema: &TableSchema, col: &ColRef) -> Kind {
    let Some((table, name)) = col.key.rsplit_once('.').filter(|_| col.json_path.is_none()) else { return Kind::Guess };
    let kind = |s: &TableSchema| s.columns.iter().find(|c| c.name.eq_ignore_ascii_case(name)).map(|c| kind_of_type(&c.type_data));
    if table.eq_ignore_ascii_case(&schema.table) {
        return kind(schema).unwrap_or(Kind::Guess);
    }
    crate::registry::schema_of_table(table).and_then(|s| kind(&s)).unwrap_or(Kind::Guess)
}

fn typed_val(s: &str, kind: Kind) -> QV {
    match kind {
        Kind::Text | Kind::Moment => QV::Str(s.to_string()),
        Kind::Bool => match s.to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => QV::Bool(true),
            "false" | "0" | "no" => QV::Bool(false),
            _ => QV::Str(s.to_string()),
        },
        Kind::Guess => to_val(s),
    }
}

/// Parse a list value: JSON array string (`[1,"a"]`) or comma separated (`1,a`).
fn parse_list(raw: &str, kind: Kind) -> Vec<QV> {
    let t = raw.trim();
    if t.starts_with('[')
        && t.ends_with(']')
        && let Ok(arr) = serde_json::from_str::<Vec<Value>>(t)
    {
        return arr
            .iter()
            .map(|v| match v {
                Value::Number(n) if kind == Kind::Text => QV::Str(n.to_string()),
                other => json_to_qv(other),
            })
            .collect();
    }
    if t.contains(',') {
        return t.split(',').map(|s| typed_val(s.trim(), kind)).collect();
    }
    vec![typed_val(t, kind)]
}

// ---------------------------------------------------------------------------
// Column / operator key parsing
// ---------------------------------------------------------------------------

/// A column reference resolved from a `col.op` / `col->path.op` key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColRef {
    /// SQL expression used in the AST (dialect compiled for JSON paths).
    pub expr: String,
    /// Normalised identity used for allow-list matching:
    /// `table.col` or `table.col->path`.
    pub key: String,
    pub json_path: Option<String>,
}

fn valid_json_path(p: &str) -> bool {
    !p.is_empty() && p.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
}

fn valid_column_ident(c: &str) -> bool {
    !c.is_empty() && c.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
}

/// Compile `col->path` into a dialect specific JSON extraction expression.
pub fn json_path_expr(dialect: &str, col: &str, path: &str) -> String {
    match dialect {
        "postgres" => {
            if path.contains('.') {
                let parts = path.split('.').collect::<Vec<_>>().join(",");
                format!("{} #>> '{{{}}}'", col, parts)
            } else {
                format!("{}->>'{}'", col, path)
            }
        }
        "mysql" => format!("JSON_UNQUOTE(JSON_EXTRACT({},'$.{}'))", col, path),
        "sqlite" => format!("json_extract({},'$.{}')", col, path),
        "mssql" => format!("JSON_VALUE({},'$.{}')", col, path),
        _ => format!("{}.{}", col, path),
    }
}

/// Parse a parameter key into `(column, canonical operator, operator symbol)`.
///
/// * `strict = false` mirrors the lenient legacy behaviour of
///   `split_column_operator` (unknown suffix => `=`), used for declared params.
/// * `strict = true` rejects unknown operators (used for `?filter=` leaves).
pub fn parse_param_key(key: &str, table: &str, dialect: &str, strict: bool) -> Result<(ColRef, String, String), String> {
    let key = key.trim();
    if key.is_empty() { return Err("empty filter key".into()); }

    let (col_part, path, op_sym): (String, Option<String>, String) = if let Some((c, rest)) = key.split_once("->") {
        let (p, op) = match rest.rsplit_once('.') {
            Some((p, op)) if is_supported_operator(op) => (p.to_string(), op.to_string()),
            // `meta->a.b` with no operator suffix: whole rest is the path, op = eq
            _ => (rest.to_string(), "eq".to_string()),
        };
        if p != "*" && !valid_json_path(&p) {
            return Err(format!("invalid JSON path '{}' in '{}'", p, key));
        }
        (c.to_string(), Some(p), op)
    } else {
        match key.rsplit_once('.') {
            Some((c, op)) if is_supported_operator(op) => (c.to_string(), None, op.to_string()),
            Some((c, op)) => {
                if strict { return Err(format!("unsupported operator '{}' in '{}'", op, key)); }
                (c.to_string(), None, op.to_string())
            }
            None => (key.to_string(), None, "eq".to_string()),
        }
    };

    if !valid_column_ident(&col_part) {
        return Err(format!("invalid column name '{}'", col_part));
    }
    let qualified = if col_part.contains('.') { col_part } else { format!("{}.{}", table, col_part) };
    let canonical = {
        let o = operator_query(&op_sym);
        if o.is_empty() { "=".to_string() } else { o }
    };
    let col = match &path {
        Some(p) => ColRef {
            expr: json_path_expr(dialect, &qualified, p),
            key: format!("{}->{}", qualified, p),
            json_path: Some(p.clone()),
        },
        None => ColRef { expr: qualified.clone(), key: qualified, json_path: None },
    };
    Ok((col, canonical, op_sym))
}

/// Build one leaf filter from a canonical operator and the raw request value.
/// Returns `None` when the value is empty for an operator that needs one.
pub fn build_leaf_filter(column: String, operator: &str, raw: &str, kind: Kind) -> Option<QF> {
    let to_val = |s: &str| typed_val(s, kind);
    let v = raw.trim();
    let f = match operator {
        "isnull" => {
            if matches!(v.to_ascii_lowercase().as_str(), "false" | "0" | "no") { QF::IsNotNull(column) } else { QF::IsNull(column) }
        }
        "notnull" => {
            if matches!(v.to_ascii_lowercase().as_str(), "false" | "0" | "no") { QF::IsNull(column) } else { QF::IsNotNull(column) }
        }
        _ if v.is_empty() => return None,
        "is" => {
            if v.eq_ignore_ascii_case("NULL") { QF::IsNull(column) }
            else if v.eq_ignore_ascii_case("NOT NULL") { QF::IsNotNull(column) }
            else { QF::Eq(column, to_val(v)) }
        }
        "=" => {
            let t = v;
            if (t.starts_with('[') && t.ends_with(']')) || t.contains(',') {
                let mut vs = parse_list(t, kind);
                if kind == Kind::Text && vs.len() > 1 && !t.starts_with('[') {
                    // "PT Maju, Tbk" is also one value.
                    vs.push(to_val(t));
                }
                if vs.len() == 1 && let Some(single) = vs.pop() {
                    QF::Eq(column, single)
                } else {
                    QF::In(column, vs)
                }
            } else { QF::Eq(column, to_val(t)) }
        }
        "<>" => QF::Ne(column, to_val(v)),
        "<" => QF::Lt(column, to_val(v)),
        "<=" => QF::Lte(column, to_val(v)),
        ">" => QF::Gt(column, to_val(v)),
        ">=" => QF::Gte(column, to_val(v)),
        // `like` has always been case-insensitive on this read path; keep it.
        "like" | "ilike" => QF::ILike(column, wrap_like(raw)),
        "nlike" => QF::NotLike(column, wrap_like(raw)),
        "startswith" => QF::Like(column, format!("{}%", escape_like(raw))),
        "endswith" => QF::Like(column, format!("%{}", escape_like(raw))),
        "contains" => QF::Like(column, format!("%{}%", escape_like(raw))),
        "in" => QF::In(column, parse_list(v, kind)),
        "nin" => QF::NotIn(column, parse_list(v, kind)),
        "between" => {
            let mut it = parse_list(v, kind).into_iter();
            if let (Some(lo), Some(hi), None) = (it.next(), it.next(), it.next()) {
                QF::Between(column, lo, hi)
            } else {
                QF::Eq(column, to_val(v))
            }
        }
        _ => QF::Eq(column, to_val(v)),
    };
    Some(f)
}

/// Legacy `like` semantics: wrap in `%..%` unless the caller already supplied
/// wildcards (split_column_operator used to wrap unconditionally; a value that
/// already starts and ends with `%` is left alone to avoid `%%x%%`).
fn wrap_like(raw: &str) -> String {
    if raw.starts_with('%') && raw.ends_with('%') && raw.len() >= 2 { raw.to_string() } else { format!("%{}%", raw) }
}

// ---------------------------------------------------------------------------
// Schema helpers
// ---------------------------------------------------------------------------

/// One entry of `?sort=`: `[-]column` or `column asc|desc`, the column optionally qualified by
/// its table. `None` when it is anything else, since the name ends up in ORDER BY.
pub(crate) fn parse_sort_token(token: &str) -> Option<(&str, Option<bool>)> {
    let token = token.trim();
    let (column, asc) = match token.strip_prefix('-') {
        Some(rest) => (rest.trim(), Some(false)),
        None => match token.split_once(char::is_whitespace) {
            Some((name, dir)) if dir.trim().eq_ignore_ascii_case("asc") => (name, Some(true)),
            Some((name, dir)) if dir.trim().eq_ignore_ascii_case("desc") => (name, Some(false)),
            Some(_) => return None,
            None => (token, None),
        },
    };
    let identifier = |s: &str| {
        !s.is_empty() && !s.starts_with(|c: char| c.is_ascii_digit()) && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    };
    (column.split('.').count() <= 2 && column.split('.').all(identifier)).then_some((column, asc))
}

fn bare(name: &str) -> &str { name.rsplit('.').next().unwrap_or(name).trim() }

/// `(bare column name, alias)` for a configured select column such as
/// `t.col`, `col`, `t.col AS x`, `COUNT(x) as cnt`.
fn column_names(c: &str) -> (String, Option<String>) {
    let s = c.trim();
    let lower = s.to_lowercase();
    if let Some(pos) = lower.rfind(" as ") {
        let left = s[..pos].trim();
        let alias = s[pos + 4..].trim();
        let base = bare(left).to_string();
        return (base, if alias.is_empty() { None } else { Some(alias.to_string()) });
    }
    (bare(s).to_string(), None)
}

pub(crate) fn is_text_type(t: &str) -> bool {
    let t = t.trim().to_ascii_lowercase();
    ["varchar", "char", "text", "string", "nvarchar", "nchar", "enum", "json", "uuid", "clob"]
        .iter().any(|p| t.starts_with(p))
        || t.contains("text") || t.contains("char")
}

fn is_numeric_type(t: &str) -> bool {
    let t = t.trim().to_ascii_lowercase();
    ["int", "bigint", "smallint", "tinyint", "mediumint", "integer", "decimal", "numeric", "float",
     "double", "real", "number", "serial", "bigserial", "money"]
        .iter().any(|p| t.starts_with(p))
        || t.contains("int")
}

/// Build the `?search=` OR group over PK + indexed columns, honouring column types.
pub fn build_search_filter(table_schema: &TableSchema, term: &str) -> Option<QF> {
    let term = term.trim();
    if term.is_empty() { return None; }
    let mut cols: Vec<String> = Vec::new();
    if !table_schema.search_columns.is_empty() {
        // Explicit, indexed (pg_trgm) search set configured on the entity.
        cols.extend(table_schema.search_columns.iter().cloned());
    } else {
        for c in table_schema.primary_key.columns.iter() { cols.push(c.clone()); }
        for idx in table_schema.indexes.iter() { for c in idx.columns.iter() { cols.push(c.clone()); } }
    }

    let mut seen: HashSet<String> = HashSet::new();
    let mut ors: Vec<QF> = Vec::with_capacity(cols.len());
    let numeric_term = to_val(term);
    let term_is_number = matches!(numeric_term, QV::I64(_) | QV::F64(_));
    let has_types = !table_schema.columns.is_empty();

    for column in cols {
        let b = bare(&column).to_string();
        if b.is_empty() || !seen.insert(b.clone()) { continue; }
        let qualified = if column.contains('.') { column.clone() } else { format!("{}.{}", table_schema.table, b) };
        let type_data = table_schema.columns.iter().find(|c| c.name == b).map(|c| c.type_data.as_str());
        match type_data {
            Some(t) if is_text_type(t) => ors.push(QF::ILike(qualified, format!("%{}%", term))),
            Some(t) if is_numeric_type(t) => {
                if term_is_number { ors.push(QF::Eq(qualified, numeric_term.clone())); }
            }
            Some(_) => { /* date/bool/binary: skip */ }
            None if !has_types => ors.push(QF::ILike(qualified, format!("%{}%", term))),
            None => { /* unknown column with a typed schema: skip */ }
        }
    }
    if ors.is_empty() { None } else { Some(QF::Or(ors)) }
}

/// Intersect the configured select columns with a client `?fields=` list.
pub fn select_fields(table_schema: &TableSchema, fields: &str) -> Vec<String> {
    let configured = &table_schema.get.columns;
    let wanted: HashSet<String> = fields.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect();
    if wanted.is_empty() { return configured.clone(); }
    let pks: HashSet<String> = table_schema.primary_key.columns.iter().map(|c| bare(c).to_string()).collect();

    let mut out: Vec<String> = Vec::new();
    let mut matched_any = false;
    let mut pk_present: HashSet<String> = HashSet::new();
    for c in configured.iter() {
        let (base, alias) = column_names(c);
        let is_pk = pks.contains(&base) || alias.as_ref().map(|a| pks.contains(a)).unwrap_or(false);
        let hit = wanted.contains(&base) || alias.as_ref().map(|a| wanted.contains(a)).unwrap_or(false);
        if hit { matched_any = true; }
        if hit || is_pk {
            if is_pk { pk_present.insert(base.clone()); if let Some(a) = &alias { pk_present.insert(a.clone()); } }
            out.push(c.clone());
        }
    }
    if !matched_any { return configured.clone(); }
    for pk in table_schema.primary_key.columns.iter() {
        let b = bare(pk);
        if !pk_present.contains(b) {
            out.push(if pk.contains('.') { pk.clone() } else { format!("{}.{}", table_schema.table, b) });
        }
    }
    out
}

// ---------------------------------------------------------------------------
// `?filter=` JSON
// ---------------------------------------------------------------------------

struct FilterCtx<'a> {
    schema: &'a TableSchema,
    table: &'a str,
    dialect: &'a str,
    declared: &'a HashSet<String>,
    leaves: usize,
    touches_deleted_at: bool,
}

fn column_allowed(declared: &HashSet<String>, col: &ColRef) -> bool {
    if declared.contains(&col.key) { return true; }
    if col.json_path.is_some()
        && let Some((base, _)) = col.key.split_once("->")
    {
        return declared.contains(&format!("{}->*", base));
    }
    false
}

fn leaf_value_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn parse_filter_node(v: &Value, ctx: &mut FilterCtx, depth: usize) -> Result<Option<QF>, String> {
    if depth > FILTER_MAX_DEPTH {
        return Err(format!("filter nesting exceeds max depth {}", FILTER_MAX_DEPTH));
    }
    match v {
        Value::Array(items) => {
            let mut parts = Vec::with_capacity(items.len());
            for it in items { if let Some(f) = parse_filter_node(it, ctx, depth + 1)? { parts.push(f); } }
            Ok(if parts.is_empty() { None } else if parts.len() == 1 { parts.pop() } else { Some(QF::And(parts)) })
        }
        Value::Object(map) => {
            let mut parts: Vec<QF> = Vec::with_capacity(map.len());
            for (k, val) in map {
                let kl = k.trim().to_ascii_lowercase();
                if kl == "and" || kl == "or" {
                    let items = val.as_array().ok_or_else(|| format!("'{}' must be an array", kl))?;
                    let mut group = Vec::with_capacity(items.len());
                    for it in items { if let Some(f) = parse_filter_node(it, ctx, depth + 1)? { group.push(f); } }
                    if group.is_empty() { continue; }
                    parts.push(if kl == "and" { QF::And(group) } else { QF::Or(group) });
                    continue;
                }
                ctx.leaves += 1;
                if ctx.leaves > FILTER_MAX_LEAVES {
                    return Err(format!("filter has more than {} conditions", FILTER_MAX_LEAVES));
                }
                let (col, op, _sym) = parse_param_key(k, ctx.table, ctx.dialect, true)?;
                if col.json_path.as_deref() == Some("*") {
                    return Err(format!("wildcard JSON path not allowed in filter key '{}'", k));
                }
                if !column_allowed(ctx.declared, &col) {
                    return Err(format!("column '{}' is not allowed in filter", k));
                }
                if col.key.contains("deleted_at") { ctx.touches_deleted_at = true; }
                let kind = column_kind(ctx.schema, &col);
                let f = match (val, op.as_str()) {
                    (Value::Null, "=") | (Value::Null, "is") => QF::IsNull(col.expr),
                    (Value::Null, "<>") => QF::IsNotNull(col.expr),
                    _ => match build_leaf_filter(col.expr, &op, &leaf_value_string(val), kind) {
                        Some(f) => f,
                        None => return Err(format!("filter key '{}' has an empty value", k)),
                    },
                };
                parts.push(f);
            }
            Ok(if parts.is_empty() { None } else if parts.len() == 1 { parts.pop() } else { Some(QF::And(parts)) })
        }
        Value::String(s) => {
            // Allow a JSON-encoded string (double encoded by some clients).
            let parsed: Value = serde_json::from_str(s).map_err(|e| format!("invalid filter JSON: {}", e))?;
            if parsed.is_string() { return Err("invalid filter JSON".into()); }
            parse_filter_node(&parsed, ctx, depth)
        }
        _ => Err("filter must be a JSON object or array".into()),
    }
}

/// Set of column identities (`table.col`, `table.col->path`, `table.col->*`)
/// that appear anywhere in `get.parameters` (any operator).
pub fn declared_columns<'a>(table_schema: &'a TableSchema, dialect: &str) -> &'a HashSet<String> {
    // The identity keys do not depend on the dialect (only the compiled `expr`
    // does), so one computation per schema is correct for every backend.
    table_schema.declared_cols.get_or_init(|| compute_declared_columns(table_schema, dialect))
}

fn compute_declared_columns(table_schema: &TableSchema, dialect: &str) -> HashSet<String> {
    let mut set = HashSet::new();
    for param in &table_schema.get.parameters {
        let clean = param.trim_start_matches('*');
        if is_reserved(clean) || clean.contains("paramjoin") { continue; }
        for part in clean.split('|') {
            if let Ok((col, _, _)) = parse_param_key(part, &table_schema.table, dialect, false) {
                set.insert(col.key);
            }
        }
    }
    set
}

/// Request keys that look like a column filter but match no `get.parameters`
/// entry, i.e. the ones [`build_read_query`] would skip. Keys that cannot be
/// meant as a filter (cache busters such as `_=123`) are not reported.
pub fn undeclared_filter_keys(table_schema: &TableSchema, params_map: &serde_json::Map<String, Value>) -> Vec<String> {
    params_map
        .keys()
        .filter(|k| !is_reserved(k) && !k.contains("paramjoin") && !crate::nocode::report::is_parameter(table_schema, k))
        .filter(|k| {
            k.contains('.') || k.contains('|') || k.contains("->") || table_schema.columns.iter().any(|c| c.name == **k)
        })
        .filter(|k| {
            !table_schema.get.parameters.iter().any(|p| {
                let p = p.trim_start_matches('*');
                match p.split_once("->*") {
                    Some((col, suffix)) => {
                        k.strip_prefix(col).is_some_and(|r| r.starts_with("->"))
                            && k.ends_with(suffix)
                            && parse_param_key(k, &table_schema.table, "", true)
                                .is_ok_and(|(c, _, _)| c.json_path.as_deref() != Some("*"))
                    }
                    None => p == k.as_str(),
                }
            })
        })
        .cloned()
        .collect()
}

/// Columns of this entity that a request filters or sorts by although the caller may not read
/// them: the rows that match would tell their values.
pub fn hidden_columns_used(table_schema: &TableSchema, params_map: &serde_json::Map<String, Value>, allowed: Option<&[String]>) -> Vec<String> {
    fn leaves(node: &Value, out: &mut Vec<String>) {
        match node {
            Value::Array(items) => items.iter().for_each(|n| leaves(n, out)),
            Value::Object(map) => {
                for (key, value) in map {
                    match key.to_ascii_lowercase().as_str() {
                        "and" | "or" | "not" => leaves(value, out),
                        _ => out.push(key.clone()),
                    }
                }
            }
            Value::String(text) => {
                if let Ok(parsed @ (Value::Array(_) | Value::Object(_))) = serde_json::from_str::<Value>(text) {
                    leaves(&parsed, out);
                }
            }
            _ => {}
        }
    }
    let Some(allowed) = allowed else { return Vec::new() };
    let mut keys: Vec<String> = params_map.keys().filter(|k| !is_reserved(k)).flat_map(|k| k.split('|').map(str::to_string)).collect();
    if let Some(filter) = params_map.get("filter") {
        leaves(filter, &mut keys);
    }
    let mut names: Vec<String> = keys
        .iter()
        .filter_map(|k| parse_param_key(k, &table_schema.table, "", false).ok())
        .map(|(col, _, _)| col.key.split("->").next().unwrap_or_default().to_string())
        .collect();
    if let Some(sort) = params_map.get("sort") {
        names.extend(param_str(sort).split(',').filter_map(parse_sort_token).map(|(name, _)| name.to_string()));
    }
    let own = |name: &str| name.rsplit_once('.').is_none_or(|(table, _)| table.eq_ignore_ascii_case(&table_schema.table));
    names.retain(|n| own(n));
    let mut hidden: Vec<String> = names.iter().map(|n| bare(n).to_string()).filter(|n| hides(table_schema, allowed, n)).collect();
    hidden.sort();
    hidden.dedup();
    hidden
}

fn hides(table_schema: &TableSchema, allowed: &[String], column: &str) -> bool {
    table_schema.columns.iter().any(|c| c.name == column)
        && !table_schema.primary_key.columns.iter().any(|c| bare(c) == column)
        && !allowed.iter().any(|a| bare(a) == column)
}

/// `?search=` looks only into columns the caller may read. `None` = the entity as it is.
pub fn searchable_for(table_schema: &TableSchema, allowed: Option<&[String]>) -> Option<TableSchema> {
    let allowed = allowed?;
    let used: Vec<&String> = if table_schema.search_columns.is_empty() {
        table_schema.primary_key.columns.iter().chain(table_schema.indexes.iter().flat_map(|i| &i.columns)).collect()
    } else {
        table_schema.search_columns.iter().collect()
    };
    if !used.iter().any(|c| hides(table_schema, allowed, bare(c))) {
        return None;
    }
    let mut visible: Vec<String> = used.into_iter().filter(|c| !hides(table_schema, allowed, bare(c))).cloned().collect();
    if visible.is_empty() {
        visible = table_schema.primary_key.columns.clone();
    }
    Some(TableSchema { search_columns: visible, ..table_schema.clone() })
}

/// Parse a `?filter=` JSON value into an AST filter, enforcing the allow-list,
/// depth and leaf limits. Returns `(filter, touches_deleted_at)`.
pub fn parse_filter_json(table_schema: &TableSchema, dialect: &str, raw: &Value) -> Result<(Option<QF>, bool), String> {
    let declared = declared_columns(table_schema, dialect);
    let mut ctx = FilterCtx { schema: table_schema, table: &table_schema.table, dialect, declared, leaves: 0, touches_deleted_at: false };
    let f = parse_filter_node(raw, &mut ctx, 1)?;
    Ok((f, ctx.touches_deleted_at))
}

// ---------------------------------------------------------------------------
// Cursor pagination
// ---------------------------------------------------------------------------

pub fn encode_cursor(vals: &[Value]) -> String {
    URL_SAFE_NO_PAD.encode(serde_json::to_vec(vals).unwrap_or_default())
}

pub fn decode_cursor(s: &str) -> Result<Vec<Value>, String> {
    let bytes = URL_SAFE_NO_PAD.decode(s.trim())
        .or_else(|_| base64::engine::general_purpose::STANDARD.decode(s.trim()))
        .map_err(|_| "invalid cursor".to_string())?;
    let v: Value = serde_json::from_slice(&bytes).map_err(|_| "invalid cursor".to_string())?;
    match v {
        Value::Array(a) => Ok(a),
        _ => Err("invalid cursor".into()),
    }
}

/// Keyset predicate for sort keys `(field, asc)` positioned after `vals`:
/// `(k1 > v1) OR (k1 = v1 AND k2 > v2) OR ...` (direction per key).
///
/// `nullable` tells which keys may be NULL. PostgreSQL sorts NULL as the largest value, the others
/// as the smallest.
pub fn keyset_filter(keys: &[(String, bool)], vals: &[QV], dialect: &str, nullable: &dyn Fn(&str) -> bool) -> Result<QF, String> {
    if keys.is_empty() || keys.len() != vals.len() {
        return Err("cursor does not match the active sort".into());
    }
    // Rows after the cursor by key `i` alone; `None` = there are none.
    let cmp = |i: usize| -> Option<QF> {
        let (k, asc) = &keys[i];
        let nulls_last = *asc == (dialect == "postgres");
        if matches!(vals[i], QV::Null) {
            return (!nulls_last).then(|| QF::IsNotNull(k.clone()));
        }
        let after = if *asc { QF::Gt(k.clone(), vals[i].clone()) } else { QF::Lt(k.clone(), vals[i].clone()) };
        Some(if nulls_last && nullable(k) { QF::Or(vec![after, QF::IsNull(k.clone())]) } else { after })
    };
    let same = |i: usize| match &vals[i] {
        QV::Null => QF::IsNull(keys[i].0.clone()),
        v => QF::Eq(keys[i].0.clone(), v.clone()),
    };
    let mut ors = Vec::with_capacity(keys.len());
    for i in 0..keys.len() {
        let Some(after) = cmp(i) else { continue };
        if i == 0 {
            ors.push(after);
        } else {
            let mut ands: Vec<QF> = (0..i).map(same).collect();
            ands.push(after);
            ors.push(QF::And(ands));
        }
    }
    Ok(match ors.len() {
        // Nothing sorts after the cursor.
        0 => QF::In(keys[0].0.clone(), Vec::new()),
        1 => ors.remove(0),
        _ => QF::Or(ors),
    })
}

/// Build the cursor for the row that ends the current page, or `None` when a
/// sort key value is missing from the row.
pub fn next_cursor_from_row(row: &Value, keys: &[(String, bool)]) -> Option<String> {
    let obj = row.as_object()?;
    let mut vals = Vec::with_capacity(keys.len());
    for (k, _) in keys {
        let v = obj.get(bare(k)).or_else(|| obj.get(k.as_str()))?;
        vals.push(v.clone());
    }
    Some(encode_cursor(&vals))
}

// ---------------------------------------------------------------------------
// Query planning (pure; unit-testable without a database)
// ---------------------------------------------------------------------------

fn param_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn truthy(v: &Value) -> bool {
    match v {
        Value::Bool(b) => *b,
        Value::String(s) => matches!(s.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes"),
        Value::Number(n) => n.as_i64().map(|x| x != 0).unwrap_or(false),
        _ => false,
    }
}

/// Does `get` return rows of the table, rather than groups of them?
fn keeps_rows(schema: &TableSchema) -> bool {
    static AGGREGATE: Lazy<regex::Regex> =
        Lazy::new(|| regex::Regex::new(r"(?i)\b(count|sum|avg|min|max|string_agg|group_concat|array_agg|json_agg)\s*\(|\bdistinct\b").unwrap());
    schema.report.is_none()
        && schema.get.column_groups.is_empty()
        && !schema.get.columns.iter().any(|c| AGGREGATE.is_match(c))
        && (schema.columns.is_empty()
            || schema.primary_key.columns.iter().all(|pk| schema.columns.iter().any(|c| c.name == bare(pk))))
}

#[allow(clippy::collapsible_if)]
pub fn build_read_query(
    table_schema: &TableSchema,
    params_map: &serde_json::Map<String, Value>,
    dialect: &str,
) -> Result<ReadQueryPlan, String> {
    let limit_default_env: i32 = *LIMIT_DEFAULT_ENV;
    let limit_max_env: i32 = *LIMIT_MAX_ENV;

    let mut i_limit_ast = limit_default_env;
    let mut i_page_ast = 1i32;
    let mut order_col_ast = table_schema.get.order_by.clone().join(", ");
    let mut order_type_ast = "ASC".to_string();
    let mut is_deleted_at = true;
    let mut fields_param: Option<String> = None;
    let mut after_param: Option<String> = None;

    let mut filters: Vec<QF> = Vec::with_capacity(params_map.len());
    let mut paramjoins_ast: Vec<ParamJoin> = Vec::with_capacity(4);

    // Identify param joins first
    for (k, v) in params_map {
        if k.contains("paramjoin") {
            if let Some(s) = v.as_str() {
                paramjoins_ast.push(ParamJoin { name: k.replace(".eq", ""), value: s.to_string() });
            }
        }
    }

    // ---- Reserved params: processed before (and independent of) the allow-list.
    if let Some(v) = params_map.get("page") {
        i_page_ast = param_str(v).parse::<i32>().ok().filter(|v| *v > 0).unwrap_or(1);
    }
    if let Some(v) = params_map.get("limit") {
        i_limit_ast = param_str(v).parse::<i32>().ok().map(|v| v.clamp(1, limit_max_env)).unwrap_or(limit_default_env);
    }
    if let Some(v) = params_map.get("sort") {
        let value_str = param_str(v);
        if !value_str.is_empty() { order_col_ast = value_str; }
    }
    if let Some(v) = params_map.get("ascending") {
        order_type_ast = if param_str(v).eq_ignore_ascii_case("true") { "ASC".into() } else { "DESC".into() };
    }
    if let Some(v) = params_map.get("search") {
        if let Some(f) = build_search_filter(table_schema, &param_str(v)) { filters.push(f); }
    }
    if let Some(v) = params_map.get("fields") {
        let s = param_str(v);
        if !s.trim().is_empty() { fields_param = Some(s); }
    }
    if let Some(v) = params_map.get("after") {
        let s = param_str(v);
        if !s.trim().is_empty() { after_param = Some(s); }
    }
    if let Some(v) = params_map.get("filter") {
        let (f, touches_deleted) = parse_filter_json(table_schema, dialect, v)?;
        if touches_deleted { is_deleted_at = false; }
        if let Some(f) = f { filters.push(f); }
    }

    // ---- Declared parameters (allow-list): exact name match.
    for param in &table_schema.get.parameters {
        let clean_param = param.trim_start_matches('*');
        if is_reserved(clean_param) || clean_param.contains("paramjoin") { continue; }

        if clean_param.contains("->*") {
            // Wildcard JSON path declaration: `meta->*.eq` accepts `meta->anykey.eq`.
            let Some((prefix, suffix)) = clean_param.split_once("->*") else { continue };
            let prefix = format!("{}->", prefix);
            for (k, v) in params_map {
                if !k.starts_with(&prefix) || !k.ends_with(suffix) || is_reserved(k) { continue; }
                let (col, op, _) = match parse_param_key(k, &table_schema.table, dialect, true) { Ok(x) => x, Err(_) => continue };
                if col.json_path.as_deref() == Some("*") { continue; }
                if let Some(f) = build_leaf_filter(col.expr, &op, &param_str(v), Kind::Guess) { filters.push(f); }
            }
            continue;
        }

        let Some(value) = params_map.get(clean_param) else { continue };
        let value_str = param_str(value);
        if clean_param.contains("deleted_at") { is_deleted_at = false; }

        if clean_param.contains('|') {
            let mut ors: Vec<QF> = Vec::with_capacity(clean_param.matches('|').count() + 1);
            for part in clean_param.split('|') {
                let (col, op, _) = parse_param_key(part, &table_schema.table, dialect, false)?;
                if col.json_path.as_deref() == Some("*") { continue; }
                let kind = column_kind(table_schema, &col);
                if let Some(f) = build_leaf_filter(col.expr, &op, &value_str, kind) { ors.push(f); }
            }
            if !ors.is_empty() { filters.push(QF::Or(ors)); }
        } else {
            let (col, op, _) = parse_param_key(clean_param, &table_schema.table, dialect, false)?;
            if col.json_path.as_deref() == Some("*") { continue; }
            let kind = column_kind(table_schema, &col);
            if let Some(f) = build_leaf_filter(col.expr, &op, &value_str, kind) { filters.push(f); }
        }
    }

    // default deleted_at IS NULL if not requested otherwise (skip for append-only flx_audit_trail)
    if is_deleted_at && table_schema.report.is_none() && table_schema.table != crate::nocode::audit_trail::TABLE {
        filters.push(QF::IsNull(format!("{}.deleted_at", table_schema.table)));
    }

    // projection
    let select_columns = match &fields_param {
        Some(f) => select_fields(table_schema, f),
        None => table_schema.get.columns.clone(),
    };
    let mut q = QQ::from(table_schema.table.clone()).select(select_columns);

    // where
    if !filters.is_empty() {
        q = q.r#where(QF::And(filters));
    }

    // Apply where_clause from schema (raw, trusted conditions) to the WHERE clause.
    for wc in &table_schema.get.where_clause {
        if !wc.trim().is_empty() { q.where_raw.push(wc.clone()); }
    }

    // Order By allow-list
    let mut allowed_unqualified: HashSet<String> = HashSet::new();
    for c in table_schema.get.columns.iter() {
        let (base, alias) = column_names(c);
        if !base.is_empty() { allowed_unqualified.insert(base); }
        if let Some(a) = alias { allowed_unqualified.insert(a); }
    }
    for idx in table_schema.indexes.iter() {
        for c in idx.columns.iter() {
            let b = bare(c);
            if !b.is_empty() { allowed_unqualified.insert(b.to_string()); }
        }
    }
    for j in table_schema.get.join_tables.iter() {
        for c in j.columns.iter() {
            let b = bare(c);
            if !b.is_empty() { allowed_unqualified.insert(b.to_string()); }
        }
    }
    for c in table_schema.primary_key.columns.iter() {
        let b = bare(c);
        if !b.is_empty() { allowed_unqualified.insert(b.to_string()); }
    }

    let global_asc = order_type_ast.eq_ignore_ascii_case("ASC");
    let mut any_order = false;
    for token in order_col_ast.split(',') {
        let Some((col_str, asc_opt)) = parse_sort_token(token) else { continue };
        if !allowed_unqualified.contains(bare(col_str)) { continue; }
        q = q.order_by(col_str.to_string(), asc_opt.unwrap_or(global_asc));
        any_order = true;
    }
    if !any_order {
        for col in table_schema.get.order_by.iter() {
            let col_trim = col.trim();
            if col_trim.is_empty() { continue; }
            if allowed_unqualified.contains(bare(col_trim)) || allowed_unqualified.contains(col_trim) {
                q = q.order_by(col_trim.to_string(), global_asc);
            }
        }
    }

    // The key completes the order: rows with equal sort values would otherwise change places
    // between two pages, by number as well as by cursor.
    if keeps_rows(table_schema) {
        let missing: Vec<&String> = table_schema
            .primary_key
            .columns
            .iter()
            .filter(|pk| !q.sort.iter().any(|s| bare(&s.field) == bare(pk)))
            .collect();
        let returned = |pk: &str| {
            q.projection.iter().any(|c| {
                let (base, alias) = column_names(c);
                base == "*" || alias.as_deref().unwrap_or(&base) == bare(pk)
            })
        };
        // The cursor is read from the last row.
        if q.sort.is_empty() || missing.iter().all(|pk| returned(pk)) {
            for pk in missing {
                let field = if pk.contains('.') { pk.clone() } else { format!("{}.{}", table_schema.table, bare(pk)) };
                q = q.order_by(field, true);
            }
        }
    }
    let sort_keys: Vec<(String, bool)> = q.sort.iter().map(|s| (s.field.clone(), s.asc)).collect();

    // JOINs (with safe paramjoin replacements)
    for j in &table_schema.get.join_tables {
        let mut logical = j.logical.clone();
        for pj in &paramjoins_ast {
            let safe_val: String = pj.value.chars().filter(|c| c.is_alphanumeric() || *c == '_' || *c == '.').collect();
            logical = logical.replace(&pj.name, &safe_val);
        }
        let parse_col_eq = |s: &str| -> Option<(String, String)> {
            let (l, r) = s.split_once('=')?;
            let lhs = l.trim();
            let rhs = r.trim();
            if lhs.is_empty() || rhs.is_empty() { return None; }
            if !lhs.contains('.') || !rhs.contains('.') { return None; }
            Some((lhs.to_string(), rhs.to_string()))
        };
        if let Some((lhs, rhs)) = parse_col_eq(&logical) {
            if j.type_join.eq_ignore_ascii_case("left") {
                q = q.join_left_expr(j.table.clone(), QE::ColEq(lhs, rhs));
            } else {
                q = q.join_inner_expr(j.table.clone(), QE::ColEq(lhs, rhs));
            }
        } else {
            let kind = if j.type_join.eq_ignore_ascii_case("left") { QJK::Left } else { QJK::Inner };
            q.joins.push(QJ { kind, table: j.table.clone(), on: logical, on_expr: None });
        }
    }

    // GROUP BY
    if !table_schema.get.column_groups.is_empty() {
        q = q.group_by(table_schema.get.column_groups.clone());
    }
    // HAVING
    if !table_schema.get.having.is_empty() {
        let hv = table_schema.get.having.iter().cloned().map(QE::Raw).collect::<Vec<_>>();
        q = q.having_expr(hv);
    }

    if crate::nocode::report::is_requested(params_map) {
        crate::nocode::report::aggregate(table_schema, params_map, dialect, &mut q)
            .map_err(|e| format!("{}{}", crate::nocode::repositories::data_update_repo::BAD_REQUEST_PREFIX, e))?;
        let offset = (i_page_ast - 1).saturating_mul(i_limit_ast);
        q = q.limit(i_limit_ast as u32).offset(offset.max(0) as u32);
        return Ok(ReadQueryPlan { query: q, count_query: None, sort_keys: Vec::new(), limit: u32::MAX });
    }

    // Total count is opt-in (`?count=true` / `?with_count=true`).
    let want_count = params_map.get("count").or_else(|| params_map.get("with_count")).map(truthy).unwrap_or(false);
    let count_query = if want_count && q.group_by.is_empty() {
        let mut cq = q.clone();
        cq.projection.clear();
        cq.sort.clear();
        cq.having_exprs.clear();
        cq.aggs.clear();
        cq.limit = None;
        cq.offset = None;
        Some(cq.agg_count_all("cnt"))
    } else { None };

    // Keyset pagination (after the COUNT clone so totals ignore the cursor).
    if let Some(cur) = &after_param {
        let vals = decode_cursor(cur)?.iter().map(json_to_qv).collect::<Vec<_>>();
        let nullable = |key: &str| {
            let own = key.rsplit_once('.').is_none_or(|(t, _)| t.eq_ignore_ascii_case(&table_schema.table));
            let pk = own && table_schema.primary_key.columns.iter().any(|c| bare(c) == bare(key));
            !pk && !(own && table_schema.columns.iter().any(|c| c.name == bare(key) && !c.nullable))
        };
        let ks = keyset_filter(&sort_keys, &vals, dialect, &nullable)?;
        q.filter = Some(match q.filter.take() {
            Some(QF::And(mut fs)) => { fs.push(ks); QF::And(fs) }
            Some(other) => QF::And(vec![other, ks]),
            None => ks,
        });
        i_page_ast = 1;
    }

    // pagination
    let offset_ast = (i_page_ast - 1).saturating_mul(i_limit_ast);
    q = q.limit(i_limit_ast as u32).offset(offset_ast.max(0) as u32);

    Ok(ReadQueryPlan { query: q, count_query, sort_keys, limit: i_limit_ast.max(1) as u32 })
}

// ---------------------------------------------------------------------------
// Executor
// ---------------------------------------------------------------------------

/// Primary-key filter for `GET /<route>/{id}`, typed after the key columns.
///
/// Unlike `?<pk>.eq=`, it does not depend on `get.parameters` (an undeclared
/// filter is ignored there, which would return every row), and the value is
/// taken literally: `0001` stays text on a varchar key and `A,B` is not a list.
/// Composite keys use `~`, as on PUT/DELETE. `Ok(None)` means the id cannot
/// exist (e.g. text on a numeric key).
pub fn pk_read_filter(table_schema: &TableSchema, id_raw: &str) -> Result<Option<QF>, String> {
    let pks = &table_schema.primary_key.columns;
    let values = match pks.len() {
        0 => return Err("No primary key columns defined".to_string()),
        1 => vec![id_raw.to_string()],
        n => validate_pk_path(id_raw, n)?,
    };
    let mut filters = Vec::with_capacity(pks.len());
    for (pk, raw) in pks.iter().zip(&values) {
        let type_data = table_schema.columns.iter().find(|c| c.name == bare(pk)).map(|c| c.type_data.as_str());
        let val = match type_data {
            Some(t) => match dbparam_from_str_and_type(raw, t) {
                DbParam::I64(i) => QV::I64(i),
                DbParam::F64(f) => QV::F64(f),
                DbParam::Bool(b) => QV::Bool(b),
                DbParam::Str(_) if !is_text_type(t) && is_numeric_type(t) => return Ok(None),
                DbParam::Str(s) => QV::Str(s),
                DbParam::Null => return Ok(None),
            },
            None => to_val(raw),
        };
        let col = if pk.contains('.') { pk.clone() } else { format!("{}.{}", table_schema.table, pk) };
        filters.push(QF::Eq(col, val));
    }
    Ok(Some(QF::And(filters)))
}

/// What one caller sees of one `details[]` entry.
#[derive(Debug, Clone, PartialEq)]
pub struct DetailView {
    /// Index into `TableSchema::details`.
    index: usize,
    /// Columns to return; `None` = all.
    columns: Option<Vec<String>>,
    /// Lines to return; `None` = all.
    scope: Option<crate::nocode::row_scope::Scope>,
    /// Lines of the lines.
    below: Vec<DetailView>,
}

/// The `details[]` a caller may see. The parent's rule grants its lines, unless the child route has
/// `GET` rules of its own: then those decide, with their `allowed_fields`. A line shows the same
/// columns as `GET` on its own route (key columns always). A refused detail is left out of the
/// record, not shown empty: an empty array sent back on `PUT` would delete the lines.
pub fn detail_views(state: &AppState, table_schema: &TableSchema, claims: Option<&crate::auth::Claims>) -> Vec<DetailView> {
    views_below(state, table_schema, claims, &mut vec![table_schema.table.clone()])
}

/// `path`: the tables from the document down to `table_schema`, so a table that refers to itself
/// (a tree) is shown one level deep.
fn views_below(
    state: &AppState,
    table_schema: &TableSchema,
    claims: Option<&crate::auth::Claims>,
    path: &mut Vec<String>,
) -> Vec<DetailView> {
    let registry = crate::registry::current();
    let mut views = Vec::new();
    for (index, detail) in table_schema.details.iter().enumerate() {
        if detail.field.is_empty() || detail.target_table.is_empty() || detail.foreign_key_column.is_empty() {
            continue;
        }
        let mut columns = None;
        let mut scope = None;
        let mut below = Vec::new();
        let child = registry
            .schemas
            .get_key_value(&detail.target_table)
            .or_else(|| registry.schemas.iter().find(|(_, s)| s.table.eq_ignore_ascii_case(&detail.target_table)));
        if let Some((child_route, child)) = child {
            if child.get.enable_method {
                columns = projected_columns(child);
            }
            if !state.is_anonymous(child_route, "GET") && crate::auth::has_rule(child_route, "GET") {
                let access = claims.ok_or_else(String::new).and_then(|c| crate::auth::check_read_access(c, child_route));
                match access {
                    Ok(allowed) => columns = crate::auth::intersect_fields(columns, allowed),
                    Err(_) => continue,
                }
            }
            scope = crate::nocode::row_scope::lines_scope(state, child_route, child, claims);
            if !path.contains(&child.table) {
                path.push(child.table.clone());
                below = views_below(state, child, claims, path);
                path.pop();
            }
            if let Some(cols) = &mut columns {
                cols.extend(child.primary_key.columns.iter().cloned());
                cols.extend(below.iter().filter_map(|v| child.details[v.index].parent_key_column.clone()).filter(|c| !c.is_empty()));
                cols.push(detail.foreign_key_column.clone());
                cols.sort();
                cols.dedup();
            }
        }
        views.push(DetailView { index, columns, scope, below });
    }
    views
}

/// Plain column names in `get.columns`; `None` when it selects everything.
fn projected_columns(schema: &TableSchema) -> Option<Vec<String>> {
    if schema.get.columns.is_empty() || schema.get.columns.iter().any(|c| bare(c.trim()) == "*") {
        return None;
    }
    let names = schema.get.columns.iter().map(|c| bare(c.trim()));
    Some(names.filter(|n| schema.columns.iter().any(|c| c.name == *n)).map(str::to_string).collect())
}

/// Text form of a key, to match a line's foreign key with its parent's key.
fn key_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

async fn embed_details(
    state: &AppState,
    route: &str,
    table_schema: &TableSchema,
    views: &[DetailView],
    rows: &mut [Value],
) -> Result<(), String> {
    for view in views {
        let Some(detail) = table_schema.details.get(view.index) else { continue };
        let parent_key = detail.parent_key_column.as_deref().filter(|s| !s.is_empty()).unwrap_or("id");
        let child = crate::registry::schema_of_table(&detail.target_table);
        // Typed after the line's own column: PostgreSQL compares no text with a number, and
        // "0001" must stay text.
        let fk_type = child
            .as_ref()
            .and_then(|s| s.columns.iter().find(|c| c.name == detail.foreign_key_column))
            .map_or("", |c| c.type_data.as_str());
        let mut seen = std::collections::HashSet::new();
        let ids: Vec<QV> = rows
            .iter()
            .filter_map(|r| r.get(parent_key))
            .filter(|v| !v.is_null() && seen.insert(key_text(v)))
            .map(|v| match dbparam_from_value_and_type(v, fk_type) {
                DbParam::I64(i) => QV::I64(i),
                DbParam::F64(f) => QV::F64(f),
                DbParam::Bool(b) => QV::Bool(b),
                DbParam::Str(s) => QV::Str(s),
                DbParam::Null => QV::Null,
            })
            .collect();
        if ids.is_empty() {
            continue;
        }
        let mut lines = Vec::new();
        // SQL Server takes 2100 parameters.
        for ids in ids.chunks(1000) {
        let mut filter = QF::In(detail.foreign_key_column.clone(), ids.to_vec());
        if child.as_ref().is_some_and(|s| s.columns.iter().any(|c| c.name == "deleted_at")) {
            filter = QF::And(vec![filter, QF::IsNull("deleted_at".to_string())]);
        }
        let mut query = QQ::from(child.as_ref().map_or_else(|| detail.target_table.clone(), |s| s.table.clone()))
            .select(view.columns.clone().unwrap_or_else(|| vec!["*".to_string()]))
            .r#where(filter);
        if let (Some(scope), Some(child)) = (&view.scope, &child) {
            scope.restrict(child, &mut query);
        }
        // Without an order PostgreSQL returns updated lines last.
        for col in child.as_ref().map(|s| s.primary_key.columns.as_slice()).unwrap_or_default() {
            query = query.order_by(col.clone(), true);
        }
        lines.extend(state.store.query(&query).await.map_err(|e| {
            log_output("ERROR", "DATA READ DETAILS", route, format!("{}: {}. Query: {:?}", detail.field, e, query), true);
            format!("Error executing database query on {}.{}: {}", route, detail.field, e)
        })?);
        }
        if let Some(child) = child.as_ref().filter(|_| !view.below.is_empty() && !lines.is_empty()) {
            Box::pin(embed_details(state, route, child, &view.below, &mut lines)).await?;
        }
        let mut groups: std::collections::HashMap<String, Vec<Value>> = std::collections::HashMap::new();
        for line in lines {
            if let Some(fk) = line.get(&detail.foreign_key_column).map(key_text) {
                groups.entry(fk).or_default().push(line);
            }
        }
        for row in rows.iter_mut().filter_map(Value::as_object_mut) {
            if let Some(key) = row.get(parent_key).map(key_text) {
                let lines = groups.get(&key).cloned().unwrap_or_default();
                row.insert(detail.field.clone(), Value::Array(lines));
            }
        }
    }
    Ok(())
}

/// Returns `(rows, total, next_cursor)`. `pk_filter` (see [`pk_read_filter`])
/// narrows the read to one record. `next_cursor` is `Some` when the page
/// is full and the last row carries all active sort-key values.
#[allow(clippy::collapsible_if)]
#[allow(clippy::too_many_arguments)]
pub async fn fetch_dynamic_data(
    state: &AppState,
    route: &str,
    table_schema: &Arc<TableSchema>,
    params_map: &serde_json::Map<String, Value>,
    pk_filter: Option<QF>,
    details: &[DetailView],
    scope: Option<&crate::nocode::row_scope::Scope>,
    claims: Option<&crate::auth::Claims>,
) -> Result<(Vec<Value>, usize, Option<String>), String> {
    let mut plan = build_read_query(table_schema, params_map, state.db_type.as_str())?;
    plan.query.with = crate::nocode::report::source(table_schema, params_map, claims, state.db_type.as_str())?;
    if let Some(count) = &mut plan.count_query {
        count.with = plan.query.with.clone();
    }
    if let Some(scope) = scope {
        scope.restrict(table_schema, &mut plan.query);
        if let Some(count) = &mut plan.count_query {
            scope.restrict(table_schema, count);
        }
    }
    let mut q = plan.query;
    let by_id = pk_filter.is_some();
    if let Some(pk) = pk_filter {
        q.filter = Some(match q.filter.take() {
            Some(f) => QF::And(vec![pk, f]),
            None => pk,
        });
    }

    // log query
    log_output_lazy("DEBUG", "DATA READ", route, || format!("Query: {:?}", q), true);

    let rows = match state.store.query(&q).await {
        Ok(rs) => rs,
        Err(e) => {
            log_output("ERROR", "DATA READ", route, format!("{}. Query: {:?}", e, q), true);
            return Err(format!("Error executing database query on {}: {}", route, e));
        }
    };

    let next_cursor = if !by_id && rows.len() as u32 >= plan.limit {
        rows.last().and_then(|r| next_cursor_from_row(r, &plan.sort_keys))
    } else { None };

    let mut enriched_rows = rows;
    if !crate::nocode::report::is_requested(params_map) {
        embed_details(state, route, table_schema, details, &mut enriched_rows).await?;
    }

    let total = match plan.count_query {
        Some(cq) => match state.store.query(&cq).await {
            Ok(crows) => crows
                .first()
                .and_then(|r| r.get("cnt"))
                .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok())))
                .unwrap_or(0)
                .max(0) as usize,
            Err(e) => {
                log_output("ERROR", "DATA READ COUNT", route, format!("count failed: {}", e), false);
                enriched_rows.len()
            }
        },
        None => enriched_rows.len(),
    };

    Ok((enriched_rows, total, next_cursor))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Column, Index, PrimaryKey};
    use serde_json::json;

    #[allow(clippy::field_reassign_with_default)]
    fn schema(params: &[&str], columns: &[&str]) -> TableSchema {
        let mut t = TableSchema::default();
        t.table = "orders".into();
        t.primary_key = PrimaryKey { columns: vec!["id".into()] };
        t.get.columns = columns.iter().map(|s| s.to_string()).collect();
        t.get.parameters = params.iter().map(|s| s.to_string()).collect();
        t.columns = vec![
            Column { name: "id".into(), type_data: "integer".into(), ..Default::default() },
            Column { name: "code".into(), type_data: "varchar(50)".into(), ..Default::default() },
            Column { name: "qty".into(), type_data: "int".into(), ..Default::default() },
            Column { name: "created_at".into(), type_data: "datetime".into(), ..Default::default() },
        ];
        t.indexes = vec![Index { name: "ix".into(), columns: vec!["code".into(), "qty".into(), "created_at".into()], unique: false }];
        t
    }

    fn params(pairs: &[(&str, Value)]) -> serde_json::Map<String, Value> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.clone())).collect()
    }

    fn leaf(key: &str, val: &str) -> QF {
        let (col, op, _) = parse_param_key(key, "orders", "postgres", false).unwrap();
        build_leaf_filter(col.expr, &op, val, Kind::Guess).unwrap()
    }

    // --- GET /<route>/{id} ---

    #[test]
    fn pk_read_filter_is_typed_and_literal() {
        let one = |t: &TableSchema, id: &str| match pk_read_filter(t, id).unwrap() {
            Some(QF::And(mut f)) if f.len() == 1 => f.pop(),
            None => None,
            f => panic!("{:?}", f),
        };
        let mut t = schema(&[], &["id"]);
        assert!(matches!(one(&t, "7"), Some(QF::Eq(c, QV::I64(7))) if c == "orders.id"));
        assert!(one(&t, "abc").is_none(), "text can never match a numeric key");
        t.columns[0].type_data = "varchar(40)".into();
        for id in ["0001", "A,B", "ZZ/2026/0001", "a~b", "true"] {
            assert!(matches!(one(&t, id), Some(QF::Eq(_, QV::Str(s))) if s == id), "{}", id);
        }
        t.primary_key.columns = vec!["code".into(), "qty".into()];
        assert!(matches!(pk_read_filter(&t, "x~3").unwrap(), Some(QF::And(f)) if f.len() == 2));
        assert!(pk_read_filter(&t, "x").is_err());
        t.primary_key.columns.clear();
        assert!(pk_read_filter(&t, "1").is_err(), "no key must never read the whole table");
    }

    // --- operator parsing ---

    #[test]
    fn op_ne_and_neq() {
        assert!(matches!(leaf("qty.ne", "5"), QF::Ne(c, QV::I64(5)) if c == "orders.qty"));
        assert!(matches!(leaf("qty.neq", "5"), QF::Ne(_, QV::I64(5))));
    }

    #[test]
    fn op_in_and_nin() {
        match leaf("qty.in", "1,2,3") { QF::In(_, v) => assert_eq!(v.len(), 3), f => panic!("{:?}", f) }
        match leaf("qty.in", "[1,\"a\"]") { QF::In(_, v) => assert_eq!(v.len(), 2), f => panic!("{:?}", f) }
        match leaf("qty.nin", "1,2") { QF::NotIn(_, v) => assert_eq!(v.len(), 2), f => panic!("{:?}", f) }
    }

    #[test]
    fn op_null_variants() {
        assert!(matches!(leaf("code.notnull", "true"), QF::IsNotNull(_)));
        assert!(matches!(leaf("code.isnotnull", ""), QF::IsNotNull(_)));
        assert!(matches!(leaf("code.isnull", ""), QF::IsNull(_)));
        assert!(matches!(leaf("code.is", "NOT NULL"), QF::IsNotNull(_)));
    }

    #[test]
    fn op_like_family() {
        assert!(matches!(leaf("code.like", "ab"), QF::ILike(_, p) if p == "%ab%"));
        assert!(matches!(leaf("code.ilike", "ab"), QF::ILike(_, p) if p == "%ab%"));
        assert!(matches!(leaf("code.nlike", "ab"), QF::NotLike(_, p) if p == "%ab%"));
        assert!(matches!(leaf("code.notlike", "ab"), QF::NotLike(_, p) if p == "%ab%"));
    }

    #[test]
    fn op_startswith_endswith_contains_escape() {
        assert!(matches!(leaf("code.startswith", "a%b"), QF::Like(_, p) if p == "a\\%b%"));
        assert!(matches!(leaf("code.endswith", "a_b"), QF::Like(_, p) if p == "%a\\_b"));
        assert!(matches!(leaf("code.contains", "a\\b"), QF::Like(_, p) if p == "%a\\\\b%"));
    }

    #[test]
    fn escape_like_escapes_all_metachars() {
        assert_eq!(escape_like("100%_x\\"), "100\\%\\_x\\\\");
        assert_eq!(escape_like("plain"), "plain");
    }

    #[test]
    fn strict_parse_rejects_unknown_operator() {
        assert!(parse_param_key("qty.foo", "orders", "postgres", true).is_err());
        assert!(parse_param_key("qty.gte", "orders", "postgres", true).is_ok());
        assert!(parse_param_key("qty; drop", "orders", "postgres", true).is_err());
    }

    // --- search ---

    #[test]
    fn search_skips_integer_columns_for_text_term() {
        let t = schema(&[], &["id", "code"]);
        let f = build_search_filter(&t, "abc").unwrap();
        match f {
            QF::Or(fs) => {
                assert_eq!(fs.len(), 1);
                assert!(matches!(&fs[0], QF::ILike(c, _) if c == "orders.code"));
            }
            f => panic!("{:?}", f),
        }
    }

    #[test]
    fn search_adds_eq_on_numeric_columns_for_numeric_term() {
        let t = schema(&[], &["id", "code"]);
        let f = build_search_filter(&t, "42").unwrap();
        match f {
            QF::Or(fs) => {
                assert_eq!(fs.len(), 3, "id eq, code ilike, qty eq");
                assert!(fs.iter().any(|f| matches!(f, QF::Eq(c, QV::I64(42)) if c == "orders.id")));
                assert!(!fs.iter().any(|f| matches!(f, QF::ILike(c, _) if c == "orders.id")));
            }
            f => panic!("{:?}", f),
        }
    }

    // --- fields ---

    #[test]
    fn fields_intersection_keeps_pk_and_drops_unknown() {
        let t = schema(&[], &["orders.id", "orders.code", "orders.qty AS quantity", "orders.created_at"]);
        let cols = select_fields(&t, "quantity,bogus,code");
        assert_eq!(cols, vec!["orders.id", "orders.code", "orders.qty AS quantity"]);
    }

    #[test]
    fn fields_empty_intersection_falls_back_to_configured() {
        let t = schema(&[], &["orders.id", "orders.code"]);
        assert_eq!(select_fields(&t, "nope"), t.get.columns);
    }

    #[test]
    fn fields_adds_pk_when_not_configured() {
        let t = schema(&[], &["orders.code", "orders.qty"]);
        assert_eq!(select_fields(&t, "code"), vec!["orders.code", "orders.id"]);
    }

    // --- reserved params without declaration ---

    #[test]
    fn reserved_params_work_without_declaration() {
        let t = schema(&[], &["orders.id", "orders.code"]);
        let p = params(&[("page", json!("3")), ("limit", json!("10")), ("sort", json!("-code")), ("search", json!("x"))]);
        let plan = build_read_query(&t, &p, "postgres").unwrap();
        assert_eq!(plan.query.limit, Some(10));
        assert_eq!(plan.query.offset, Some(20));
        let order: Vec<(&str, bool)> = plan.query.sort.iter().map(|s| (s.field.as_str(), s.asc)).collect();
        assert_eq!(order, [("code", false), ("orders.id", true)], "the key makes the order complete");
        assert!(matches!(&plan.query.filter, Some(QF::And(fs)) if fs.len() == 2));
    }

    #[test]
    fn undeclared_filter_param_is_ignored() {
        let t = schema(&["code.eq"], &["orders.id", "orders.code"]);
        let p = params(&[("qty.gt", json!("1")), ("code.eq", json!("A"))]);
        let plan = build_read_query(&t, &p, "postgres").unwrap();
        match plan.query.filter.unwrap() {
            QF::And(fs) => {
                assert_eq!(fs.len(), 2); // code eq + deleted_at is null
                assert!(matches!(&fs[0], QF::Eq(c, QV::Str(s)) if c == "orders.code" && s == "A"));
            }
            f => panic!("{:?}", f),
        }
    }

    #[test]
    fn undeclared_filter_keys_are_listed() {
        let t = schema(&["*code.eq", "orders.qty.gt", "code.like|qty.like", "meta->*.eq", "limit"], &["orders.id"]);
        let keys = |ks: &[&str]| {
            let p: Vec<(&str, Value)> = ks.iter().map(|k| (*k, json!("1"))).collect();
            undeclared_filter_keys(&t, &params(&p))
        };
        assert!(keys(&["code.eq", "orders.qty.gt", "code.like|qty.like", "meta->a.b.eq"]).is_empty());
        assert!(keys(&["limit", "count", "fields", "filter", "after", "paramjoin1.eq", "_", "t"]).is_empty());
        for k in ["qty.gt", "code.like", "ghost.eq", "code.equals", "code", "meta->a.gt", "meta->*.eq", "metadata->a.eq"] {
            assert_eq!(keys(&[k]), vec![k.to_string()]);
        }
    }

    #[test]
    fn unreadable_columns_cannot_be_used() {
        let t: TableSchema = serde_json::from_value(json!({
            "table": "orders", "primary_key": { "columns": ["id"] },
            "columns": [{ "name": "id" }, { "name": "code", "type_data": "varchar(9)" }, { "name": "cost", "type_data": "varchar(9)" }],
            "search_columns": ["code", "cost"]
        }))
        .unwrap();
        let allowed = vec!["code".to_string()];
        let used = |p: Value| hidden_columns_used(&t, p.as_object().unwrap(), Some(&allowed));
        assert!(used(json!({ "id.eq": 1, "code.eq": "a", "sort": "-code", "other.cost.eq": 1, "limit": 5 })).is_empty());
        for p in [
            json!({ "cost.gt": 1 }), json!({ "orders.cost.gt": 1 }), json!({ "code.eq|cost.eq": 1 }), json!({ "sort": "code,-cost" }),
            json!({ "cost->a.eq": 1 }), json!({ "filter": { "or": [{ "code.eq": 1 }, { "and": [{ "cost.eq": 1 }] }] } }), json!({ "filter": "{\"cost.eq\":1}" }),
        ] {
            assert_eq!(used(p.clone()), ["cost"], "{p}");
        }
        assert!(hidden_columns_used(&t, json!({ "cost.gt": 1 }).as_object().unwrap(), None).is_empty());
        assert_eq!(searchable_for(&t, Some(&allowed)).unwrap().search_columns, ["code"]);
        assert!(searchable_for(&t, None).is_none());
    }

    // --- filter JSON ---

    #[test]
    fn filter_json_nested_groups() {
        let t = schema(&["code.eq", "qty.gt"], &["orders.id"]);
        let v = json!({"or":[{"code.eq":"open"},{"and":[{"qty.gt":5},{"code.like":"a%"}]}]});
        let (f, _) = parse_filter_json(&t, "postgres", &v).unwrap();
        match f.unwrap() {
            QF::Or(fs) => {
                assert_eq!(fs.len(), 2);
                assert!(matches!(&fs[0], QF::Eq(_, QV::Str(s)) if s == "open"));
                assert!(matches!(&fs[1], QF::And(inner) if inner.len() == 2));
            }
            f => panic!("{:?}", f),
        }
    }

    #[test]
    fn filter_json_accepts_string_encoded_and_rejects_undeclared_column() {
        let t = schema(&["code.eq"], &["orders.id"]);
        let ok = json!("{\"code.ne\":\"x\"}");
        assert!(parse_filter_json(&t, "postgres", &ok).unwrap().0.is_some());
        let bad = json!({"qty.gt": 1});
        let err = parse_filter_json(&t, "postgres", &bad).unwrap_err();
        assert!(err.contains("not allowed"), "{}", err);
        let bad_op = json!({"code.foo": 1});
        assert!(parse_filter_json(&t, "postgres", &bad_op).is_err());
    }

    #[test]
    fn filter_json_rejects_excessive_depth_and_leaves() {
        let t = schema(&["qty.gt"], &["orders.id"]);
        let mut v = json!({"qty.gt": 1});
        for _ in 0..6 { v = json!({"and": [v]}); }
        assert!(parse_filter_json(&t, "postgres", &v).unwrap_err().contains("depth"));
        let many: Vec<Value> = (0..51).map(|i| json!({"qty.gt": i})).collect();
        assert!(parse_filter_json(&t, "postgres", &json!({"or": many})).unwrap_err().contains("conditions"));
    }

    #[test]
    fn filter_json_null_value_maps_to_is_null() {
        let t = schema(&["code.eq"], &["orders.id"]);
        let (f, _) = parse_filter_json(&t, "postgres", &json!({"code.eq": null})).unwrap();
        assert!(matches!(f, Some(QF::IsNull(_))));
    }

    // --- cursor ---

    #[test]
    fn cursor_round_trip() {
        let vals = vec![json!("2024-01-01"), json!(42)];
        let c = encode_cursor(&vals);
        assert_eq!(decode_cursor(&c).unwrap(), vals);
        assert!(decode_cursor("!!notb64").is_err());
    }

    #[test]
    fn keyset_single_column() {
        let f = keyset_filter(&[("orders.id".into(), true)], &[QV::I64(10)], "sqlite", &|_| false).unwrap();
        assert!(matches!(f, QF::Gt(c, QV::I64(10)) if c == "orders.id"));
        let f = keyset_filter(&[("orders.id".into(), false)], &[QV::I64(10)], "sqlite", &|_| false).unwrap();
        assert!(matches!(f, QF::Lt(_, _)));
        assert!(keyset_filter(&[("a".into(), true)], &[], "sqlite", &|_| false).is_err());
    }

    #[test]
    fn keyset_two_columns_row_expansion() {
        let f = keyset_filter(
            &[("orders.created_at".into(), false), ("orders.id".into(), true)],
            &[QV::Str("2024".into()), QV::I64(7)],
            "sqlite",
            &|_| false,
        ).unwrap();
        match f {
            QF::Or(ors) => {
                assert_eq!(ors.len(), 2);
                assert!(matches!(&ors[0], QF::Lt(c, _) if c == "orders.created_at"));
                match &ors[1] {
                    QF::And(ands) => {
                        assert!(matches!(&ands[0], QF::Eq(c, _) if c == "orders.created_at"));
                        assert!(matches!(&ands[1], QF::Gt(c, QV::I64(7)) if c == "orders.id"));
                    }
                    f => panic!("{:?}", f),
                }
            }
            f => panic!("{:?}", f),
        }
    }

    #[test]
    fn keyset_passes_nulls_as_the_database_sorts_them() {
        let keys = [("t.d".to_string(), true), ("t.id".to_string(), true)];
        let f = |dialect: &str, v: QV| format!("{:?}", keyset_filter(&keys, &[v, QV::I64(1)], dialect, &|k| k == "t.d").unwrap());
        // PostgreSQL: NULL comes last, so it follows every value and only the key follows it.
        assert!(f("postgres", QV::I64(5)).contains(r#"Or([Gt("t.d", I64(5)), IsNull("t.d")])"#));
        assert_eq!(f("postgres", QV::Null), r#"And([IsNull("t.d"), Gt("t.id", I64(1))])"#);
        // The others: NULL comes first.
        assert!(!f("mysql", QV::I64(5)).contains("IsNull"));
        assert!(f("mysql", QV::Null).starts_with(r#"Or([IsNotNull("t.d"), And([IsNull("t.d")"#));
    }

    #[test]
    fn values_are_bound_after_the_type_of_their_column() {
        let t = schema(&["code.eq", "qty.eq", "created_at.gte"], &["orders.id"]);
        let first = |k: &str, v: &str| match build_read_query(&t, &params(&[(k, json!(v))]), "postgres").unwrap().query.filter {
            Some(QF::And(mut fs)) => format!("{:?}", fs.remove(0)),
            f => panic!("{:?}", f),
        };
        assert_eq!(first("code.eq", "0012"), r#"Eq("orders.code", Str("0012"))"#);
        assert_eq!(first("code.eq", "true"), r#"Eq("orders.code", Str("true"))"#);
        assert_eq!(first("code.eq", "A, B"), r#"In("orders.code", [Str("A"), Str("B"), Str("A, B")])"#);
        assert_eq!(first("qty.eq", "0012"), r#"Eq("orders.qty", I64(12))"#);
        assert_eq!(first("qty.eq", "1,2"), r#"In("orders.qty", [I64(1), I64(2)])"#);
        assert_eq!(first("created_at.gte", "2026"), r#"Gte("orders.created_at", Str("2026"))"#);
    }

    #[test]
    fn after_param_adds_keyset_and_ignores_page() {
        let t = schema(&[], &["orders.id", "orders.code"]);
        let cur = encode_cursor(&[json!(5)]);
        let p = params(&[("after", json!(cur)), ("page", json!("9")), ("limit", json!("2"))]);
        let plan = build_read_query(&t, &p, "postgres").unwrap();
        assert_eq!(plan.query.offset, Some(0));
        assert_eq!(plan.sort_keys, vec![("orders.id".to_string(), true)]);
        assert_eq!(plan.query.sort.len(), 1, "PK order materialised when cursor used");
        match plan.query.filter.unwrap() {
            QF::And(fs) => assert!(fs.iter().any(|f| matches!(f, QF::Gt(c, QV::I64(5)) if c == "orders.id"))),
            f => panic!("{:?}", f),
        }
        let row = json!({"id": 9, "code": "x"});
        assert_eq!(next_cursor_from_row(&row, &plan.sort_keys), Some(encode_cursor(&[json!(9)])));
    }

    // --- JSON path ---

    #[test]
    fn json_path_compiles_per_dialect() {
        assert_eq!(json_path_expr("postgres", "orders.meta", "key"), "orders.meta->>'key'");
        assert_eq!(json_path_expr("postgres", "orders.meta", "a.b"), "orders.meta #>> '{a,b}'");
        assert_eq!(json_path_expr("mysql", "orders.meta", "a.b"), "JSON_UNQUOTE(JSON_EXTRACT(orders.meta,'$.a.b'))");
        assert_eq!(json_path_expr("sqlite", "orders.meta", "k"), "json_extract(orders.meta,'$.k')");
        assert_eq!(json_path_expr("mssql", "orders.meta", "k"), "JSON_VALUE(orders.meta,'$.k')");
    }

    #[test]
    fn json_path_param_allow_listed_with_wildcard() {
        let t = schema(&["meta->*.eq"], &["orders.id"]);
        let p = params(&[("meta->color.eq", json!("red")), ("meta->x.gt", json!("1"))]);
        let plan = build_read_query(&t, &p, "mysql").unwrap();
        match plan.query.filter.unwrap() {
            QF::And(fs) => {
                assert_eq!(fs.len(), 2, "only `.eq` on meta accepted + deleted_at");
                assert!(matches!(&fs[0], QF::Eq(c, QV::Str(s)) if c == "JSON_UNQUOTE(JSON_EXTRACT(orders.meta,'$.color'))" && s == "red"));
            }
            f => panic!("{:?}", f),
        }
        assert!(parse_param_key("meta->a;b.eq", "orders", "mysql", true).is_err());
        // filter JSON honours the wildcard declaration too
        let (f, _) = parse_filter_json(&t, "postgres", &json!({"meta->size.gte": 3})).unwrap();
        assert!(matches!(f, Some(QF::Gte(c, QV::I64(3))) if c == "orders.meta->>'size'"));
        assert!(parse_filter_json(&t, "postgres", &json!({"other->k.eq": 1})).is_err());
    }
}

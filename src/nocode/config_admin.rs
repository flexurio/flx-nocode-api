//! Reading and changing the configuration through the API: `/admin/config`.
//!
//! A change is a set of documents. It is checked as a whole in a copy of the directory, written,
//! put into service by the normal reload and recorded in `flx_config_history` with the texts before
//! and after. Any failure leaves the files and the running configuration as they were.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use actix_web::http::StatusCode;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::config::CONFIG_LOCATION;
use crate::database::state::AppState;
use crate::error::ApiError;
use crate::model::{Column, PrimaryKey, TableSchema};
use crate::storage::ast::{Filter, Query, Val};

pub const TABLE: &str = "flx_config_history";

pub fn table_schema() -> TableSchema {
    let col = |name: &str, type_data: &str, nullable: bool| Column { name: name.into(), type_data: type_data.into(), nullable, ..Default::default() };
    TableSchema {
        table: TABLE.into(),
        primary_key: PrimaryKey { columns: vec!["id".into()] },
        columns: vec![
            Column { auto_increment: true, ..col("id", "bigint", false) },
            col("actor_id", "varchar(190)", true),
            col("note", "varchar(500)", true),
            // names, comma-separated, for the list
            col("documents", "text", false),
            // {"<document>": {"before": text|null, "after": text|null}}
            col("changes", "longtext", false),
            col("created_at", "varchar(40)", false),
        ],
        auto_generate: true,
        ..Default::default()
    }
}

/// Text of each document; `None` = the file does not exist.
type Documents = BTreeMap<String, Option<String>>;

fn api(status: StatusCode, code: &'static str, message: impl Into<String>) -> ApiError {
    ApiError { status, code, message: message.into(), detail: None }
}

fn invalid(message: impl Into<String>) -> ApiError {
    api(StatusCode::BAD_REQUEST, "validation_failed", message)
}

fn failed(what: &str, e: impl std::fmt::Display) -> ApiError {
    ApiError { status: StatusCode::INTERNAL_SERVER_ERROR, code: "internal", message: what.to_string(), detail: Some(e.to_string()) }
}

/// File of a document below the configuration directory. Nothing else can be named.
fn file_of(document: &str) -> Option<String> {
    let safe = |s: &str| !s.is_empty() && s.len() <= 120 && s.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'));
    match document.split_once('/') {
        None if matches!(document, "routes" | "rules" | "schedules") => Some(format!("{}.json", document)),
        Some(("entity", name)) if safe(name) => Some(format!("entity/{}.json", name)),
        Some(("email", name)) if safe(name) => Some(format!("email/{}.html", name)),
        _ => None,
    }
}

fn is_text(document: &str) -> bool {
    document.starts_with("email/")
}

fn read_file(dir: &Path, document: &str) -> Result<Option<String>, ApiError> {
    let file = file_of(document).ok_or_else(|| api(StatusCode::NOT_FOUND, "not_found", format!("'{}' is not a configuration document", document)))?;
    match std::fs::read_to_string(dir.join(file)) {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(failed("Error reading the configuration", e)),
    }
}

/// Replace, or remove, the files. Each one changes at once: it is written beside its place first.
fn write_files(dir: &Path, documents: &Documents) -> std::io::Result<()> {
    for (document, text) in documents {
        let Some(file) = file_of(document) else { continue };
        let path = dir.join(file);
        match text {
            Some(text) => {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let draft = path.with_extension("tmp");
                std::fs::write(&draft, text)?;
                std::fs::rename(&draft, &path)?;
            }
            None => match std::fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                _ => {}
            },
        }
    }
    Ok(())
}

fn names_in(dir: &Path) -> Vec<String> {
    let mut out: Vec<String> = ["routes", "rules", "schedules"].iter().filter(|d| dir.join(format!("{}.json", d)).is_file()).map(|d| d.to_string()).collect();
    for (folder, ending) in [("entity", ".json"), ("email", ".html")] {
        let files = std::fs::read_dir(dir.join(folder)).into_iter().flatten().flatten();
        let mut found: Vec<String> = files.filter_map(|f| Some(format!("{}/{}", folder, f.file_name().to_str()?.strip_suffix(ending)?))).filter(|d| file_of(d).is_some()).collect();
        found.sort();
        out.extend(found);
    }
    out
}

/// A private copy of the configuration that is removed again.
struct Draft(PathBuf);

impl Draft {
    fn new(dir: &Path) -> std::io::Result<Draft> {
        let draft = Draft(std::env::temp_dir().join(format!("flx-config-{}", crate::auth::new_jti())));
        std::fs::create_dir_all(&draft.0)?;
        for name in names_in(dir) {
            if let Some(file) = file_of(&name) {
                let to = draft.0.join(&file);
                if let Some(parent) = to.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::copy(dir.join(&file), to)?;
            }
        }
        Ok(draft)
    }
}

impl Drop for Draft {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// ── Reading ───────────────────────────────────────────────────────────────────

pub async fn overview(state: &AppState) -> Result<Value, ApiError> {
    Ok(json!({ "documents": names_in(Path::new(CONFIG_LOCATION.as_str())), "last_change": last_change(state).await?, "writable": writable() }))
}

pub fn document(name: &str) -> Result<Value, ApiError> {
    let text = read_file(Path::new(CONFIG_LOCATION.as_str()), name)?.ok_or_else(|| api(StatusCode::NOT_FOUND, "not_found", format!("'{}' does not exist", name)))?;
    Ok(as_value(name, &text))
}

/// JSON documents as JSON, templates and unreadable files as text.
fn as_value(document: &str, text: &str) -> Value {
    let parsed = if is_text(document) { None } else { serde_json::from_str(text).ok() };
    parsed.unwrap_or_else(|| Value::String(text.to_string()))
}

async fn last_change(state: &AppState) -> Result<i64, ApiError> {
    let q = Query::from(TABLE).select(["id"]).order_by("id", false).limit(1);
    let rows = state.store.query(&q).await.map_err(|e| failed("Error reading the history", e))?;
    Ok(rows.first().and_then(|r| r["id"].as_i64()).unwrap_or(0))
}

/// Changes, newest first, and the `after` of the next page.
pub async fn history(state: &AppState, after: Option<i64>, limit: i64) -> Result<(Vec<Value>, Option<i64>), ApiError> {
    let limit = limit.clamp(1, 200);
    let mut q = Query::from(TABLE).select(["id", "actor_id", "note", "documents", "created_at"]).order_by("id", false).limit(limit as u32);
    if let Some(after) = after {
        q = q.r#where(Filter::Lt("id".into(), Val::I64(after)));
    }
    let rows = state.store.query(&q).await.map_err(|e| failed("Error reading the history", e))?;
    let next = if rows.len() as i64 == limit { rows.last().and_then(|r| r["id"].as_i64()) } else { None };
    Ok((rows, next))
}

pub async fn change(state: &AppState, id: i64) -> Result<Value, ApiError> {
    let q = Query::from(TABLE).select(["*"]).r#where(Filter::Eq("id".into(), Val::I64(id))).limit(1);
    let mut row = state.store.query(&q).await.map_err(|e| failed("Error reading the history", e))?.into_iter().next().ok_or_else(|| api(StatusCode::NOT_FOUND, "not_found", "No such change"))?;
    let changes: Map<String, Value> = row["changes"].as_str().and_then(|t| serde_json::from_str(t).ok()).unwrap_or_default();
    let shown = changes.into_iter().map(|(name, pair)| {
        let side = |key: &str| pair[key].as_str().map_or(Value::Null, |t| as_value(&name, t));
        let value = json!({ "before": side("before"), "after": side("after") });
        (name, value)
    });
    row["changes"] = Value::Object(shown.collect());
    Ok(row)
}

// ── Changing ──────────────────────────────────────────────────────────────────

/// Whoever writes the configuration can run any SQL (`sql` actions, reports), so an administrator
/// of the application gets that power only where the operator says so.
fn writable() -> bool {
    std::env::var("CONFIG_API_WRITE").is_ok_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeSet {
    /// Document → new content, or `null` to remove it.
    pub changes: Map<String, Value>,
    #[serde(default)]
    pub note: Option<String>,
    /// `last_change` the author started from: refuse if somebody changed something since.
    #[serde(default)]
    pub base: Option<i64>,
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rollback {
    /// Return to the state right after this change; `0` = before the first one.
    pub to: i64,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub dry_run: bool,
}

static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub async fn apply(state: &AppState, set: ChangeSet, actor: &str) -> Result<Value, ApiError> {
    let mut after = Documents::new();
    for (name, content) in set.changes {
        if file_of(&name).is_none() {
            return Err(invalid(format!("'{}' is not a configuration document (routes, rules, schedules, entity/<route>, email/<name>)", name)));
        }
        let text = match content {
            Value::Null if matches!(name.as_str(), "routes" | "rules") => return Err(invalid(format!("'{}' cannot be removed", name))),
            Value::Null => None,
            Value::String(html) if is_text(&name) => Some(html),
            other if !is_text(&name) && (other.is_object() || (name == "schedules" && other.is_array())) => Some(pretty(&other)),
            _ => return Err(invalid(format!("'{}' must be {}", name, if is_text(&name) { "a text" } else { "a JSON object" }))),
        };
        after.insert(name, text);
    }
    let _guard = ONE_AT_A_TIME.lock().await;
    list_routes(&mut after)?;
    save(state, after, set.note, set.base, set.dry_run, actor).await
}

pub async fn rollback(state: &AppState, to: Rollback, actor: &str) -> Result<Value, ApiError> {
    let _guard = ONE_AT_A_TIME.lock().await;
    let newer = Query::from(TABLE).select(["id", "changes"]).r#where(Filter::Gt("id".into(), Val::I64(to.to))).order_by("id", false);
    let rows = state.store.query(&newer).await.map_err(|e| failed("Error reading the history", e))?;
    if rows.is_empty() {
        return Err(api(StatusCode::NOT_FOUND, "not_found", format!("Nothing was changed after change {}", to.to)));
    }
    // Newest to oldest: the oldest `before` wins.
    let mut after = Documents::new();
    for row in &rows {
        let changes: Map<String, Value> = row["changes"].as_str().and_then(|t| serde_json::from_str(t).ok()).unwrap_or_default();
        after.extend(changes.into_iter().map(|(name, pair)| (name, pair["before"].as_str().map(str::to_string))));
    }
    save(state, after, to.note.or_else(|| Some(format!("rollback to {}", to.to))), None, to.dry_run, actor).await
}

fn pretty(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_default() + "\n"
}

/// A new entity is added to `routes.json`, a removed one taken out, unless the change brings its
/// own `routes`.
fn list_routes(after: &mut Documents) -> Result<(), ApiError> {
    if after.contains_key("routes") {
        return Ok(());
    }
    let text = read_file(Path::new(CONFIG_LOCATION.as_str()), "routes")?.unwrap_or_default();
    let mut routes: Value = serde_json::from_str(&text).map_err(|e| failed("routes.json cannot be read", e))?;
    let Some(list) = routes["routes"].as_array_mut() else { return Ok(()) };
    let old = list.clone();
    for (name, content) in after.iter() {
        let Some(route) = name.strip_prefix("entity/") else { continue };
        match content {
            None => list.retain(|r| r != route),
            Some(_) if !list.iter().any(|r| r == route) => list.push(route.into()),
            Some(_) => {}
        }
    }
    if *list != old {
        after.insert("routes".into(), Some(pretty(&routes)));
    }
    Ok(())
}

async fn save(state: &AppState, after: Documents, note: Option<String>, base: Option<i64>, dry_run: bool, actor: &str) -> Result<Value, ApiError> {
    if !writable() && !dry_run {
        return Err(api(StatusCode::FORBIDDEN, "forbidden", "The configuration is read-only here (CONFIG_API_WRITE)"));
    }
    if let Some(base) = base {
        let last = last_change(state).await?;
        if base != last {
            return Err(api(StatusCode::CONFLICT, "version_conflict", format!("The configuration is at change {}, the request started from {}", last, base)));
        }
    }
    let dir = Path::new(CONFIG_LOCATION.as_str());
    let mut before = Documents::new();
    for name in after.keys() {
        before.insert(name.clone(), read_file(dir, name)?);
    }
    let after: Documents = after.into_iter().filter(|(name, text)| before.get(name) != Some(text)).collect();
    before.retain(|name, _| after.contains_key(name));
    if after.is_empty() {
        return Err(invalid("Nothing would change"));
    }

    // The whole result has to be valid before a file is touched.
    let warnings = {
        let draft = Draft::new(dir).map_err(|e| failed("Error preparing the check", e))?;
        write_files(&draft.0, &after).map_err(|e| failed("Error preparing the check", e))?;
        let path = draft.0.to_string_lossy().into_owned();
        let loaded = crate::config::load_config_from(&path, state.db_type.as_str());
        loaded.and_then(|l| crate::registry::check(&l, &path)).map_err(|e| api(StatusCode::UNPROCESSABLE_ENTITY, "unprocessable", e.replace(&path, "config")))?
    };
    let documents: Vec<&String> = after.keys().collect();
    if dry_run {
        return Ok(json!({ "dry_run": true, "documents": documents, "warnings": warnings }));
    }

    let undo = |why: &str| {
        if let Err(e) = write_files(dir, &before) {
            crate::log::log_output("ERROR", "CONFIG-API", why, format!("could not restore the files: {}", e), true);
        }
    };
    if let Err(e) = write_files(dir, &after) {
        undo("write");
        return Err(failed("The configuration directory cannot be written", e));
    }
    let report = match crate::registry::reload(state).await {
        Ok(report) => report,
        Err(e) => {
            undo("reload");
            return Err(api(StatusCode::UNPROCESSABLE_ENTITY, "unprocessable", e));
        }
    };
    let changes: Map<String, Value> = after.iter().map(|(name, text)| (name.clone(), json!({ "before": before[name], "after": text }))).collect();
    let row = json!({
        "actor_id": actor,
        "note": note.map(|n| n.chars().take(500).collect::<String>()),
        "documents": documents.iter().map(|d| d.as_str()).collect::<Vec<_>>().join(","),
        "changes": Value::Object(changes).to_string(),
        "created_at": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    });
    if let Err(e) = state.store.insert(TABLE, row).await {
        // Without a record there is no way back: undo the change as well.
        undo("history");
        let _ = crate::registry::reload(state).await;
        return Err(failed("Error recording the change; it was undone", e));
    }
    crate::nocode::events::announce_config(state);
    Ok(json!({ "change": last_change(state).await?, "documents": documents, "warnings": warnings, "reload": report }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documents_stay_inside_the_directory() {
        assert_eq!(file_of("entity/so-1").as_deref(), Some("entity/so-1.json"));
        assert_eq!(file_of("email/sent").as_deref(), Some("email/sent.html"));
        for bad in ["entity/../rules", "entity/a/b", "entity/", "passwd", "/etc/passwd", "email/x.html", "entity/a.b", ""] {
            assert!(file_of(bad).is_none(), "{bad}");
        }
    }
}

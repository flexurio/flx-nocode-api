//! Live, hot-swappable view of the no-code configuration.
//!
//! Request handlers, the consumer and MCP never touch the boot-time statics
//! directly; they read the [`Registry`] through [`current`], which is an
//! `ArcSwap` load (a single atomic read, no lock). [`reload`] builds a new
//! registry from disk, validates it (configuration lint, DDL for new entities)
//! and swaps it in atomically. A failed reload leaves the running registry
//! untouched, so a bad edit can never take the API down.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arc_swap::ArcSwap;
use once_cell::sync::Lazy;
use serde::Serialize;
use serde_json::Value;

use crate::auth::Rule;
use crate::config::{load_config_from, LoadedConfig, CONFIG_LOCATION};
use crate::database::state::AppState;
use crate::log::log_output;
use crate::model::{ReferenceForeignKey, ScheduleDef, TableSchema};

/// Immutable snapshot of one configuration generation.
pub struct Registry {
    pub generation: u64,
    pub loaded_at: chrono::DateTime<chrono::Utc>,
    /// `routes.json` order.
    pub routes: Vec<String>,
    pub route_publics: Vec<crate::model::PublicRoute>,
    pub schemas: Arc<HashMap<String, Arc<TableSchema>>>,
    pub ref_foreign_keys: Arc<Vec<ReferenceForeignKey>>,
    /// `rules.json` as JSON (served by `/roles` and the MCP resource).
    pub rules_raw: Value,
    /// `rules.json` parsed into access rules.
    pub rules: Arc<Vec<Rule>>,
    /// Per-entity file fingerprints (change detection on reload).
    pub fingerprints: HashMap<String, u64>,
    /// Merged declarative cron schedules (hot-reloaded with the registry).
    pub schedules: Arc<Vec<ScheduleDef>>,
    pub oidc: Vec<crate::oidc::Provider>,
    /// Table (lower case) -> routes whose `GET` reads it: their own, joins, conditions, reports.
    readers: HashMap<String, Vec<String>>,
    /// The same on every replica that serves the same configuration.
    pub hash: String,
}

fn hash_of(loaded: &LoadedConfig) -> String {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    let entities: std::collections::BTreeMap<_, _> = loaded.fingerprints.iter().collect();
    (entities, &loaded.config.routes, loaded.rules.to_string()).hash(&mut h);
    (format!("{:?}", loaded.config.route_publics), format!("{:?}", loaded.schedules)).hash(&mut h);
    format!("{:016x}", h.finish())
}

/// Registered tables that are named in the read query of each route.
fn readers_of_tables(schemas: &HashMap<String, Arc<TableSchema>>) -> HashMap<String, Vec<String>> {
    let tables: HashSet<String> = schemas.values().map(|s| s.table.to_ascii_lowercase()).collect();
    let mut readers: HashMap<String, Vec<String>> = HashMap::new();
    for (route, schema) in schemas {
        let mut sql = vec![schema.table.as_str()];
        for join in &schema.get.join_tables {
            sql.extend([join.table.as_str(), join.logical.as_str()]);
        }
        sql.extend(schema.get.columns.iter().filter(|c| c.contains('(')).map(String::as_str));
        sql.extend(schema.get.where_clause.iter().chain(&schema.get.having).map(String::as_str));
        sql.extend(schema.report.iter().map(|r| r.sql.as_str()));
        let words: HashSet<String> = sql
            .iter()
            .flat_map(|s| s.split(|c: char| !c.is_alphanumeric() && c != '_'))
            .map(str::to_ascii_lowercase)
            .filter(|w| tables.contains(w))
            .collect();
        for table in words {
            readers.entry(table).or_default().push(route.clone());
        }
    }
    readers
}

impl Registry {
    fn from_loaded(loaded: &LoadedConfig, generation: u64) -> Self {
        Registry {
            generation,
            loaded_at: chrono::Utc::now(),
            routes: loaded.config.routes.clone(),
            route_publics: loaded.config.route_publics.clone(),
            schemas: Arc::new(loaded.schemas.clone()),
            ref_foreign_keys: Arc::new(loaded.ref_foreign_keys.clone()),
            rules_raw: loaded.rules.clone(),
            rules: Arc::new(crate::auth::parse_rules_value(&loaded.rules)),
            fingerprints: loaded.fingerprints.clone(),
            schedules: Arc::new(loaded.schedules.clone()),
            oidc: loaded.config.oidc.clone(),
            readers: readers_of_tables(&loaded.schemas),
            hash: hash_of(loaded),
        }
    }

    pub fn schema(&self, route: &str) -> Option<Arc<TableSchema>> {
        self.schemas.get(route).cloned()
    }

    pub fn is_public(&self, route: &str, method: &str) -> bool {
        self.route_publics.iter().any(|p| p.route() == route && p.allows(method))
    }

    pub fn schedule(&self, name: &str) -> Option<ScheduleDef> {
        self.schedules.iter().find(|s| s.name == name).cloned()
    }
}

static REGISTRY: Lazy<ArcSwap<Registry>> = Lazy::new(|| {
    ArcSwap::from_pointee(Registry::from_loaded(crate::config::boot_config(), 1))
});

/// The registry in service right now. Cheap (one atomic load); hold the
/// guard only for the duration of a lookup.
pub fn current() -> arc_swap::Guard<Arc<Registry>> {
    REGISTRY.load()
}

/// Owned handle to the current registry (for background tasks).
pub fn snapshot() -> Arc<Registry> {
    REGISTRY.load_full()
}

/// Schema of `route` from the live registry.
pub fn schema(route: &str) -> Option<Arc<TableSchema>> {
    REGISTRY.load().schema(route)
}

/// Does `route_publics` of the live registry open `method` on `route`?
/// Schema of a database table. Triggers, details and foreign keys name tables, the registry is
/// keyed by route.
pub fn schema_of_table(table: &str) -> Option<Arc<TableSchema>> {
    let registry = current();
    registry
        .schema(table)
        .filter(|s| s.table == table)
        .or_else(|| registry.schemas.values().find(|s| s.table.eq_ignore_ascii_case(table)).cloned())
}

/// Route and schema that manage `table`.
pub fn route_of_table(table: &str) -> Option<(String, Arc<TableSchema>)> {
    let registry = current();
    registry
        .schemas
        .get_key_value(table)
        .or_else(|| registry.schemas.iter().find(|(_, s)| s.table.eq_ignore_ascii_case(table)))
        .map(|(route, schema)| (route.clone(), schema.clone()))
}

/// Other routes whose `details[]`, or theirs, show rows of `route`'s table.
pub fn routes_embedding(route: &str) -> Vec<String> {
    let registry = current();
    let mut tables = vec![registry.schema(route).map_or_else(|| route.to_string(), |s| s.table.clone())];
    let mut found: Vec<String> = Vec::new();
    while let Some(table) = tables.pop() {
        for (name, schema) in registry.schemas.iter() {
            if name != route && !found.contains(name) && schema.details.iter().any(|d| d.target_table.eq_ignore_ascii_case(&table)) {
                found.push(name.clone());
                tables.push(schema.table.clone());
            }
        }
    }
    found
}

/// Other routes whose `GET` reads the table of `route`: a join, a condition, a report, or the same
/// table under another name.
pub fn routes_reading(route: &str) -> Vec<String> {
    let registry = current();
    let table = registry.schema(route).map_or_else(|| route.to_string(), |s| s.table.clone()).to_ascii_lowercase();
    registry.readers.get(&table).into_iter().flatten().filter(|r| *r != route).cloned().collect()
}

/// Routes of the tables that `sql` writes.
pub fn routes_written_by(sql: &str) -> Vec<String> {
    static WRITE: Lazy<regex::Regex> = Lazy::new(|| {
        regex::Regex::new(r#"(?i)\b(?:insert\s+(?:ignore\s+)?into|replace\s+into|merge\s+(?:into\s+)?|delete\s+from|truncate\s+(?:table\s+)?|update)\s*((?:[\w"`\[\]]+\.)*[\w"`\[\]]+)"#).unwrap()
    });
    WRITE
        .captures_iter(sql)
        .filter_map(|c| c[1].rsplit('.').next().map(|t| t.trim_matches(['"', '`', '[', ']']).to_string()))
        .filter_map(|table| route_of_table(&table).map(|(route, _)| route))
        .collect()
}

/// Routes of the lines of `schema`, and of their lines.
pub fn line_routes(schema: &TableSchema) -> Vec<String> {
    let mut tables: Vec<String> = schema.details.iter().map(|d| d.target_table.clone()).collect();
    let mut found: Vec<String> = Vec::new();
    while let Some(table) = tables.pop() {
        if let Some((route, child)) = route_of_table(&table)
            && !found.contains(&route)
        {
            found.push(route);
            tables.extend(child.details.iter().map(|d| d.target_table.clone()));
        }
    }
    found
}

/// Does a registered `table` have soft-deleted rows to leave out?
pub fn is_soft_deletable(table: &str) -> bool {
    schema_of_table(table).is_some_and(|s| s.columns.iter().any(|c| c.name == "deleted_at"))
}

pub fn is_public(route: &str, method: &str) -> bool {
    REGISTRY.load().is_public(route, method)
}

/// Result of a reload, returned to the caller (`POST /admin/reload`) and logged.
#[derive(Debug, Clone, Serialize, Default)]
pub struct ReloadReport {
    pub generation: u64,
    pub routes: usize,
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub changed: Vec<String>,
    pub tables_generated: Vec<String>,
    pub lint_warnings: Vec<String>,
    pub elapsed_ms: u128,
}

/// Lint a loaded configuration as `CONFIG_LINT` asks. Returns the warnings.
pub fn check(loaded: &LoadedConfig, dir: &str) -> Result<Vec<String>, String> {
    let mode = crate::startup::LintMode::from_env();
    let mut lint_warnings = Vec::new();
    if mode != crate::startup::LintMode::Off {
        let mut report = crate::nocode::validate::lint_schemas(&loaded.schemas, &loaded.config.routes);
        let mut raw_routes: Vec<&String> = loaded.raw.keys().collect();
        raw_routes.sort();
        for route in raw_routes {
            report.merge(crate::nocode::validate::lint_raw_entity(route, &loaded.raw[route]));
        }
        report.merge(crate::nocode::validate::lint_rules(&loaded.rules, &loaded.schemas));
        report.merge(crate::nocode::validate::lint_schedules(&loaded.schedules, &loaded.schemas));
        report.errors.extend(crate::oidc::lint(&loaded.config.oidc));
        report.merge(crate::nocode::validate::lint_email_templates(dir, &loaded.schemas, &loaded.schedules));
        if !report.errors.is_empty() && mode == crate::startup::LintMode::Strict {
            return Err(format!("configuration lint failed ({} error(s)): {}", report.errors.len(), report.errors.join(" | ")));
        }
        lint_warnings = report.warnings;
    }
    // Same rule as at boot.
    let mut seen: HashSet<&str> = HashSet::new();
    for (route, s) in loaded.schemas.iter() {
        if !s.table.is_empty() && !seen.insert(s.table.as_str()) {
            return Err(format!("table '{}' (route '{}') is declared more than once", s.table, route));
        }
    }
    Ok(lint_warnings)
}

/// Re-read the configuration directory and, if it is valid, swap it in.
///
/// Steps: load (no panics) → configuration lint (strict unless
/// `CONFIG_LINT=warn|off`) → `CREATE TABLE IF NOT EXISTS` + indexes for new
/// or changed entities with `auto_generate` → atomic swap → bump the cache
/// version of every route so no stale page survives the schema change.
///
/// Existing columns are never altered (that stays an explicit migration).
pub async fn reload(state: &AppState) -> Result<ReloadReport, String> {
    let started = std::time::Instant::now();
    let dir = CONFIG_LOCATION.as_str();
    let loaded = load_config_from(dir, state.db_type.as_str())?;

    let lint_warnings = check(&loaded, dir)?;

    // ── Diff against the running registry ───────────────────────────────
    let old = snapshot();
    let old_set: HashSet<&String> = old.routes.iter().collect();
    let new_set: HashSet<&String> = loaded.config.routes.iter().collect();
    let added: Vec<String> = loaded.config.routes.iter().filter(|r| !old_set.contains(r)).cloned().collect();
    let removed: Vec<String> = old.routes.iter().filter(|r| !new_set.contains(r)).cloned().collect();
    let changed: Vec<String> = loaded
        .config
        .routes
        .iter()
        .filter(|r| old_set.contains(r) && old.fingerprints.get(*r) != loaded.fingerprints.get(*r))
        .cloned()
        .collect();

    // ── DDL for new / changed entities (idempotent CREATE IF NOT EXISTS) ──
    let mut tables_generated = Vec::new();
    let ds = crate::storage::sql_store::SqlStore::new(state.db.clone(), state.db_type.as_str().to_string());
    for route in crate::nocode::generate::creation_order(added.iter().chain(changed.iter()), &loaded.schemas) {
        let Some(schema) = loaded.schemas.get(route) else { continue };
        let should_generate = if schema.table == "flx_users" || schema.table == "flx_roles" {
            state.require_auth
        } else {
            schema.auto_generate
        };
        if !should_generate {
            continue;
        }
        let mut with_collate = schema.as_ref().clone();
        if with_collate.collate.trim().is_empty() && state.db_type == crate::model::DbType::Mysql {
            with_collate.collate = state.default_collate.clone();
        }
        let (sql_table, sql_indexes) = crate::nocode::generate::generate_table(&ds, &with_collate);
        let (ok, msg) =
            crate::nocode::generate::execute_generate_table(route.clone(), state, sql_table, sql_indexes).await;
        if !ok {
            return Err(format!("table generation failed for '{}': {}", route, msg));
        }
        tables_generated.push(route.clone());
    }

    // ── Swap ─────────────────────────────────────────────────────────────
    let generation = old.generation + 1;
    let fresh = Arc::new(Registry::from_loaded(&loaded, generation));
    REGISTRY.store(fresh.clone());

    // Every cached page may now be shaped differently: drop them all (O(1) per route).
    for route in old.routes.iter().chain(fresh.routes.iter()) {
        crate::database::redis::bump_route_version(route, state.is_cachedb).await;
    }

    let report = ReloadReport {
        generation,
        routes: fresh.routes.len(),
        added,
        removed,
        changed,
        tables_generated,
        lint_warnings,
        elapsed_ms: started.elapsed().as_millis(),
    };
    log_output(
        "INFO",
        "CONFIG-RELOAD",
        "registry",
        format!(
            "generation={} routes={} added={:?} removed={:?} changed={:?} tables={:?} warnings={} in {} ms",
            report.generation,
            report.routes,
            report.added,
            report.removed,
            report.changed,
            report.tables_generated,
            report.lint_warnings.len(),
            report.elapsed_ms
        ),
        true,
    );
    Ok(report)
}

/// Counts the changes of the configuration that were put into service, on whichever replica.
const CHANGES: &str = "config:changes";
/// The value of [`CHANGES`] this replica has followed.
static FOLLOWED: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(-1);
static FOLLOW_ERROR: Lazy<ArcSwap<Option<String>>> = Lazy::new(|| ArcSwap::from_pointee(None));

/// Why the configuration on disk is not the one in service, if another replica announced one.
pub fn follow_error() -> Option<String> {
    FOLLOW_ERROR.load().as_ref().clone()
}

/// The configuration directory changed and this replica has reloaded it: tell the others.
pub async fn announce(state: &AppState) {
    match crate::nocode::sequences::bump(state.store.as_ref(), state.db_type.as_str(), CHANGES).await {
        Ok(n) => FOLLOWED.store(n, std::sync::atomic::Ordering::SeqCst),
        Err(e) => log_output("WARN", "CONFIG-RELOAD", "announce", format!("the other replicas may not notice: {}", e), true),
    }
    FOLLOW_ERROR.store(Arc::new(None));
    crate::nocode::events::announce_config(state);
}

/// Reload when another replica announced a change.
pub async fn follow(state: &AppState) {
    use std::sync::atomic::Ordering;
    let announced = match crate::nocode::sequences::value(state.store.as_ref(), CHANGES).await {
        Ok(v) => v.unwrap_or(0),
        Err(e) => return log_output("WARN", "CONFIG-RELOAD", "follow", e.to_string(), true),
    };
    let followed = FOLLOWED.load(Ordering::SeqCst);
    if announced == followed {
        return;
    }
    // At the start: was the directory changed while this process was coming up?
    if followed < 0 && load_config_from(CONFIG_LOCATION.as_str(), state.db_type.as_str()).is_ok_and(|now| hash_of(&now) == current().hash) {
        return FOLLOWED.store(announced, Ordering::SeqCst);
    }
    match reload(state).await {
        Ok(_) => {
            FOLLOWED.store(announced, Ordering::SeqCst);
            FOLLOW_ERROR.store(Arc::new(None));
        }
        // Tried again: the files may still be on their way here.
        Err(e) => {
            if follow_error().as_deref() != Some(e.as_str()) {
                log_output("ERROR", "CONFIG-RELOAD", "follow", e.clone(), true);
            }
            FOLLOW_ERROR.store(Arc::new(Some(e)));
        }
    }
}

/// Follow the changes of the other replicas, also without Redis.
pub fn start_following(state: actix_web::web::Data<AppState>) {
    let secs: u64 = std::env::var("CONFIG_FOLLOW_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(10);
    if secs == 0 {
        return;
    }
    crate::workers::spawn("config", std::time::Duration::from_secs(secs * 4 + 120), move || {
        let state = state.clone();
        async move {
            loop {
                follow(&state).await;
                crate::workers::beat("config");
                tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
            }
        }
    });
}

/// Reload on `SIGHUP` (unix). Spawned once from `main`.
#[cfg(unix)]
pub fn spawn_sighup_listener(state: actix_web::web::Data<AppState>) {
    tokio::spawn(async move {
        let mut sig = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()) {
            Ok(s) => s,
            Err(e) => {
                log_output("WARN", "CONFIG-RELOAD", "SIGHUP", format!("cannot listen: {}", e), false);
                return;
            }
        };
        while sig.recv().await.is_some() {
            match reload(&state).await {
                Ok(_) => announce(&state).await,
                Err(e) => log_output("ERROR", "CONFIG-RELOAD", "SIGHUP", e, true),
            }
        }
    });
}

#[cfg(not(unix))]
pub fn spawn_sighup_listener(_state: actix_web::web::Data<AppState>) {}

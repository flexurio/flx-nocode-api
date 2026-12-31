//! Schema migration: compare the entity files with the database and bring existing tables up to
//! date. `flx-nocode-api migrate --plan | --apply` and `POST /admin/migrate`.
//!
//! New tables, columns and indexes are applied; anything that can lose data or fail on existing
//! rows (type, NOT NULL, dropped columns) only with `allow_destructive`. Each applied statement
//! is recorded in `flx_migrations`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;

use crate::database::state::{DbParam, DbRepository, rehydrate_placeholders};
use crate::model::{Column, PrimaryKey, TableSchema};
use crate::nocode::generate::{generate_table, table_ddl};
use crate::nocode::sequences;
use crate::storage::ddl::{ColumnDef, ColumnType};
use crate::storage::sql_store::SqlStore;

pub const TABLE: &str = "flx_migrations";

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Step {
    pub table: String,
    /// `create_table`, `add_column`, `add_index`, `alter_column` or `drop_column`.
    pub kind: &'static str,
    /// Column or index name.
    pub name: String,
    pub sql: String,
    /// Applied only with `allow_destructive`.
    pub destructive: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct Report {
    pub dry_run: bool,
    pub applied: Vec<Step>,
    /// Steps not applied: everything in a dry run, else those that need `allow_destructive`.
    pub pending: Vec<Step>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed: Option<(Step, String)>,
}

pub fn table_schema() -> TableSchema {
    let col = |name: &str, type_data: &str, nullable: bool| Column { name: name.into(), type_data: type_data.into(), nullable, ..Default::default() };
    TableSchema {
        table: TABLE.into(),
        primary_key: PrimaryKey { columns: vec!["id".into()] },
        columns: vec![
            Column { auto_increment: true, ..col("id", "bigint", false) },
            col("applied_at", "varchar(40)", false),
            col("actor", "varchar(120)", true),
            col("table_name", "varchar(120)", false),
            col("kind", "varchar(20)", false),
            col("statement", "text", false),
            col("status", "varchar(10)", false),
            col("error", "text", true),
        ],
        auto_generate: true,
        ..Default::default()
    }
}

/// A column as the database has it.
#[derive(Debug, Clone)]
struct Found {
    type_data: String,
    nullable: bool,
}

type Tables = HashMap<String, HashMap<String, Found>>;

fn text(row: &Value, key: &str) -> String {
    match row.get(key) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => String::new(),
        Some(v) => v.to_string(),
    }
}

/// Columns of all tables and names of all indexes, lower-cased.
async fn inspect(repo: &dyn DbRepository, dialect: &str) -> Result<(Tables, HashSet<String>), String> {
    let (columns, indexes) = match dialect {
        "postgres" => (
            "SELECT table_name::text AS tbl, column_name::text AS col, CASE WHEN character_maximum_length IS NOT NULL THEN data_type || '(' || character_maximum_length || ')' WHEN data_type = 'numeric' AND numeric_precision IS NOT NULL THEN 'numeric(' || numeric_precision || ',' || numeric_scale || ')' ELSE data_type::text END AS typ, is_nullable::text AS nul FROM information_schema.columns WHERE table_schema = current_schema()",
            "SELECT indexname::text AS idx FROM pg_indexes WHERE schemaname = current_schema()",
        ),
        "mysql" => (
            "SELECT CAST(TABLE_NAME AS CHAR) AS tbl, CAST(COLUMN_NAME AS CHAR) AS col, CAST(COLUMN_TYPE AS CHAR(255)) AS typ, CAST(IS_NULLABLE AS CHAR) AS nul FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()",
            "SELECT DISTINCT CONCAT(TABLE_NAME, '.', INDEX_NAME) AS idx FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE()",
        ),
        "mssql" => (
            "SELECT TABLE_NAME AS tbl, COLUMN_NAME AS col, CASE WHEN CHARACTER_MAXIMUM_LENGTH = -1 THEN DATA_TYPE + '(max)' WHEN CHARACTER_MAXIMUM_LENGTH IS NOT NULL THEN DATA_TYPE + '(' + CAST(CHARACTER_MAXIMUM_LENGTH AS varchar(10)) + ')' WHEN DATA_TYPE IN ('decimal', 'numeric') THEN DATA_TYPE + '(' + CAST(NUMERIC_PRECISION AS varchar(10)) + ',' + CAST(NUMERIC_SCALE AS varchar(10)) + ')' ELSE DATA_TYPE END AS typ, IS_NULLABLE AS nul FROM INFORMATION_SCHEMA.COLUMNS",
            "SELECT name AS idx FROM sys.indexes WHERE name IS NOT NULL",
        ),
        _ => (
            "SELECT m.name AS tbl, p.name AS col, p.type AS typ, CASE WHEN p.\"notnull\" = 1 OR p.pk > 0 THEN 'NO' ELSE 'YES' END AS nul FROM sqlite_master m JOIN pragma_table_info(m.name) p WHERE m.type = 'table'",
            "SELECT name AS idx FROM sqlite_master WHERE type = 'index'",
        ),
    };
    let read = |e: anyhow::Error| format!("Error reading the database schema: {}", e);
    let mut tables = Tables::new();
    for row in repo.query(columns).await.map_err(read)? {
        tables.entry(text(&row, "tbl").to_lowercase()).or_default().insert(
            text(&row, "col").to_lowercase(),
            Found { type_data: text(&row, "typ"), nullable: text(&row, "nul").eq_ignore_ascii_case("YES") },
        );
    }
    let indexes = repo.query(indexes).await.map_err(read)?.iter().map(|r| text(r, "idx").to_lowercase()).collect();
    Ok((tables, indexes))
}

/// Family of a type and the arguments that matter, so that `int(11)` = `integer`.
fn canonical(type_data: &str) -> (String, String) {
    let t = type_data.trim().to_ascii_lowercase();
    if t.starts_with("tinyint(1)") {
        return ("bool".into(), String::new());
    }
    if t.contains("char") && t.contains("(max)") {
        return ("text".into(), String::new());
    }
    let t = t.replace(" unsigned", "").replace(" zerofill", "").replace(" without time zone", "").replace(" with time zone", "");
    let (base, args) = match t.split_once('(') {
        Some((b, a)) => (b.trim(), a.split(')').next().unwrap_or("").replace(' ', "")),
        None => (t.trim(), String::new()),
    };
    let family = match base {
        "int" | "integer" | "int4" | "mediumint" | "serial" => "int",
        "bigint" | "int8" | "bigserial" => "bigint",
        "smallint" | "int2" | "tinyint" => "smallint",
        "bool" | "boolean" | "bit" => "bool",
        "varchar" | "character varying" | "nvarchar" => "varchar",
        "char" | "character" | "nchar" | "bpchar" => "char",
        "text" | "tinytext" | "mediumtext" | "longtext" | "ntext" | "json" | "jsonb" => "text",
        "decimal" | "numeric" | "dec" => "decimal",
        "float" | "float4" | "float8" | "real" | "double" | "double precision" => "float",
        "timestamp" | "timestamptz" | "datetime" | "datetime2" => "datetime",
        other => other,
    };
    let args = match family {
        "varchar" | "char" => args,
        "decimal" if !args.is_empty() && !args.contains(',') => format!("{},0", args),
        "decimal" => args,
        _ => String::new(),
    };
    (family.to_string(), args)
}

fn same_type(wanted: &str, found: &str) -> bool {
    let ((wf, wa), (ff, fa)) = (canonical(wanted), canonical(found));
    wf == ff && (wa == fa || wa.is_empty() || fa.is_empty())
}

fn type_sql(col: &ColumnDef) -> &str {
    let ColumnType::Raw(t) = &col.col_type;
    t
}

/// `CREATE INDEX` statements of a table with the name of each index.
fn named_indexes(sqls: Vec<String>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for sql in sqls {
        let upper = sql.to_ascii_uppercase();
        if let Some(at) = upper.find("INDEX ")
            && upper.contains("CREATE")
            && let Some(name) = sql[at + 6..].split(" ON ").next().and_then(|s| s.split_whitespace().last())
        {
            out.push((name.to_string(), sql));
        }
    }
    out
}

/// Statements that bring the tables of `schemas` (those with `auto_generate`) up to date.
pub async fn plan(repo: &Arc<dyn DbRepository>, dialect: &str, schemas: &HashMap<String, Arc<TableSchema>>) -> Result<Vec<Step>, String> {
    let (tables, indexes) = inspect(repo.as_ref(), dialect).await?;
    let ds = SqlStore::new(repo.clone(), dialect.to_string());
    let mut managed: Vec<&Arc<TableSchema>> = schemas.values().filter(|s| s.auto_generate && !s.table.is_empty()).collect();
    managed.sort_by(|a, b| a.table.cmp(&b.table));
    let mut created: Vec<(&Arc<TableSchema>, Vec<Step>)> = Vec::new();
    let mut steps = Vec::new();
    for schema in managed {
        let table = &schema.table;
        let step = |kind, name: &str, sql: String, destructive, note: Option<&str>| Step {
            table: table.clone(),
            kind,
            name: name.to_string(),
            sql,
            destructive,
            note: note.map(str::to_string),
        };
        let (create, index_sqls) = generate_table(&ds, schema);
        let index_sqls = named_indexes(index_sqls);
        let Some(found) = tables.get(&table.to_lowercase()) else {
            let mut all = vec![step("create_table", table, create, false, None)];
            all.extend(index_sqls.into_iter().map(|(name, sql)| step("add_index", &name, sql, false, None)));
            created.push((schema, all));
            continue;
        };

        let ddl = table_ddl(schema, dialect);
        for col in &ddl.columns {
            let full = ds.column_ddl(col);
            let Some(actual) = found.get(&col.name.to_lowercase()) else {
                let mut col = col.clone();
                let mut note = None;
                if !col.nullable && col.default.is_none() {
                    col.nullable = true;
                    note = Some("NOT NULL without a default: added as nullable; fill it, then apply the NOT NULL step");
                }
                // SQLite adds columns with constant defaults only.
                if dialect == "sqlite" && ds.column_ddl(&col).to_ascii_uppercase().contains("CURRENT_") {
                    col.default = None;
                    col.nullable = true;
                    note = Some("SQLite cannot add a column with a computed default: added without one");
                }
                let keyword = if dialect == "mssql" { "ADD" } else { "ADD COLUMN" };
                let sql = format!("ALTER TABLE {} {} {}", table, keyword, ds.column_ddl(&col));
                steps.push(step("add_column", &col.name, sql, false, note));
                continue;
            };
            // SQLite cannot alter a column, and does not enforce its type either.
            if dialect == "sqlite" || schema.primary_key.columns.contains(&col.name) {
                continue;
            }
            let ty = type_sql(col);
            let (type_differs, null_differs) = (!same_type(ty, &actual.type_data), col.nullable != actual.nullable);
            if !type_differs && !null_differs {
                continue;
            }
            let null = if col.nullable { "NULL" } else { "NOT NULL" };
            let sql = match dialect {
                "postgres" => {
                    let mut parts = Vec::new();
                    if type_differs {
                        parts.push(format!("ALTER COLUMN {0} TYPE {1} USING {0}::text::{1}", col.name, ty));
                    }
                    if null_differs {
                        parts.push(format!("ALTER COLUMN {} {} NOT NULL", col.name, if col.nullable { "DROP" } else { "SET" }));
                    }
                    format!("ALTER TABLE {} {}", table, parts.join(", "))
                }
                "mysql" => format!("ALTER TABLE {} MODIFY COLUMN {}", table, full),
                _ => format!("ALTER TABLE {} ALTER COLUMN {} {} {}", table, col.name, ty, null),
            };
            let was = format!("was {}{}", actual.type_data, if actual.nullable { "" } else { " NOT NULL" });
            steps.push(step("alter_column", &col.name, sql, true, Some(&was)));
        }

        for (name, sql) in index_sqls {
            let key = if dialect == "mysql" { format!("{}.{}", table, name) } else { name.clone() };
            if !indexes.contains(&key.to_lowercase()) {
                steps.push(step("add_index", &name, sql, false, None));
            }
        }

        let known: HashSet<String> = ddl.columns.iter().map(|c| c.name.to_lowercase()).collect();
        let mut extra: Vec<&String> = found.keys().filter(|c| !known.contains(*c)).collect();
        extra.sort();
        for col in extra {
            let sql = format!("ALTER TABLE {} DROP COLUMN {}", table, col);
            steps.push(step("drop_column", col, sql, true, Some("not in the entity file; dropping it deletes its data")));
        }
    }

    // A new table comes after the new tables it references.
    let mut out = Vec::new();
    while !created.is_empty() {
        let waiting: HashSet<String> = created.iter().map(|(s, _)| s.table.to_lowercase()).collect();
        let ready = created
            .iter()
            .position(|(s, _)| s.foreign_keys.iter().all(|fk| fk.reference_table == s.table || !waiting.contains(&fk.reference_table.to_lowercase())))
            .unwrap_or(0);
        out.extend(created.remove(ready).1);
    }
    out.extend(steps);
    Ok(out)
}

async fn record(repo: &dyn DbRepository, dialect: &str, actor: &str, step: &Step, error: Option<&str>) -> Result<(), String> {
    let sql = format!("INSERT INTO {} (applied_at, actor, table_name, kind, statement, status, error) VALUES (?, ?, ?, ?, ?, ?, ?)", TABLE);
    let params = vec![
        DbParam::Str(chrono::Utc::now().to_rfc3339()),
        DbParam::Str(actor.to_string()),
        DbParam::Str(step.table.clone()),
        DbParam::Str(step.kind.to_string()),
        DbParam::Str(step.sql.clone()),
        DbParam::Str(if error.is_some() { "failed" } else { "applied" }.to_string()),
        error.map_or(DbParam::Null, |e| DbParam::Str(e.to_string())),
    ];
    repo.query_with_params(&rehydrate_placeholders(&sql, dialect), params)
        .await
        .map(|_| ())
        .map_err(|e| format!("Error writing {}: {}", TABLE, e))
}

/// Compare, and unless `dry_run` apply. Stops at the first statement that fails; what was applied
/// before stays, so the next run continues there.
pub async fn run(
    repo: &Arc<dyn DbRepository>,
    dialect: &str,
    schemas: &HashMap<String, Arc<TableSchema>>,
    actor: &str,
    dry_run: bool,
    allow_destructive: bool,
) -> Result<Report, String> {
    let steps = plan(repo, dialect, schemas).await?;
    let mut report = Report { dry_run, ..Default::default() };
    if dry_run {
        report.pending = steps;
        return Ok(report);
    }
    let ds = SqlStore::new(repo.clone(), dialect.to_string());
    for schema in [table_schema(), sequences::table_schema()] {
        let (create, _) = generate_table(&ds, &schema);
        repo.query(&create).await.map_err(|e| format!("Error creating {}: {}", schema.table, e))?;
    }
    let store: Arc<dyn crate::storage::traits::DataStore> = Arc::new(ds);
    let Some(lease) = sequences::Lease::acquire(&store, "migrate", 60).await.map_err(|e| format!("Error taking the migration lock: {}", e))? else {
        return Err("Another migration is running".to_string());
    };
    let result = apply(repo, store.as_ref(), dialect, schemas, actor, allow_destructive).await;
    lease.release().await;
    result
}

/// How long one statement may take (`MIGRATE_TIMEOUT_SECS`, default an hour).
fn step_limit() -> std::time::Duration {
    std::time::Duration::from_secs(std::env::var("MIGRATE_TIMEOUT_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(3600).max(1))
}

async fn execute(repo: &dyn DbRepository, store: &dyn crate::storage::traits::DataStore, dialect: &str, sql: &str) -> anyhow::Result<()> {
    let limit = step_limit();
    let work = async {
        if dialect != "postgres" {
            return repo.query(sql).await.map(|_| ());
        }
        let mut tx = store.begin_tx().await?;
        // A statement that waits for a lock makes every later query on the table wait behind it.
        for set in [format!("SET LOCAL statement_timeout = {}", limit.as_millis()), "SET LOCAL lock_timeout = '15s'".to_string(), sql.to_string()] {
            if let Err(e) = tx.raw_execute(&set, vec![]).await {
                let _ = tx.rollback().await;
                return Err(e);
            }
        }
        tx.commit().await
    };
    crate::database::timeout::with_limit(limit, work).await
}

async fn apply(
    repo: &Arc<dyn DbRepository>,
    store: &dyn crate::storage::traits::DataStore,
    dialect: &str,
    schemas: &HashMap<String, Arc<TableSchema>>,
    actor: &str,
    allow_destructive: bool,
) -> Result<Report, String> {
    let mut report = Report::default();
    // Compared again: the holder of the lock before us may have done some of it.
    for step in plan(repo, dialect, schemas).await? {
        if step.destructive && !allow_destructive {
            report.pending.push(step);
            continue;
        }
        match execute(repo.as_ref(), store, dialect, &step.sql).await {
            Ok(_) => {
                record(repo.as_ref(), dialect, actor, &step, None).await?;
                crate::log::log_output("INFO", "MIGRATE", &step.table, step.sql.clone(), false);
                report.applied.push(step);
            }
            Err(e) => {
                let error = e.to_string();
                record(repo.as_ref(), dialect, actor, &step, Some(&error)).await?;
                report.failed = Some((step, error));
                break;
            }
        }
    }
    Ok(report)
}

/// What an existing table lacks, compared at startup (`SCHEMA_DRIFT=warn|strict|off`). In `strict`
/// mode a missing column or index stops the start.
pub async fn check_drift(repo: &Arc<dyn DbRepository>, dialect: &str, schemas: &HashMap<String, Arc<TableSchema>>) -> Result<(), String> {
    let mode = std::env::var("SCHEMA_DRIFT").unwrap_or_default().to_ascii_lowercase();
    if mode == "off" {
        return Ok(());
    }
    // A column the entity does not know harms nobody.
    let steps: Vec<Step> = plan(repo, dialect, schemas).await?.into_iter().filter(|s| s.kind != "drop_column").collect();
    for s in steps.iter().take(20) {
        crate::log::log_output("WARN", "SCHEMA-DRIFT", &s.table, format!("{} {}: {}", s.kind, s.name, s.sql), true);
    }
    if steps.is_empty() {
        return Ok(());
    }
    let message = format!("the database differs from the entity files in {} place(s); see `flx-nocode-api migrate --plan`", steps.len());
    if mode == "strict" {
        return Err(message);
    }
    crate::log::log_output("WARN", "SCHEMA-DRIFT", "database", message, true);
    Ok(())
}

/// `flx-nocode-api migrate [--plan | --apply] [--allow-destructive]`.
pub async fn cli(args: &[String]) -> anyhow::Result<()> {
    let has = |flag: &str| args.iter().any(|a| a == flag);
    let known = ["migrate", "--plan", "--apply", "--allow-destructive"];
    if let Some(bad) = args.iter().skip(1).find(|a| !known.contains(&a.as_str())) {
        anyhow::bail!("unknown argument '{}'\nusage: flx-nocode-api migrate [--plan | --apply] [--allow-destructive]", bad);
    }
    let crate::database::connection::DbInitialization { db_type, repo } = crate::database::connection::initialize_database(1).await?;
    let config = crate::config::load_config_from(crate::config::CONFIG_LOCATION.as_str(), db_type.as_str()).map_err(anyhow::Error::msg)?;
    let report = run(&repo, db_type.as_str(), &config.schemas, "cli", !has("--apply"), has("--allow-destructive"))
        .await
        .map_err(anyhow::Error::msg)?;
    print!("{}", describe(&report));
    match report.failed {
        Some((step, _)) => anyhow::bail!("migration stopped at {} {}", step.table, step.name),
        None => Ok(()),
    }
}

fn describe(report: &Report) -> String {
    let mut out = String::new();
    let mut section = |title: &str, steps: &[Step]| {
        if steps.is_empty() {
            return;
        }
        out.push_str(&format!("{}\n", title));
        for s in steps {
            let flag = if s.destructive { " [needs --allow-destructive]" } else { "" };
            out.push_str(&format!("  {}{}\n    {};\n", s.kind, flag, s.sql.trim_end_matches(';')));
            if let Some(note) = &s.note {
                out.push_str(&format!("    -- {}\n", note));
            }
        }
    };
    section("Applied:", &report.applied);
    section(if report.dry_run { "Plan:" } else { "Not applied:" }, &report.pending);
    if let Some((step, error)) = &report.failed {
        out.push_str(&format!("Failed: {}\n    {}\n", step.sql, error));
    }
    if out.is_empty() {
        out.push_str("The database matches the entity files.\n");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spellings_of_one_type_are_equal() {
        for (wanted, found) in [
            ("integer", "int(11)"), ("bigint", "bigint(20) unsigned"), ("varchar(20)", "character varying(20)"), ("timestamp", "timestamp without time zone"),
            ("decimal(18,2)", "numeric(18,2)"), ("decimal(10)", "decimal(10,0)"), ("json", "longtext"), ("tinyint(1)", "tinyint(1)"), ("boolean", "tinyint(1)"),
            ("nvarchar(max)", "nvarchar(max)"), ("double", "double precision"), ("text", "text"),
        ] {
            assert!(same_type(wanted, found), "{wanted} / {found}");
        }
        for (wanted, found) in [("varchar(50)", "varchar(20)"), ("bigint", "int"), ("decimal(18,4)", "numeric(18,2)"), ("text", "varchar(20)"), ("date", "timestamp")] {
            assert!(!same_type(wanted, found), "{wanted} / {found}");
        }
    }

    #[test]
    fn index_names_are_found() {
        let sqls = vec![
            "CREATE EXTENSION IF NOT EXISTS pg_trgm;".to_string(),
            "CREATE UNIQUE INDEX IF NOT EXISTS ux_a ON t (a);".to_string(),
            "CREATE INDEX t_b ON t (b);".to_string(),
        ];
        let names: Vec<String> = named_indexes(sqls).into_iter().map(|(n, _)| n).collect();
        assert_eq!(names, ["ux_a", "t_b"]);
    }
}

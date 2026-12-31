//! Startup jobs extracted from `main()`.
//!
//! These functions are called once during server boot and are kept here to
//! keep `main.rs` focused on wiring rather than business logic.

use actix_web::web;
use anyhow::anyhow;

use crate::config::{CONFIG, SCHEMAS};
use crate::database::state::AppState;
use crate::log::log_output;
use crate::model::DbType;
use crate::nocode::generate::{execute_generate_table, generate_table};
use crate::nocode::validate::{lint_raw_entity, lint_schemas};
use crate::storage::sql_store::SqlStore;

// ── Configuration lint ────────────────────────────────────────────────────────

/// `CONFIG_LINT` env: `strict` (default: errors abort startup), `warn`
/// (errors are logged but startup continues) or `off` (lint is skipped).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LintMode {
    Strict,
    Warn,
    Off,
}

impl LintMode {
    pub fn from_env() -> Self {
        match std::env::var("CONFIG_LINT")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "off" | "0" | "false" | "none" => LintMode::Off,
            "warn" | "warning" | "lenient" => LintMode::Warn,
            _ => LintMode::Strict,
        }
    }
}

/// Run the fail-fast configuration linter over every loaded entity schema.
///
/// Warnings are logged as `WARN CONFIG-LINT`, errors as `ERROR CONFIG-LINT`.
/// In strict mode any error makes this return `Err`, so `main` can exit with
/// a non-zero status before the HTTP server binds.
pub fn run_config_lint() -> anyhow::Result<()> {
    let mode = LintMode::from_env();
    if mode == LintMode::Off {
        log_output("BOOT", "CONFIG-LINT", "mode", "off (CONFIG_LINT=off)".to_string(), false);
        return Ok(());
    }

    let mut report = lint_schemas(&SCHEMAS.0, &CONFIG.routes);
    let raw_entities = crate::config::take_raw_entities();
    let mut raw_routes: Vec<&String> = raw_entities.keys().collect();
    raw_routes.sort();
    for route in raw_routes {
        report.merge(lint_raw_entity(route, &raw_entities[route]));
    }
    report.merge(crate::nocode::validate::lint_rules(&crate::config::boot_config().rules, &crate::config::boot_config().schemas));
    report.merge(crate::nocode::validate::lint_schedules(&crate::config::boot_config().schedules, &crate::config::boot_config().schemas));
    report.errors.extend(crate::oidc::lint(&crate::config::boot_config().config.oidc));
    report.merge(crate::nocode::validate::lint_email_templates(&crate::config::CONFIG_LOCATION, &SCHEMAS.0, &crate::config::boot_config().schedules));

    for w in &report.warnings {
        let (route, msg) = split_route(w);
        log_output("WARN", "CONFIG-LINT", route, msg.to_string(), true);
    }
    for e in &report.errors {
        let (route, msg) = split_route(e);
        log_output("ERROR", "CONFIG-LINT", route, msg.to_string(), true);
    }

    let summary = format!(
        "{} route(s) checked: {} error(s), {} warning(s)",
        CONFIG.routes.len(),
        report.errors.len(),
        report.warnings.len()
    );

    if report.is_clean() {
        log_output("BOOT", "CONFIG-LINT", "ok", summary, false);
        return Ok(());
    }

    match mode {
        LintMode::Strict => {
            log_output(
                "ERROR",
                "CONFIG-LINT",
                "FAILED",
                format!("{} — fix the entity JSON or start with CONFIG_LINT=warn", summary),
                true,
            );
            Err(anyhow!("configuration lint failed: {}", summary))
        }
        LintMode::Warn => {
            log_output(
                "WARN",
                "CONFIG-LINT",
                "continuing",
                format!("{} (CONFIG_LINT=warn)", summary),
                true,
            );
            Ok(())
        }
        LintMode::Off => Ok(()),
    }
}

/// Lint messages are formatted `[route] message`; split for log columns.
fn split_route(line: &str) -> (&str, &str) {
    if let Some(rest) = line.strip_prefix('[')
        && let Some((route, msg)) = rest.split_once("] ")
    {
        return (route, msg);
    }
    ("-", line)
}

// ── Table generation ──────────────────────────────────────────────────────────

/// Iterate every configured route, generate the corresponding database table
/// when `auto_generate` is true, and validate the resulting schema.
///
/// Returns the first fatal error encountered, or `Ok(())` on success.
pub async fn run_table_generation(app_state: &web::Data<AppState>) -> anyhow::Result<()> {
    let ds = SqlStore::new(app_state.db.clone(), app_state.db_type.as_str().to_string());

    for route in crate::nocode::generate::creation_order(&CONFIG.routes, &SCHEMAS.0) {
        let schema_arc = match SCHEMAS.0.get(route) {
            Some(s) => s.clone(),
            None => {
                eprintln!("No schema found for route '{}'", route);
                return Err(anyhow!("No schema found for route '{}'", route));
            }
        };
        let schema = schema_arc.as_ref();

        // Auth-required tables follow `require_auth`; others follow their own flag.
        let should_generate = if schema.table == "flx_users" || schema.table == "flx_roles" {
            app_state.require_auth
        } else {
            schema.auto_generate
        };

        if !should_generate {
            continue;
        }

        // Apply default collation when the schema doesn't specify one (MySQL only).
        let mut schema_with_collate = schema.clone();
        if schema_with_collate.collate.trim().is_empty() && app_state.db_type == DbType::Mysql {
            schema_with_collate.collate = app_state.default_collate.clone();
        }

        let (sql_create_table, sql_create_index) = generate_table(&ds, &schema_with_collate);
        let (is_valid, msg) = execute_generate_table(
            route.to_string(),
            app_state,
            sql_create_table,
            sql_create_index,
        )
        .await;

        if !is_valid {
            log_output("ERROR", "TABLE DESIGN CHECK", "FAILED", msg.clone(), true);
            return Err(anyhow!(
                "Table design check failed for route '{}': {}",
                route,
                msg
            ));
        }

        log_output(
            "INFO",
            "TABLE DESIGN CHECK",
            "SUCCESS",
            route.to_string(),
            false,
        );
    }

    Ok(())
}

/// Create a table of the engine itself. An account without the right to create tables is fine as
/// long as the table is there.
pub async fn ensure_table(app_state: &web::Data<AppState>, schema: &crate::model::TableSchema) -> anyhow::Result<()> {
    let ds = SqlStore::new(app_state.db.clone(), app_state.db_type.as_str().to_string());
    let mut why = String::new();
    for attempt in 0..5 {
        let (sql_table, sql_indexes) = generate_table(&ds, schema);
        let (ok, message) = execute_generate_table(schema.table.clone(), app_state, sql_table, sql_indexes).await;
        if ok || app_state.db.query(&format!("SELECT 1 AS x FROM {} WHERE 1 = 0", schema.table)).await.is_ok() {
            return Ok(());
        }
        why = message;
        // Another replica may be creating it right now.
        tokio::time::sleep(std::time::Duration::from_millis(200 << attempt)).await;
    }
    Err(anyhow!("could not create {}: {}", schema.table, why))
}

/// Tables that numbers, keys, approvals, the audit trail, files and messages rely on: without one
/// of them requests would fail later, one by one.
pub async fn ensure_system_tables(app_state: &web::Data<AppState>) -> anyhow::Result<()> {
    use crate::nocode::{approval, audit_seal, audit_trail, config_admin, idempotency, outbox, scheduler};
    let mut schemas = vec![idempotency::table_schema(), audit_trail::table_schema(), audit_seal::table_schema(), config_admin::table_schema(), outbox::table_schema()];
    schemas.extend([crate::api_keys::table_schema(), crate::files::table_schema(), scheduler::runs_table_schema()]);
    schemas.extend(approval::table_schemas());
    for schema in &schemas {
        ensure_table(app_state, schema).await?;
    }
    Ok(())
}

// ── Role seeding ──────────────────────────────────────────────────────────────

// /// Spawn a background task that seeds admin roles.
// ///
// /// Non-blocking — completes asynchronously after `main()` continues.
// pub async fn run_role_seeding(app_state: web::Data<AppState>, id_user_str: &str) {
//     let id_user: i64 = id_user_str.parse().unwrap_or(1);
//     let ds = SqlStore::new(app_state.db.clone(), app_state.db_type.as_str().to_string());
//     let routes_cl = CONFIG.routes.clone();

//     tokio::spawn(async move {
//         match generate_role_admin(&app_state, ds, id_user, routes_cl).await {
//             Ok(_) => log_output(
//                 "BOOT",
//                 "ROLE-SEED",
//                 "generate_role_admin",
//                 "completed".to_string(),
//                 true,
//             ),
//             Err(e) => log_output(
//                 "ERROR",
//                 "ROLE-SEED",
//                 "generate_role_admin",
//                 format!("{}", e),
//                 false,
//             ),
//         }
//     });
// }

/// Settings that are fine on a laptop and dangerous on a server.
pub fn security_warnings(state: &AppState) -> Vec<String> {
    let set = |name: &str| std::env::var(name).is_ok_and(|v| !v.trim().is_empty());
    let on = |name: &str| std::env::var(name).is_ok_and(|v| matches!(v.trim().to_lowercase().as_str(), "1" | "true" | "yes" | "on"));
    let mut out = Vec::new();
    if !state.require_auth {
        out.push("REQUIRE_AUTH=false: everyone who reaches this port may read and write everything".to_string());
    }
    if !state.whitelist_ips.is_empty() {
        out.push(format!("WHITE_LIST_IP: requests from {} need no token. An API key is safer", state.whitelist_ips.join(", ")));
    }
    if state.converter_token != crate::auth::ClaimsConverter::default() {
        if on("CONVERTER_JWT_INSECURE_SKIP_VERIFY") {
            out.push("CONVERTER_JWT_INSECURE_SKIP_VERIFY=true: the signature of tokens is not checked".to_string());
        } else if !set("CONVERTER_JWT_AUDIENCE") {
            out.push("CONVERTER_JWT_AUDIENCE is not set: tokens the issuer made for other applications are accepted".to_string());
        }
        if on("CONVERTER_SKIP_RULES") {
            out.push("CONVERTER_SKIP_RULES=true: rules.json does not apply to tokens of the external issuer".to_string());
        }
    }
    if on("ALLOW_ANY_ORIGINS") && !set("CORS_ALLOW_ORIGINS") {
        out.push("ALLOW_ANY_ORIGINS=true without CORS_ALLOW_ORIGINS: pages of every site may call the API".to_string());
    }
    out
}

/// Refuse keys an attacker could guess: signing tokens with a published example
/// value lets anyone log in as anyone.
pub fn check_key(name: &str, value: &str) -> Result<(), String> {
    const MIN_LEN: usize = 16;
    const PLACEHOLDERS: [&str; 6] = ["change", "replace_with", "your-", "your_", "placeholder", "example"];
    let lower = value.trim().to_ascii_lowercase();
    let problem = if lower.is_empty() {
        "is not set".to_string()
    } else if lower.len() < MIN_LEN {
        format!("is shorter than {} characters", MIN_LEN)
    } else if PLACEHOLDERS.iter().any(|p| lower.contains(p)) {
        "still holds an example value".to_string()
    } else {
        return Ok(());
    };
    Err(format!("{} {}. Generate one with `openssl rand -hex 32` or run `flx-nocode-api init`.", name, problem))
}

#[cfg(test)]
mod key_tests {
    use super::check_key;

    #[test]
    fn weak_keys_are_refused() {
        for v in ["", "  ", "short", "your-super-secret-key-change-this-in-production", "replace_with_a_long_random_secret"] {
            let e = check_key("SECRET_KEY", v).unwrap_err();
            assert!(e.starts_with("SECRET_KEY"), "{e}");
        }
        assert!(check_key("SECRET_KEY", "0123456789abcdef0123456789abcdef").is_ok());
    }
}

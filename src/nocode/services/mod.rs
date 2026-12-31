// Request path: a panic here would abort an in-flight request. Flagged as
// warnings now; promoted to `deny` once the remaining sites are cleaned up.
#![cfg_attr(not(test), warn(clippy::unwrap_used, clippy::expect_used))]
pub mod data_read_service;
pub mod data_update_service;
pub mod data_create_service;
pub mod data_delete_service;
pub mod data_trace_service;
pub mod data_import_service;
pub mod data_patch_service;
pub mod data_export_service;

use crate::model::WebResponse;
use serde_json::Value;

/// Build a failure `WebResponse` payload.
pub fn web_err(msg: impl Into<String>) -> WebResponse {
    WebResponse {
        success: false,
        message: msg.into(),
        total_data: 0,
        data: Value::Null,
    }
}

/// Returns the list of missing required query parameters (those prefixed with `*`)
/// from `params_map`. A parameter is considered missing when absent, JSON `null`,
/// or — for `Value::String` — empty/whitespace-only.
///
/// `parameters` is mutated in-place to strip the leading `*` from required names
/// so callers downstream can treat them as plain names.
pub fn collect_missing_required_params(
    parameters: &mut [String],
    params_map: &serde_json::Map<String, Value>,
) -> Vec<String> {
    let mut missing: Vec<String> = Vec::new();
    for param in parameters.iter_mut() {
        if let Some(name) = param.strip_prefix('*') {
            let present = match params_map.get(name) {
                None | Some(Value::Null) => false,
                Some(Value::String(s)) => !s.trim().is_empty(),
                Some(_) => true,
            };
            if !present {
                missing.push(name.to_string());
            } else {
                *param = name.to_string();
            }
        }
    }
    missing
}

/// Apply the entity's `strict_filters` policy to filter keys that would have no
/// effect: `Some(message)` when the request must be refused with 400. With
/// `strict_filters: false` the keys are only logged.
pub fn refuse_ignored_filters(
    table_schema: &crate::model::TableSchema,
    route: &str,
    keys: &[String],
) -> Option<String> {
    if keys.is_empty() {
        return None;
    }
    let message = format!("Filter not available on '{}': {}", route, keys.join(", "));
    if table_schema.strict_filters {
        return Some(message);
    }
    crate::log::log_output("WARN", "IGNORED FILTER", route, format!("{:?}", message), false);
    None
}

/// 403 for a request that filters or sorts by columns missing from the caller's `allowed_fields`.
pub fn refuse_hidden_columns(
    table_schema: &crate::model::TableSchema,
    params: &serde_json::Map<String, Value>,
    allowed: Option<&[String]>,
) -> Result<(), String> {
    match crate::nocode::repositories::data_read_repo::hidden_columns_used(table_schema, params, allowed) {
        hidden if hidden.is_empty() => Ok(()),
        hidden => Err(format!("Forbidden: field '{}' is not allowed for this role", hidden.join("', '"))),
    }
}

/// What makes a spreadsheet read a cell as a formula.
pub(crate) const FORMULA_START: [char; 6] = ['=', '+', '-', '@', '\t', '\r'];

/// Encrypted columns whose plaintext `claims` may read (`decrypt_roles`). Never the
/// user password, which older installations stored reversibly.
pub fn decryptable_columns<'a>(
    table_schema: &'a crate::model::TableSchema,
    claims: Option<&crate::auth::Claims>,
) -> Vec<&'a str> {
    let Some(claims) = claims else { return Vec::new() };
    table_schema
        .columns
        .iter()
        .filter(|c| c.encrypt && !(table_schema.table == "flx_users" && c.name == "password"))
        .filter(|c| c.decrypt_roles.iter().any(|r| r.trim() == "*" || claims.has_role(r)))
        .map(|c| c.name.as_str())
        .collect()
}

/// Replace the ciphertext of `columns` in `rows`. A value that cannot be decrypted
/// (written before encryption was enabled, or with another key) is left as it is.
pub fn decrypt_rows(key: &str, columns: &[&str], rows: &mut [Value]) {
    for row in rows.iter_mut().filter_map(Value::as_object_mut) {
        for col in columns {
            if let Some(Value::String(s)) = row.get_mut(*col)
                && let Ok(plain) = crate::crypt::decrypt_any(key, s)
            {
                *s = plain;
            }
        }
    }
}

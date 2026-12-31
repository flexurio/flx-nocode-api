use actix_multipart::Multipart;
use actix_web::{http::header, web, HttpResponse};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::Arc;
use chrono::Local;

use crate::AppState;
use crate::model::{TableSchema, WebResponse};
use crate::audit::{AuditEntry, write_audit};
use crate::auth::{check_access, get_user_info_from_token};
use crate::helpers::multipart_to_json;
use crate::log::log_output;
use crate::nocode::repositories::{data_export_repo, data_read_repo};

use once_cell::sync::Lazy;

/// Default and maximum row counts for an export (env `EXPORT_LIMIT_DEFAULT`,
/// `EXPORT_LIMIT_MAX`). Exports are fully materialised in memory, so the hard
/// cap is what bounds a single request's footprint.
static EXPORT_LIMIT_DEFAULT: Lazy<i32> = Lazy::new(|| {
    std::env::var("EXPORT_LIMIT_DEFAULT").ok().and_then(|s| s.parse().ok()).unwrap_or(10_000)
});
static EXPORT_LIMIT_MAX: Lazy<i32> = Lazy::new(|| {
    std::env::var("EXPORT_LIMIT_MAX").ok().and_then(|s| s.parse().ok()).unwrap_or(100_000).max(1)
});
/// How many exports may build at the same time (env `EXPORT_CONCURRENCY`).
/// Extra requests get 503 instead of stacking hundreds of MB of buffers.
static EXPORT_SLOTS: Lazy<tokio::sync::Semaphore> = Lazy::new(|| {
    let n: usize = std::env::var("EXPORT_CONCURRENCY").ok().and_then(|s| s.parse().ok()).unwrap_or(2);
    tokio::sync::Semaphore::new(n.max(1))
});

/// Make a client-supplied base filename safe for `Content-Disposition`.
fn safe_filename_base(raw: &str, fallback: &str) -> String {
    let cleaned: String = sanitize_filename::sanitize(raw)
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ' '))
        .collect();
    let trimmed = cleaned.trim().trim_matches('.');
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.chars().take(100).collect()
    }
}

#[allow(clippy::collapsible_if)]
pub async fn process_export_request(
    state: &web::Data<AppState>,
    route: &str,
    table_schema: &Arc<TableSchema>,
    parameters: Option<&web::Query<Value>>,
    multipart: Option<Multipart>,
    req: &actix_web::HttpRequest,
) -> HttpResponse {

    // Auth matches GET (read)
    let mut actor_id_opt: Option<String> = None;
    let mut field_filter: Option<Vec<String>> = None;
    let mut decrypt_columns: Vec<&str> = Vec::new();
    let mut caller = None;

    if !state.is_anonymous(route, "GET") {
        let claims = match get_user_info_from_token(req, state.clone()) {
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
        if let Err(e) = check_access(&claims, req) {
            return HttpResponse::Unauthorized().json(WebResponse {
                success: false,
                message: format!("Unauthorized: {}", e),
                total_data: 0,
                data: Value::Null,
            });
        }
        // A field hidden from `GET /<route>` stays hidden in its export.
        field_filter = crate::auth::intersect_fields(
            crate::auth::allowed_fields_for(&claims, req),
            crate::auth::allowed_fields_at(&claims, &format!("/{}", route), "GET"),
        );
        decrypt_columns = super::decryptable_columns(table_schema, Some(&claims));
        actor_id_opt = Some(claims.id.clone());
        caller = Some(claims);
    }

    // Merge parameters from URL query string and multipart body
    let mut merged_map: serde_json::Map<String, Value> = serde_json::Map::new();

    // 1. From URL query string
    let qs = req.query_string();
    if !qs.is_empty() {
        for (k, v) in url::form_urlencoded::parse(qs.as_bytes()) {
            merged_map.insert(k.to_string(), Value::String(v.to_string()));
        }
    }
    if let Some(q) = parameters {
        if let Some(obj) = q.as_object() {
            for (k, v) in obj {
                merged_map.insert(k.clone(), v.clone());
            }
        }
    }

    // 2. From multipart body if provided
    if let Some(mp) = multipart {
        // Without its filters the file would hold every row.
        let body_val = match multipart_to_json(mp, None).await {
            Ok(v) => v,
            Err(e) => return HttpResponse::BadRequest().json(super::web_err(format!("Failed to read the form: {}", e))),
        };
        if let Some(obj) = body_val.as_object() {
            for (k, v) in obj {
                merged_map.insert(k.clone(), v.clone());
            }
        }
    }

    let body_json = Value::Object(merged_map);

    // Export Config
    let mut export_type = body_json
        .get("type")
        .and_then(|v| match v {
            Value::String(s) => Some(s.as_str()),
            _ => None,
        })
        .unwrap_or("csv")
        .to_lowercase();
    if export_type != "xlsx" && export_type != "csv" { export_type = "csv".to_string(); }
    
    let filename_base = safe_filename_base(
        body_json.get("filename").and_then(|v| v.as_str()).unwrap_or(route),
        route,
    );

    // Schema Check
    if table_schema.table.is_empty() {
        return HttpResponse::FailedDependency().json(WebResponse {
            success: false,
            message: format!("Entity {} not found", route),
            total_data: 0,
            data: Value::Null,
        });
    }

    // AST Params
    let asked_limit = body_json
        .get("limit")
        .and_then(|v| match v {
            Value::Number(n) => n.as_i64().map(|i| i as i32),
            Value::String(s) => s.parse::<i32>().ok(),
            _ => None,
        })
        .map(|v| v.clamp(1, *EXPORT_LIMIT_MAX));
    let i_limit = asked_limit.unwrap_or((*EXPORT_LIMIT_DEFAULT).clamp(1, *EXPORT_LIMIT_MAX));

    // Bound concurrent exports; each one materialises its full result set.
    let _export_slot = match EXPORT_SLOTS.try_acquire() {
        Ok(permit) => permit,
        Err(_) => {
            return HttpResponse::ServiceUnavailable()
                .insert_header(("retry-after", "5"))
                .json(WebResponse {
                    success: false,
                    message: "Too many exports in progress, retry shortly".to_string(),
                    total_data: 0,
                    data: Value::Null,
                });
        }
    };

    let mut params_map = body_json.as_object().cloned().unwrap_or_default();
    let mut table_schema_get_params = table_schema.get.parameters.clone();

    // Required Params
    let missing_required =
        super::collect_missing_required_params(&mut table_schema_get_params, &params_map);
    if !missing_required.is_empty() {
        return HttpResponse::BadRequest().json(super::web_err(format!(
            "Required parameters missing: {}",
            missing_required.join(", ")
        )));
    }

    // Paging and output options are not filters; everything else means what it means on GET.
    for p in ["type", "filename", "page", "limit", "after", "count", "with_count", "redis"] {
        params_map.remove(p);
    }
    let ignored = data_read_repo::undeclared_filter_keys(table_schema, &params_map);
    if let Some(message) = super::refuse_ignored_filters(table_schema, route, &ignored) {
        return HttpResponse::BadRequest().json(super::web_err(message));
    }
    if let Err(e) = super::refuse_hidden_columns(table_schema, &params_map, field_filter.as_deref()) {
        return crate::error::ApiError::respond_message(&e);
    }
    let visible = data_read_repo::searchable_for(table_schema, field_filter.as_deref());
    let mut q = match data_read_repo::build_read_query(visible.as_ref().unwrap_or(table_schema), &params_map, state.db_type.as_str()) {
        Ok(plan) => plan.query,
        Err(e) => return HttpResponse::BadRequest().json(super::web_err(e)),
    };
    let list_path = format!("/{}", route);
    let endpoints = [(req.path(), req.method().as_str()), (list_path.as_str(), "GET")];
    if let Some(scope) = crate::nocode::row_scope::Scope::of(table_schema, caller.as_ref(), &endpoints) {
        scope.restrict(table_schema, &mut q);
    }
    q.with = match crate::nocode::report::source(table_schema, &params_map, caller.as_ref(), state.db_type.as_str()) {
        Ok(with) => with,
        Err(e) => return crate::error::ApiError::respond_message(&e),
    };
    let totals = crate::nocode::report::is_requested(&params_map);
    if totals && let Err(e) = crate::nocode::report::check_fields(&params_map, field_filter.as_deref()) {
        return crate::error::ApiError::respond_message(&e);
    }
    // One more, to know whether the file is complete.
    q.limit = Some(i_limit as u32 + 1);
    q.offset = None;

    // Execute
    let mut rows = match data_export_repo::execute_export_query(state, &q, route).await {
        Ok(r) => r,
        Err(e) => return crate::error::ApiError::respond_message(&e),
    };
    let truncated = rows.len() > i_limit as usize;
    if truncated && asked_limit.is_none() {
        return HttpResponse::BadRequest().json(super::web_err(format!(
            "More than {} rows match. Narrow the filter, or pass 'limit' (at most {}) to export the first rows",
            i_limit, *EXPORT_LIMIT_MAX
        )));
    }
    rows.truncate(i_limit as usize);
    super::decrypt_rows(&state.encrypt_key, &decrypt_columns, &mut rows);
    if let Some(allowed) = field_filter.as_ref().filter(|_| !totals) {
        let mut data = Value::Array(rows);
        crate::auth::retain_fields_on(allowed, &mut data);
        rows = match data {
            Value::Array(rows) => rows,
            _ => Vec::new(),
        };
    }

    // Transform rows: flatten nested JSON and stringified JSON into tabular columns
    let (headers, data_rows) = flatten_records_for_export(&rows);
    let text_columns = text_columns(&rows);

    let ts = Local::now().format("%Y%m%d-%H%M%S");
    // Building a workbook/CSV for up to EXPORT_LIMIT_MAX rows is pure CPU work:
    // run it on the blocking pool so this worker keeps serving other requests.
    let want_xlsx = export_type == "xlsx";
    let built = tokio::task::spawn_blocking(move || -> Result<(String, String, Vec<u8>), anyhow::Error> {
        Ok(if want_xlsx {
            let buf = write_xlsx(&headers, &data_rows, &text_columns)?;
            ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet".to_string(), "xlsx".to_string(), buf)
        } else {
            ("text/csv".to_string(), "csv".to_string(), write_csv(&headers, &data_rows)?)
        })
    })
    .await
    .map_err(anyhow::Error::from)
    .and_then(|r| r);
    let (content_type, file_ext, bytes) = match built {
        Ok(t) => t,
        Err(e) => {
            log_output("ERROR", "EXPORT", route, format!("Export build failed: {}", e), true);
            return HttpResponse::InternalServerError().json(super::web_err(format!("Export build failed: {}", e)));
        }
    };

     // Audit
     write_audit(&AuditEntry {
        at: Local::now().to_rfc3339(),
        actor_id: actor_id_opt.unwrap_or_default(),
        action: "EXPORT",
        route,
        id: None,
        ip: Some(crate::helpers::get_client_ip(req)).as_deref(),
    });

    let filename = format!("{}-{}.{}", filename_base, ts, file_ext);
    let content_type_header = match header::HeaderValue::from_str(&content_type) {
        Ok(v) => v,
        Err(e) => {
            log_output("WARN", "EXPORT", route, format!("Invalid content-type header: {} ({})", content_type, e), true);
            header::HeaderValue::from_static("application/octet-stream")
        }
    };
    let disposition_value = format!("attachment; filename=\"{}\"", filename);
    let content_disp_header = match header::HeaderValue::from_str(&disposition_value) {
        Ok(v) => v,
        Err(e) => {
            log_output("WARN", "EXPORT", route, format!("Invalid content-disposition header: {} ({})", disposition_value, e), true);
            header::HeaderValue::from_static("attachment")
        }
    };

    HttpResponse::Ok()
        .insert_header((header::CONTENT_TYPE, content_type_header))
        .insert_header((header::CONTENT_DISPOSITION, content_disp_header))
        .insert_header(("X-Export-Truncated", if truncated { "true" } else { "false" }))
        // XLSX is already deflate-compressed; skip the Compress middleware.
        .insert_header(header::ContentEncoding::Identity)
        .body(bytes)

}

/// A spreadsheet runs a cell that starts like a formula. An apostrophe makes it text; the import
/// takes it away again.
fn harmless_cell(cell: &str) -> std::borrow::Cow<'_, str> {
    let formula = cell.len() > 1 && cell.starts_with(super::FORMULA_START) && cell.parse::<f64>().is_err();
    if formula { format!("'{}", cell).into() } else { cell.into() }
}

pub fn write_csv(headers: &[String], rows: &[Vec<String>]) -> Result<Vec<u8>, anyhow::Error> {
    let mut wtr = csv::WriterBuilder::new()
        .has_headers(true)
        .from_writer(Vec::new());
    if !headers.is_empty() {
        wtr.write_record(headers)?;
    }
    for r in rows.iter() {
        wtr.write_record(r.iter().map(|cell| harmless_cell(cell).into_owned()))?;
    }
    wtr.flush()?;
    Ok(wtr.into_inner()?)
}

/// Truncates string to at most 32,767 characters safely on a valid UTF-8 boundary.
fn truncate_cell_str(s: &str) -> &str {
    const MAX_LEN: usize = 32_767;
    if s.len() <= MAX_LEN {
        s
    } else {
        let mut idx = MAX_LEN;
        while !s.is_char_boundary(idx) {
            idx -= 1;
        }
        &s[..idx]
    }
}

/// Columns that hold text: a code such as `1e5` or `12345678901234567890` is not a number.
/// Named by the part before the first dot of a header.
fn text_columns(rows: &[Value]) -> HashSet<String> {
    let mut out = HashSet::new();
    for (name, value) in rows.iter().filter_map(Value::as_object).flatten() {
        if value.as_str().is_some_and(|s| !s.trim_start().starts_with(['{', '['])) && !out.contains(name) {
            out.insert(name.clone());
        }
    }
    out
}

/// Helper to parse clean numbers without corrupting strings with leading zeros (e.g. phone numbers, postal codes).
fn try_parse_number(s: &str) -> Option<f64> {
    if s.is_empty() {
        return None;
    }
    let bytes = s.as_bytes();
    // Keep leading zero numbers like "0812...", "00123" as strings
    if bytes.len() > 1 && bytes[0] == b'0' && bytes[1] != b'.' {
        return None;
    }
    // Keep "+" prefixed strings (like telephone numbers) as strings
    if bytes[0] == b'+' {
        return None;
    }
    // Excel keeps 15 digits; a longer number stays exact as text.
    if bytes.iter().filter(|b| b.is_ascii_digit()).count() > 15 {
        return None;
    }
    s.parse::<f64>().ok().filter(|f| f.is_finite())
}

pub fn write_xlsx(headers: &[String], rows: &[Vec<String>], text_columns: &HashSet<String>) -> Result<Vec<u8>, anyhow::Error> {
    use rust_xlsxwriter::{Color, Format, Workbook};
    let mut workbook = Workbook::new();
    let worksheet = workbook.add_worksheet();

    const MAX_EXCEL_COLS: usize = 16_384;
    const MAX_EXCEL_ROWS: u32 = 1_048_576;

    if rows.len() as u32 >= MAX_EXCEL_ROWS || headers.len() > MAX_EXCEL_COLS {
        anyhow::bail!("{} rows and {} columns do not fit into a sheet, export as CSV", rows.len(), headers.len());
    }
    let col_count = headers.len();
    let is_text: Vec<bool> = headers.iter().map(|h| text_columns.contains(h.split('.').next().unwrap_or(h))).collect();
    let mut row_idx: u32 = 0;

    if col_count > 0 {
        let header_format = Format::new()
            .set_bold()
            .set_background_color(Color::RGB(0xF2F4F8));
        for (col, h) in headers.iter().take(col_count).enumerate() {
            let safe_header = truncate_cell_str(h);
            worksheet.write_string_with_format(row_idx, col as u16, safe_header, &header_format)?;
        }
        worksheet.set_freeze_panes(1, 0)?;
        row_idx += 1;
    }

    for r in rows.iter() {
        for (c, val) in r.iter().take(col_count).enumerate() {
            let col_idx = c as u16;
            if val.is_empty() {
                worksheet.write_blank(row_idx, col_idx, &Format::new())?;
            } else if is_text[c] {
                worksheet.write_string(row_idx, col_idx, truncate_cell_str(val))?;
            } else if val.eq_ignore_ascii_case("true") {
                worksheet.write_boolean(row_idx, col_idx, true)?;
            } else if val.eq_ignore_ascii_case("false") {
                worksheet.write_boolean(row_idx, col_idx, false)?;
            } else if let Some(num) = try_parse_number(val) {
                worksheet.write_number(row_idx, col_idx, num)?;
            } else {
                let safe_val = truncate_cell_str(val);
                worksheet.write_string(row_idx, col_idx, safe_val)?;
            }
        }
        row_idx += 1;
    }

    worksheet.autofit();

    let buf: Vec<u8> = workbook.save_to_buffer()?;
    Ok(buf)
}

/// Recursively flattens a `serde_json::Value` into dot-notated key-value string pairs.
pub fn flatten_json_value(prefix: &str, val: &Value, output: &mut Vec<(String, String)>) {
    match val {
        Value::Object(map) => {
            if map.is_empty() {
                if !prefix.is_empty() {
                    output.push((prefix.to_string(), String::new()));
                }
            } else {
                for (k, v) in map {
                    let new_key = if prefix.is_empty() {
                        k.clone()
                    } else {
                        format!("{}.{}", prefix, k)
                    };
                    flatten_json_value(&new_key, v, output);
                }
            }
        }
        Value::Array(arr) => {
            if arr.is_empty() {
                if !prefix.is_empty() {
                    output.push((prefix.to_string(), String::new()));
                }
            } else {
                let all_primitive = arr.iter().all(|item| !item.is_object() && !item.is_array());
                if all_primitive {
                    let joined = arr
                        .iter()
                        .map(|v| match v {
                            Value::String(s) => s.clone(),
                            Value::Number(n) => n.to_string(),
                            Value::Bool(b) => if *b { "1".to_string() } else { "0".to_string() },
                            Value::Null => String::new(),
                            other => other.to_string(),
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    output.push((prefix.to_string(), joined));
                } else {
                    for (i, item) in arr.iter().enumerate() {
                        let new_key = if prefix.is_empty() {
                            format!("{}", i)
                        } else {
                            format!("{}.{}", prefix, i)
                        };
                        flatten_json_value(&new_key, item, output);
                    }
                }
            }
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if ((trimmed.starts_with('{') && trimmed.ends_with('}'))
                || (trimmed.starts_with('[') && trimmed.ends_with(']')))
                && let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
                    && (parsed.is_object() || parsed.is_array()) {
                        flatten_json_value(prefix, &parsed, output);
                        return;
                    }
            output.push((prefix.to_string(), s.clone()));
        }
        Value::Number(n) => {
            output.push((prefix.to_string(), n.to_string()));
        }
        Value::Bool(b) => {
            output.push((prefix.to_string(), if *b { "1".into() } else { "0".into() }));
        }
        Value::Null => {
            output.push((prefix.to_string(), String::new()));
        }
    }
}

/// Flattens a list of JSON records into tabular headers and 2D string rows for export.
pub fn flatten_records_for_export(rows: &[Value]) -> (Vec<String>, Vec<Vec<String>>) {
    let mut flattened_rows: Vec<std::collections::HashMap<String, String>> = Vec::with_capacity(rows.len());
    let mut headers: Vec<String> = Vec::new();
    let mut seen_headers: HashSet<String> = HashSet::new();

    for row in rows {
        let mut row_pairs = Vec::new();
        if let Some(obj) = row.as_object() {
            for (k, v) in obj {
                flatten_json_value(k, v, &mut row_pairs);
            }
        } else {
            flatten_json_value("", row, &mut row_pairs);
        }

        let mut row_map = std::collections::HashMap::with_capacity(row_pairs.len());
        for (k, v) in row_pairs {
            if !seen_headers.contains(&k) {
                seen_headers.insert(k.clone());
                headers.push(k.clone());
            }
            row_map.insert(k, v);
        }
        flattened_rows.push(row_map);
    }

    let mut data_rows = Vec::with_capacity(flattened_rows.len());
    for row_map in flattened_rows {
        let mut line = Vec::with_capacity(headers.len());
        for h in &headers {
            line.push(row_map.get(h).cloned().unwrap_or_default());
        }
        data_rows.push(line);
    }

    (headers, data_rows)
}

#[cfg(test)]
mod tests {
    #[test]
    fn export_filename_is_sanitized() {
        assert_eq!(super::safe_filename_base("orders", "r"), "orders");
        assert_eq!(super::safe_filename_base("a\"b;c", "r"), "abc");
        assert_eq!(super::safe_filename_base("../../etc/passwd", "r"), "etcpasswd");
        assert_eq!(super::safe_filename_base("   ", "route"), "route");
        assert_eq!(super::safe_filename_base("\r\nX-Evil: 1", "r"), "X-Evil 1");
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn test_flatten_flat_json() {
        let rows = vec![
            json!({
                "id": 1,
                "name": "Alice",
                "is_active": true
            }),
            json!({
                "id": 2,
                "name": "Bob",
                "is_active": false
            }),
        ];

        let (headers, data_rows) = flatten_records_for_export(&rows);
        assert_eq!(headers, vec!["id", "name", "is_active"]);
        assert_eq!(data_rows.len(), 2);
        assert_eq!(data_rows[0], vec!["1", "Alice", "1"]);
        assert_eq!(data_rows[1], vec!["2", "Bob", "0"]);
    }

    #[test]
    fn test_flatten_nested_json_object() {
        let rows = vec![
            json!({
                "id": 1,
                "user": {
                    "name": "Alice",
                    "address": {
                        "city": "Jakarta",
                        "zip": "10110"
                    }
                }
            }),
            json!({
                "id": 2,
                "user": {
                    "name": "Bob",
                    "address": {
                        "city": "Bandung",
                        "zip": "40115"
                    }
                }
            }),
        ];

        let (headers, data_rows) = flatten_records_for_export(&rows);
        assert_eq!(headers, vec!["id", "user.name", "user.address.city", "user.address.zip"]);
        assert_eq!(data_rows.len(), 2);
        assert_eq!(data_rows[0], vec!["1", "Alice", "Jakarta", "10110"]);
        assert_eq!(data_rows[1], vec!["2", "Bob", "Bandung", "40115"]);
    }

    #[test]
    fn test_flatten_stringified_json() {
        let rows = vec![
            json!({
                "id": 1,
                "config": "{\"theme\": \"dark\", \"retries\": 3}"
            }),
            json!({
                "id": 2,
                "config": "{\"theme\": \"light\", \"retries\": 5}"
            }),
        ];

        let (headers, data_rows) = flatten_records_for_export(&rows);
        assert_eq!(headers, vec!["id", "config.theme", "config.retries"]);
        assert_eq!(data_rows[0], vec!["1", "dark", "3"]);
        assert_eq!(data_rows[1], vec!["2", "light", "5"]);
    }

    #[test]
    fn test_flatten_array_primitives() {
        let rows = vec![
            json!({
                "id": 1,
                "tags": ["admin", "developer", "tester"]
            }),
            json!({
                "id": 2,
                "tags": ["guest"]
            }),
        ];

        let (headers, data_rows) = flatten_records_for_export(&rows);
        assert_eq!(headers, vec!["id", "tags"]);
        assert_eq!(data_rows[0], vec!["1", "admin, developer, tester"]);
        assert_eq!(data_rows[1], vec!["2", "guest"]);
    }

    #[test]
    fn test_flatten_sparse_rows() {
        let rows = vec![
            json!({
                "id": 1,
                "profile": {
                    "email": "a@example.com"
                }
            }),
            json!({
                "id": 2,
                "profile": {
                    "phone": "0812345678"
                }
            }),
        ];

        let (headers, data_rows) = flatten_records_for_export(&rows);
        assert_eq!(headers, vec!["id", "profile.email", "profile.phone"]);
        assert_eq!(data_rows[0], vec!["1", "a@example.com", ""]);
        assert_eq!(data_rows[1], vec!["2", "", "0812345678"]);
    }

    #[test]
    fn test_write_xlsx_and_csv_with_flattened_data() {
        let rows = vec![
            json!({
                "id": 101,
                "customer": {
                    "name": "PT Maju Jaya",
                    "location": {
                        "city": "Surabaya"
                    }
                },
                "tags": ["corporate", "b2b"]
            }),
        ];

        let (headers, data_rows) = flatten_records_for_export(&rows);
        assert_eq!(headers, vec!["id", "customer.name", "customer.location.city", "tags"]);

        // Test CSV
        let csv_bytes = write_csv(&headers, &data_rows).expect("write_csv should succeed");
        let csv_str = String::from_utf8(csv_bytes).expect("Valid utf8 csv");
        assert!(csv_str.contains("customer.location.city"));
        assert!(csv_str.contains("Surabaya"));
        assert!(csv_str.contains("corporate, b2b"));

        // Test XLSX
        let xlsx_bytes = write_xlsx(&headers, &data_rows, &HashSet::new()).expect("write_xlsx should succeed");
        assert!(!xlsx_bytes.is_empty());
        // Verify ZIP header for XLSX
        assert_eq!(&xlsx_bytes[0..2], b"PK");

        // Verify with calamine (round-trip test)
        use calamine::{Data, Reader, Xlsx};
        let cursor = std::io::Cursor::new(xlsx_bytes);
        let mut workbook: Xlsx<std::io::Cursor<Vec<u8>>> =
            calamine::open_workbook_from_rs(cursor).expect("calamine should open generated XLSX");
        let sheet_names = workbook.sheet_names().to_owned();
        assert!(!sheet_names.is_empty());
        let range = workbook
            .worksheet_range(&sheet_names[0])
            .expect("worksheet range should be valid");

        // Header check
        let header_row: Vec<String> = range.rows().next().unwrap().iter().map(|c| c.to_string()).collect();
        assert_eq!(
            header_row,
            vec!["id", "customer.name", "customer.location.city", "tags"]
        );

        // Data row check
        let data_row: Vec<&Data> = range.rows().nth(1).unwrap().iter().collect();
        assert_eq!(data_row.len(), 4);
        // ID should be parsed as numeric
        match data_row[0] {
            Data::Int(n) => assert_eq!(*n, 101),
            Data::Float(f) => assert_eq!(*f, 101.0),
            other => panic!("Expected numeric cell for id, got {:?}", other),
        }
        assert_eq!(data_row[1].to_string(), "PT Maju Jaya");
        assert_eq!(data_row[2].to_string(), "Surabaya");
        assert_eq!(data_row[3].to_string(), "corporate, b2b");
    }

    #[test]
    fn test_write_xlsx_safe_truncation_large_cell() {
        // Create a huge string > 32,767 characters to verify safe truncation
        let huge_val = "x".repeat(40_000);
        let headers = vec!["id".to_string(), "payload".to_string()];
        let rows = vec![vec!["1".to_string(), huge_val]];

        let xlsx_bytes = write_xlsx(&headers, &rows, &HashSet::new()).expect("write_xlsx should handle huge string without error");
        assert!(!xlsx_bytes.is_empty());

        use calamine::{Reader, Xlsx};
        let cursor = std::io::Cursor::new(xlsx_bytes);
        let mut workbook: Xlsx<std::io::Cursor<Vec<u8>>> =
            calamine::open_workbook_from_rs(cursor).expect("calamine should open XLSX with truncated string");
        let sheet_names = workbook.sheet_names().to_owned();
        let range = workbook.worksheet_range(&sheet_names[0]).unwrap();
        let data_row = range.rows().nth(1).unwrap();
        let cell_str = data_row[1].to_string();
        assert_eq!(cell_str.len(), 32_767);
    }

    #[test]
    fn text_stays_text_in_a_sheet() {
        let rows = vec![json!({ "code": "12", "flag": "true", "price": "12345678901234567.89", "qty": 5 })];
        let (headers, data_rows) = flatten_records_for_export(&rows);
        let bytes = write_xlsx(&headers, &data_rows, &text_columns(&rows)).unwrap();
        use calamine::{Data, Reader, Xlsx};
        let mut book: Xlsx<_> = calamine::open_workbook_from_rs(std::io::Cursor::new(bytes)).unwrap();
        let range = book.worksheet_range(&book.sheet_names()[0]).unwrap();
        let row = range.rows().nth(1).unwrap();
        assert_eq!(row[..3], [Data::String("12".into()), Data::String("true".into()), Data::String("12345678901234567.89".into())]);
        assert_eq!(row[3], Data::Float(5.0));
    }

    #[test]
    fn test_try_parse_number_preserves_identifiers() {
        assert_eq!(try_parse_number("123"), Some(123.0));
        assert_eq!(try_parse_number("0"), Some(0.0));
        assert_eq!(try_parse_number("12.34"), Some(12.34));
        // Leading zero numbers must NOT be parsed as numbers (preserve phone numbers & codes)
        assert_eq!(try_parse_number("0812345678"), None);
        assert_eq!(try_parse_number("0012"), None);
        // '+' prefix must NOT be parsed as number
        assert_eq!(try_parse_number("+62812345"), None);
        // Regular text
        assert_eq!(try_parse_number("hello"), None);
        assert_eq!(try_parse_number(""), None);
    }

    #[test]
    fn test_write_xlsx_boolean_and_empty() {
        let headers = vec!["is_active".to_string(), "is_deleted".to_string(), "note".to_string()];
        let rows = vec![vec!["true".to_string(), "false".to_string(), "".to_string()]];

        let xlsx_bytes = write_xlsx(&headers, &rows, &HashSet::new()).expect("write_xlsx should succeed with bool and empty");
        use calamine::{Data, Reader, Xlsx};
        let cursor = std::io::Cursor::new(xlsx_bytes);
        let mut workbook: Xlsx<std::io::Cursor<Vec<u8>>> = calamine::open_workbook_from_rs(cursor).unwrap();
        let range = workbook.worksheet_range(&workbook.sheet_names()[0]).unwrap();
        let data_row = range.rows().nth(1).unwrap();

        assert_eq!(data_row[0], Data::Bool(true));
        assert_eq!(data_row[1], Data::Bool(false));
        assert_eq!(data_row[2], Data::Empty);
    }
}


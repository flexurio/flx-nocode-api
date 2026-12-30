use actix_multipart::Multipart;
use actix_web::{http::header, web, HttpResponse};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::Arc;
use chrono::Local;

use crate::AppState;
use crate::model::{ParamJoin, TableSchema, WebResponse};
use crate::audit::{AuditEntry, write_audit};
use crate::auth::{check_access, get_user_info_from_token};
use crate::helpers::{multipart_to_json, split_column_operator};
use crate::log::log_output;
use crate::nocode::repositories::data_export_repo;
use crate::storage::ast::{Filter as QF, Query as QQ, Val as QV, Expr as QE}; // Removed Join import if unused
// JoinKind unused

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

// Helper to parse primitive to QV (Same as get, maybe verify if we can share this?)
// Leaving here to decouple from get service details.
fn to_val(s: &str) -> QV {
    if s.eq_ignore_ascii_case("true") { return QV::Bool(true); }
    if s.eq_ignore_ascii_case("false") { return QV::Bool(false); }
    if let Ok(i) = s.parse::<i64>() { return QV::I64(i); }
    if let Ok(f) = s.parse::<f64>() { return QV::F64(f); }
    QV::Str(s.to_string())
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

    if state.require_auth && !state.is_public_route(route) {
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
        actor_id_opt = Some(claims.id);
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
        if let Ok(body_val) = multipart_to_json(mp).await {
            if let Some(obj) = body_val.as_object() {
                for (k, v) in obj {
                    merged_map.insert(k.clone(), v.clone());
                }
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
    let i_limit = body_json
        .get("limit")
        .and_then(|v| match v {
            Value::Number(n) => n.as_i64().map(|i| i as i32),
            Value::String(s) => s.parse::<i32>().ok(),
            _ => None,
        })
        .map(|v| v.clamp(1, *EXPORT_LIMIT_MAX))
        .unwrap_or((*EXPORT_LIMIT_DEFAULT).clamp(1, *EXPORT_LIMIT_MAX));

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

    let mut is_deleted_at = true;
    let params_map = body_json.as_object().cloned().unwrap_or_default();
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

    // Filters this endpoint would not apply: undeclared keys, plus `?filter=` and
    // `col->*` wildcards, which only `GET /<route>` implements.
    let mut ignored = crate::nocode::repositories::data_read_repo::undeclared_filter_keys(table_schema, &params_map);
    ignored.retain(|k| k != "type" && k != "filename");
    ignored.extend(
        params_map
            .iter()
            .filter(|(k, v)| {
                (k.as_str() == "filter" && v.as_str() != Some(""))
                    || (k.contains("->") && !ignored.contains(k) && !table_schema_get_params.contains(k))
            })
            .map(|(k, _)| k.clone())
            .collect::<Vec<_>>(),
    );
    if let Some(message) = super::refuse_ignored_filters(table_schema, route, &ignored) {
        return HttpResponse::BadRequest().json(super::web_err(message));
    }

    // Build AST Logic (shared with GET, adapted)
    let mut order_col_ast = table_schema.get.order_by.join(", ");
    let mut order_type_ast = "ASC".to_string();
    let mut paramjoins_ast: Vec<ParamJoin> = Vec::new();

    // `table_schema_get_params` has the `*` of required names stripped.
    for p in &table_schema_get_params {
        let v_opt = if p.contains("paramjoin") {
            params_map.get(p).and_then(|vv| vv.as_str())
        } else { None };
        if let Some(v) = v_opt {
             paramjoins_ast.push(ParamJoin { name: p.replace(".eq", ""), value: v.to_string() });
        }
        if p.contains("deleted_at") && params_map.contains_key(p) {
             is_deleted_at = false;
        }
    }

    let mut filters: Vec<QF> = Vec::new();
    for param in &table_schema_get_params {
         if let Some(value) = params_map.get(param) {
             let value_str = value.as_str().unwrap_or("").to_string();
             match param.as_str() {
                 "sort" => {
                      if !value_str.is_empty() {
                           let sanitized: String = value_str
                                .chars()
                                .filter(|c| c.is_alphanumeric() || *c == '.' || *c == ',' || *c == ' ' || *c == '_' || *c == '-')
                                .collect();
                           order_col_ast = sanitized;
                      }
                 }
                 "ascending" => {
                      order_type_ast = if value_str.eq_ignore_ascii_case("true") { "ASC".into() } else { "DESC".into() };
                 }
                 "limit" | "page" => {}
                 p if p.contains("paramjoin") => {}
                 "search" => {
                      if !value_str.is_empty() {
                           let mut ors: Vec<QF> = Vec::new();
                           for column in table_schema.primary_key.columns.iter() {
                                let col = if column.contains('.') { column.clone() } else { format!("{}.{}", table_schema.table, column) };
                                ors.push(QF::ILike(col, format!("%{}%", value_str)));
                           }
                           for index in table_schema.indexes.iter() {
                                for column in index.columns.iter() {
                                     let col = if column.contains('.') { column.clone() } else { format!("{}.{}", table_schema.table, column) };
                                     ors.push(QF::ILike(col, format!("%{}%", value_str)));
                                }
                           }
                           if !ors.is_empty() { filters.push(QF::Or(ors)); }
                      }
                 }
                 p if p.contains('|') => {
                      if value_str.is_empty() { continue; }
                      let mut ors: Vec<QF> = Vec::new();
                      for part in p.split('|') {
                           let (column, operator, val) = split_column_operator(part, &table_schema.table, &value_str);
                           // Logic copied from export.rs
                           let f = build_filter_clause(&column, &operator, &val, &value_str);
                           ors.push(f);
                      }
                      if !ors.is_empty() { filters.push(QF::Or(ors)); }
                 }
                 _ => {
                      if value_str.is_empty() { continue; }
                      let (column, operator, val) = split_column_operator(param, &table_schema.table, &value_str);
                      if operator == "is" {
                           if value_str.eq_ignore_ascii_case("NULL") { filters.push(QF::IsNull(column)); }
                           else if value_str.eq_ignore_ascii_case("NOT NULL") { filters.push(QF::IsNotNull(column)); }
                           else { filters.push(QF::Eq(column, to_val(&val))); }
                      } else {
                           let f = build_filter_clause(&column, &operator, &val, &value_str);
                           filters.push(f);
                      }
                 }
             }
         }
    }

    if is_deleted_at {
         filters.push(QF::IsNull(format!("{}.deleted_at", table_schema.table)));
    }

    // Project, Join, Group, Limit
    let mut q = QQ::from(table_schema.table.clone()).select(table_schema.get.columns.clone());
    if !filters.is_empty() { q = q.r#where(QF::And(filters)); }

    // Order By
    apply_order_by(&mut q, &order_col_ast, &order_type_ast, table_schema);

    // JOINs
    if !table_schema.get.join_tables.is_empty() {
         for j in &table_schema.get.join_tables {
             let mut logical = j.logical.clone();
             for pj in &paramjoins_ast {
                 let safe_val: String = pj.value.chars().filter(|c| c.is_alphanumeric() || *c == '_' || *c == '.').collect();
                 logical = logical.replace(&pj.name, &safe_val);
             }
             if j.type_join.eq_ignore_ascii_case("left") {
                 q = q.join_left_expr(j.table.clone(), QE::Raw(logical));
             } else {
                 q = q.join_inner_expr(j.table.clone(), QE::Raw(logical));
             }
         }
    }

     if !table_schema.get.column_groups.is_empty() {
         q = q.group_by(table_schema.get.column_groups.clone());
    }
    if !table_schema.get.having.is_empty() {
        let hv: Vec<QE> = table_schema.get.having.iter().cloned().map(QE::Raw).collect();
        q = q.having_expr(hv);
    }
    q = q.limit(i_limit as u32);

    // Execute
    let rows = match data_export_repo::execute_export_query(state, &q, route).await {
         Ok(r) => r,
         Err(e) => return HttpResponse::InternalServerError().json(WebResponse { success: false, message: e, total_data: 0, data: Value::Null })
    };

    // Transform rows: flatten nested JSON and stringified JSON into tabular columns
    let (headers, data_rows) = flatten_records_for_export(&rows);


    let ts = Local::now().format("%Y%m%d-%H%M%S");
    // Building a workbook/CSV for up to EXPORT_LIMIT_MAX rows is pure CPU work:
    // run it on the blocking pool so this worker keeps serving other requests.
    let want_xlsx = export_type == "xlsx";
    let route_owned = route.to_string();
    let built = tokio::task::spawn_blocking(move || -> (String, String, Vec<u8>) {
        if want_xlsx {
            match write_xlsx(&headers, &data_rows) {
                Ok(buf) => return (
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet".to_string(),
                    "xlsx".to_string(),
                    buf,
                ),
                Err(e) => log_output(
                    "WARN",
                    "EXPORT",
                    &route_owned,
                    format!("XLSX generation failed, falling back to CSV: {}", e),
                    true,
                ),
            }
        }
        let buf = write_csv(&headers, &data_rows).unwrap_or_default();
        ("text/csv".to_string(), "csv".to_string(), buf)
    })
    .await;
    let (content_type, file_ext, bytes) = match built {
        Ok(t) => t,
        Err(e) => {
            return HttpResponse::InternalServerError().json(WebResponse {
                success: false,
                message: format!("Export build failed: {}", e),
                total_data: 0,
                data: Value::Null,
            })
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
        // XLSX is already deflate-compressed; skip the Compress middleware.
        .insert_header(header::ContentEncoding::Identity)
        .body(bytes)

}

// Helper function to keep main logic cleaner
fn build_filter_clause(column: &str, operator: &str, val: &str, value_str: &str) -> QF {
      match operator {
        "=" => {
            let val_trim = value_str.trim();
            if val_trim.starts_with('[') && val_trim.ends_with(']') {
                if let Ok(arr) = serde_json::from_str::<Vec<serde_json::Value>>(val_trim) {
                    let vs = arr.into_iter().map(|x| json_val_to_qv(&x)).collect();
                    QF::In(column.to_string(), vs)
                } else { QF::Eq(column.to_string(), to_val(val)) }
            } else if value_str.contains(',') {
                let vs = value_str.split(',').map(|s| to_val(s.trim())).collect();
                QF::In(column.to_string(), vs)
            } else { QF::Eq(column.to_string(), to_val(val)) }
        }
        "<" => QF::Lt(column.to_string(), to_val(val)),
        "<=" => QF::Lte(column.to_string(), to_val(val)),
        ">" => QF::Gt(column.to_string(), to_val(val)),
        ">=" => QF::Gte(column.to_string(), to_val(val)),
        "like" => QF::ILike(column.to_string(), val.to_string()),
        "nin" => {
             let val_trim = value_str.trim();
             if val_trim.starts_with('[') && val_trim.ends_with(']') {
                  if let Ok(arr) = serde_json::from_str::<Vec<serde_json::Value>>(val_trim) {
                      let vs = arr.into_iter().map(|x| json_val_to_qv(&x)).collect();
                      QF::NotIn(column.to_string(), vs)
                  } else { QF::NotIn(column.to_string(), vec![to_val(val)]) }
             } else if value_str.contains(',') {
                  let vs = value_str.split(',').map(|s| to_val(s.trim())).collect();
                  QF::NotIn(column.to_string(), vs)
             } else { QF::NotIn(column.to_string(), vec![to_val(val)]) }
        }
        "between" => {
            let val_trim = value_str.trim();
             if val_trim.starts_with('[') && val_trim.ends_with(']') {
                 if let Ok(arr) = serde_json::from_str::<Vec<serde_json::Value>>(val_trim) {
                     if arr.len() == 2 {
                         QF::Between(column.to_string(), json_val_to_qv(&arr[0]), json_val_to_qv(&arr[1]))
                     } else { QF::Eq(column.to_string(), to_val(val)) }
                 } else { QF::Eq(column.to_string(), to_val(val)) }
             } else if value_str.contains(',') {
                 let mut parts = value_str.split(',').map(|s| s.trim().to_string());
                 let a = parts.next().unwrap_or_default();
                 let b = parts.next().unwrap_or_default();
                 QF::Between(column.to_string(), to_val(&a), to_val(&b))
             } else { QF::Eq(column.to_string(), to_val(val)) }
        }
        "is" => {
             if val.eq_ignore_ascii_case("NULL") { QF::IsNull(column.to_string()) }
             else if val.eq_ignore_ascii_case("NOT NULL") { QF::IsNotNull(column.to_string()) }
             else { QF::Eq(column.to_string(), to_val(val)) }
        }
        _ => QF::Eq(column.to_string(), to_val(val)),
    }
}

fn json_val_to_qv(v: &serde_json::Value) -> QV {
    match v {
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() { QV::I64(i) }
            else if let Some(f) = n.as_f64() { QV::F64(f) } else { QV::Str(n.to_string()) }
        }
        serde_json::Value::Bool(b) => QV::Bool(*b),
        serde_json::Value::String(s) => QV::Str(s.clone()),
        serde_json::Value::Null => QV::Null,
        other => QV::Str(other.to_string()),
    }
}


fn apply_order_by(q: &mut QQ, order_col_ast: &str, order_type_ast: &str, table_schema: &TableSchema) {
    let mut allowed_unqualified: HashSet<String> = HashSet::new();
    for c in table_schema.get.columns.iter() {
        let s = c.trim();
        if let Some((left, _right_alias_lc)) = s.to_lowercase().split_once(" as ") {
             if let Some((_l, alias_actual)) = s.split_once(" as ").or(s.split_once(" AS ")) {
                 allowed_unqualified.insert(alias_actual.trim().to_string());
             }
             let left_orig = &s[..left.len()];
             let base = left_orig.rsplit('.').next().unwrap_or(left_orig).trim();
             if !base.is_empty() { allowed_unqualified.insert(base.to_string()); }
        } else {
             let base = s.rsplit('.').next().unwrap_or(s).trim();
             if !base.is_empty() { allowed_unqualified.insert(base.to_string()); }
        }
    }
    for idx in table_schema.indexes.iter() {
         for c in idx.columns.iter() {
             let base = c.rsplit('.').next().unwrap_or(c).trim();
             if !base.is_empty() { allowed_unqualified.insert(base.to_string()); }
         }
    }
    for j in table_schema.get.join_tables.iter() {
         for c in j.columns.iter() {
             let base = c.rsplit('.').next().unwrap_or(c).trim();
             if !base.is_empty() { allowed_unqualified.insert(base.to_string()); }
         }
    }

    let global_asc = order_type_ast.eq_ignore_ascii_case("ASC");
    let mut any_order = false;
    for token in order_col_ast.split(',') {
        let raw = token.trim();
        if raw.is_empty() { continue; }
        let mut col_str = raw;
        let mut asc_opt: Option<bool> = None;
        if let Some(stripped) = raw.strip_prefix('-') {
             col_str = stripped.trim();
             asc_opt = Some(false);
        } else if let Some((name, dir)) = raw.rsplit_once(' ') {
             let d = dir.trim().to_ascii_lowercase();
             if d == "asc" || d == "desc" {
                 col_str = name.trim();
                 asc_opt = Some(d == "asc");
             }
        }
        let unqualified = col_str.rsplit('.').next().unwrap_or(col_str).trim();
        if !allowed_unqualified.contains(unqualified) { continue; }
        let asc = asc_opt.unwrap_or(global_asc);
        q.sort.push(crate::storage::ast::Sort { field: col_str.to_string(), asc });
        any_order = true;
    }
    if !any_order {
         for col in table_schema.get.order_by.iter() {
             let col_trim = col.trim();
             if col_trim.is_empty() { continue; }
             let unqualified = col_trim.rsplit('.').next().unwrap_or(col_trim);
             if allowed_unqualified.contains(unqualified) || allowed_unqualified.contains(col_trim) {
                 q.sort.push(crate::storage::ast::Sort { field: col_trim.to_string(), asc: global_asc });
             }
         }
    }
}

pub fn write_csv(headers: &[String], rows: &[Vec<String>]) -> Result<Vec<u8>, anyhow::Error> {
    let mut wtr = csv::WriterBuilder::new()
        .has_headers(true)
        .from_writer(Vec::new());
    if !headers.is_empty() {
        wtr.write_record(headers)?;
    }
    for r in rows.iter() {
        wtr.write_record(r)?;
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
    if let Ok(i) = s.parse::<i64>() {
        return Some(i as f64);
    }
    s.parse::<f64>().ok().filter(|f| f.is_finite())
}

pub fn write_xlsx(headers: &[String], rows: &[Vec<String>]) -> Result<Vec<u8>, anyhow::Error> {
    use rust_xlsxwriter::{Color, Format, Workbook};
    let mut workbook = Workbook::new();
    let worksheet = workbook.add_worksheet();

    const MAX_EXCEL_COLS: usize = 16_384;
    const MAX_EXCEL_ROWS: u32 = 1_048_576;

    let col_count = std::cmp::min(headers.len(), MAX_EXCEL_COLS);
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
        if row_idx >= MAX_EXCEL_ROWS {
            break;
        }
        for (c, val) in r.iter().take(col_count).enumerate() {
            let col_idx = c as u16;
            if val.is_empty() {
                worksheet.write_blank(row_idx, col_idx, &Format::new())?;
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
        let xlsx_bytes = write_xlsx(&headers, &data_rows).expect("write_xlsx should succeed");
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

        let xlsx_bytes = write_xlsx(&headers, &rows).expect("write_xlsx should handle huge string without error");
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

        let xlsx_bytes = write_xlsx(&headers, &rows).expect("write_xlsx should succeed with bool and empty");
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


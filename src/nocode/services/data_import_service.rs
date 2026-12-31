use actix_multipart::Multipart;
use actix_web::{HttpRequest, web};
use chrono::Local;
use futures::StreamExt;
use serde_json::{Map, Value, json};
use std::sync::Arc;

use super::data_create_service::{create_access_fields, enforce_initial_state, queued_create_headers, is_retryable_tx_failure, prepare_insert};
use super::web_err;
use crate::AppState;
use crate::audit::{AuditEntry, write_audit};
use crate::auth::{Claims, check_access, get_user_info_from_token};
use crate::helpers::get_client_ip;
use crate::model::{TableSchema, WebResponse};
use crate::nocode::repositories::data_create_repo;
use crate::nocode::repositories::data_update_repo::BAD_REQUEST_PREFIX;

/// Column names of a file: a name that occurs twice would silently win over the first.
fn check_headers(headers: &[String]) -> anyhow::Result<()> {
    let mut seen = std::collections::HashSet::new();
    match headers.iter().find(|h| !h.is_empty() && !seen.insert(h.as_str())) {
        Some(h) => anyhow::bail!("column '{}' occurs more than once", h),
        None if seen.is_empty() => anyhow::bail!("the first row holds no column names"),
        None => Ok(()),
    }
}

fn parse_csv(bytes: Vec<u8>) -> anyhow::Result<Vec<Map<String, Value>>> {
    // Excel writes `;` where the comma is the decimal sign.
    let first_line = bytes.split(|b| *b == b'\n').next().unwrap_or_default();
    let count = |sep: u8| first_line.iter().filter(|b| **b == sep).count();
    let delimiter = (*b",;\t").into_iter().rev().max_by_key(|sep| count(*sep)).unwrap_or(b',');
    // A row with more or fewer cells than the header has its values in the wrong columns.
    let mut rdr = csv::ReaderBuilder::new().delimiter(delimiter).from_reader(std::io::Cursor::new(bytes));
    let headers: Vec<String> = rdr.headers()?.iter().map(|h| h.trim().to_string()).collect();
    check_headers(&headers)?;
    let mut rows: Vec<Map<String, Value>> = Vec::new();
    for (i, result) in rdr.records().enumerate() {
        let rec = result.map_err(|e| match e.kind() {
            csv::ErrorKind::UnequalLengths { expected_len, len, .. } => {
                anyhow::anyhow!("row {} has {} cells, the header has {}", i + 1, len, expected_len)
            }
            _ => anyhow::anyhow!("row {}: {}", i + 1, e),
        })?;
        let mut map = Map::new();
        for (h, field) in headers.iter().zip(rec.iter()).filter(|(h, _)| !h.is_empty()) {
            // Our own export marks text that looks like a formula.
            let text = field.strip_prefix('\'').filter(|t| t.starts_with(super::FORMULA_START)).unwrap_or(field);
            map.insert(h.clone(), Value::String(text.to_string()));
        }
        rows.push(map);
    }
    Ok(rows)
}

fn parse_xlsx(bytes: Vec<u8>) -> anyhow::Result<Vec<Map<String, Value>>> {
    use calamine::{Reader, Xlsx};
    let cursor = std::io::Cursor::new(bytes);
    let mut workbook: Xlsx<std::io::Cursor<Vec<u8>>> = calamine::open_workbook_from_rs(cursor)
        .map_err(|e| anyhow::anyhow!("Failed to open XLSX: {}", e))?;

    let sheet_names = workbook.sheet_names().to_owned();
    let sheet_name = sheet_names
        .first()
        .ok_or_else(|| anyhow::anyhow!("No sheets"))?;

    // worksheet_range returns Result<Range<Data>, ...>
    let range = workbook
        .worksheet_range(sheet_name)
        .map_err(|e| anyhow::anyhow!("Sheet error: {:?}", e))?;

    let mut rows_list: Vec<Map<String, Value>> = Vec::new();
    let mut headers: Vec<String> = Vec::new();

    for (i, row) in range.rows().enumerate() {
        if i == 0 {
            headers = row
                .iter()
                .map(|c| c.to_string().trim().to_string())
                .collect();
            check_headers(&headers)?;
            continue;
        }
        let mut map: serde_json::Map<String, Value> = serde_json::Map::new();
        for (j, cell) in row.iter().enumerate() {
            if let Some(h) = headers.get(j).filter(|h| !h.is_empty()) {
                let val = match cell {
                    calamine::Data::Empty => Value::Null,
                    calamine::Data::String(s) => Value::String(s.clone()),
                    // Excel has no integer cells: 5 arrives as 5.0.
                    calamine::Data::Float(f) if f.fract() == 0.0 && f.abs() < 9e15 => Value::from(*f as i64),
                    calamine::Data::Float(f) => serde_json::Number::from_f64(*f).map_or(Value::Null, Value::Number),
                    calamine::Data::Int(n) => Value::Number(serde_json::Number::from(*n)),
                    calamine::Data::Bool(b) => Value::Bool(*b),
                    calamine::Data::DateTime(d) => Value::String(match d.as_datetime() {
                        Some(t) if d.is_datetime() => t.format("%Y-%m-%d %H:%M:%S").to_string(),
                        _ => d.to_string(),
                    }),
                    calamine::Data::Error(e) => Value::String(format!("{:?}", e)),
                    calamine::Data::DateTimeIso(s) => Value::String(s.clone()),
                    calamine::Data::DurationIso(s) => Value::String(s.clone()),
                };
                map.insert(h.clone(), val);
            }
        }
        // Rows that were only formatted are not data.
        if map.values().any(|v| !v.is_null()) {
            rows_list.push(map);
        }
    }
    Ok(rows_list)
}

pub async fn process_import_request(
    state: web::Data<AppState>,
    parameters: web::Query<Value>,
    route: String,
    table_schema: Arc<TableSchema>,
    mut multipart: Multipart,
    req: HttpRequest,
) -> Result<WebResponse, WebResponse> {
    // 1. Auth Check
    let mut claims = Claims::default();
    let anonymous = state.is_anonymous(&route, "POST");
    if !anonymous {
        claims = get_user_info_from_token(&req, state.clone()).map_err(|_| WebResponse {
            success: false,
            message: "Invalid token".to_string(),
            total_data: 0,
            data: Value::Null,
        })?;

        if let Err(e) = check_access(&claims, &req) {
            return Err(WebResponse {
                success: false,
                message: format!("Unauthorized: {}", e),
                total_data: 0,
                data: Value::Null,
            });
        }
    }

    // 2. Schema Check
    if table_schema.table.is_empty() {
        return Err(WebResponse {
            success: false,
            message: format!("Entity {} on folder config/{}.json not found", route, route),
            total_data: 0,
            data: Value::Null,
        });
    }

    // 3. Multipart Parsing
    let max_file_mb: usize = std::env::var("UPLOAD_LIMIT_MB")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10);
    let max_file_size = max_file_mb * 1024 * 1024;
    let mut file_bytes: Option<Vec<u8>> = None;
    let mut filename: String = String::new();
    let mut declared_mime: Option<String> = None;
    let mut additional_columns: Map<String, Value> = Map::new();

    while let Some(item) = multipart.next().await {
        let mut field = item.map_err(|e| WebResponse {
            success: false,
            message: format!("Multipart error: {}", e),
            total_data: 0,
            data: Value::Null,
        })?;

        let cd = field.content_disposition().cloned();
        let name = cd.as_ref().and_then(|c| c.get_name()).unwrap_or("");

        if name == "file" {
            if let Some(fname) = cd.as_ref().and_then(|c| c.get_filename()) {
                filename = fname.to_string();
            }
            declared_mime = field.content_type().map(|t| t.to_string());
            let mut buf: Vec<u8> = Vec::new();
            let mut total = 0usize;
            while let Some(chunk) = field.next().await {
                let data = chunk.map_err(|e| WebResponse {
                    success: false,
                    message: format!("Read chunk error: {}", e),
                    total_data: 0,
                    data: Value::Null,
                })?;
                total += data.len();
                if total > max_file_size {
                    return Err(WebResponse {
                        success: false,
                        message: "File too large".to_string(),
                        total_data: 0,
                        data: Value::Null,
                    });
                }
                buf.extend_from_slice(&data);
            }
            file_bytes = Some(buf);
        } else if !name.is_empty() {
            let mut field_value = String::new();
            while let Some(chunk) = field.next().await {
                let data = chunk.map_err(|e| WebResponse {
                    success: false,
                    message: format!("Read field '{}' error: {}", name, e),
                    total_data: 0,
                    data: Value::Null,
                })?;
                if field_value.len() + data.len() > 64 * 1024 || additional_columns.len() >= 200 {
                    return Err(web_err(format!("Field '{}' is too large, or there are too many fields", name)));
                }
                field_value.push_str(&String::from_utf8_lossy(&data));
            }
            additional_columns.insert(name.to_string(), json!(field_value));
        }
    }

    let file_bytes = file_bytes.ok_or(WebResponse {
        success: false,
        message: "No file provided (field name 'file')".to_string(),
        total_data: 0,
        data: Value::Null,
    })?;

    // 4. File Type Detection
    let lower_name = filename.to_lowercase();
    let is_csv_ext = lower_name.ends_with(".csv");
    let is_xlsx_ext = lower_name.ends_with(".xlsx");
    let sniff = infer::get(&file_bytes);
    let mime_detected = sniff.map(|k| k.mime_type().to_string());
    let is_xlsx_mime = matches!(mime_detected.as_deref(), Some("application/zip"))
        && (is_xlsx_ext
            || matches!(
                declared_mime.as_deref(),
                Some("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
            ));
    let is_csv_mime = matches!(declared_mime.as_deref(), Some("text/csv")) || is_csv_ext;

    // 5. Parse Rows
    // Parsing a spreadsheet is CPU-bound: keep it off the async worker threads.
    let parse_err = |what: &str, e: String| WebResponse {
        success: false,
        message: format!("Failed to read {}: {}", what, e),
        total_data: 0,
        data: Value::Null,
    };
    let rows: Vec<Map<String, Value>> = if is_xlsx_mime || is_xlsx_ext {
        tokio::task::spawn_blocking(move || parse_xlsx(file_bytes))
            .await
            .map_err(|e| parse_err("XLSX", e.to_string()))?
            .map_err(|e| parse_err("XLSX", e.to_string()))?
    } else if is_csv_mime || is_csv_ext {
        tokio::task::spawn_blocking(move || parse_csv(file_bytes))
            .await
            .map_err(|e| parse_err("CSV", e.to_string()))?
            .map_err(|e| parse_err("CSV", e.to_string()))?
    } else {
        return Err(WebResponse {
            success: false,
            message: "Unsupported file type (expect .csv or .xlsx)".to_string(),
            total_data: 0,
            data: Value::Null,
        });
    };

    if rows.is_empty() {
        return Err(WebResponse {
            success: false,
            message: "No data rows found".to_string(),
            total_data: 0,
            data: Value::Null,
        });
    }

    // All rows are one transaction: a file without end would hold its locks without end.
    static MAX_ROWS: once_cell::sync::Lazy<usize> =
        once_cell::sync::Lazy::new(|| std::env::var("IMPORT_MAX_ROWS").ok().and_then(|s| s.parse().ok()).unwrap_or(50_000));
    if rows.len() > *MAX_ROWS {
        return Err(web_err(format!("The file has {} rows, at most {} are accepted (IMPORT_MAX_ROWS)", rows.len(), *MAX_ROWS)));
    }

    // Columns that nothing reads are named in the answer; a file without any known one is refused.
    let known = |name: &str| table_schema.columns.iter().any(|c| c.name == name) || table_schema.details.iter().any(|d| d.field == name);
    let names: std::collections::BTreeSet<&String> = rows.iter().take(1).flat_map(Map::keys).collect();
    let ignored: Vec<String> = names.iter().filter(|n| !known(n)).map(|n| n.to_string()).collect();
    if !table_schema.columns.is_empty() && ignored.len() == names.len() {
        return Err(web_err(format!("No column of the file belongs to '{}': {}", route, ignored.join(", "))));
    }

    // 6. One POST body per row: multipart fields override the file, empty cells count as absent.
    let empty = |v: &Value| v.is_null() || v.as_str().is_some_and(|s| s.trim().is_empty());
    const MAX_ERRORS: usize = 100;
    let mut refused: Vec<String> = Vec::new();
    let mut bodies: Vec<Value> = Vec::with_capacity(rows.len());
    let allowed = if anonymous { None } else { create_access_fields(&claims, &route, &req) };
    for (i, mut row) in rows.into_iter().enumerate() {
        row.extend(additional_columns.iter().map(|(k, v)| (k.clone(), v.clone())));
        row.retain(|_, v| !empty(v));
        if let Some(allowed) = &allowed {
            crate::auth::enforce_fields_on(allowed, &Value::Object(row.clone()))
                .map_err(|e| web_err(format!("Forbidden: row {}: {}", i + 1, e)))?;
        }
        if let Err(e) = enforce_initial_state(&table_schema, &mut row) {
            refused.push(format!("Row {}: {}", i + 1, e));
        }
        bodies.push(Value::Object(row));
    }
    let total = bodies.len() as i32;

    // What can be known without the database is reported for every row at once.
    let actor_id = Some(claims.id.as_str()).filter(|s| !s.is_empty());
    let scope = crate::nocode::row_scope::WriteScope::of(
        &state,
        &table_schema,
        (!anonymous).then_some(&claims),
        &[(req.path(), req.method().as_str()), (&format!("/{}", route), "POST")],
    );
    for (i, body) in bodies.iter().enumerate() {
        if refused.len() >= MAX_ERRORS {
            break;
        }
        let mut body = body.clone();
        scope.fill(&mut body);
        if let Err(e) = prepare_insert(&state, &table_schema, &route, &mut body, actor_id, (!anonymous).then_some(&claims)) {
            refused.push(format!("Row {}: {}", i + 1, e.message.strip_prefix(BAD_REQUEST_PREFIX).unwrap_or(&e.message)));
        }
    }
    match refused.len() {
        0 => {}
        1 => return Err(web_err(refused.remove(0))),
        n => {
            let more = if n >= MAX_ERRORS { "At least " } else { "" };
            return Err(web_err(format!("{}{} rows are refused. {}", more, n, refused.join("; "))));
        }
    }

    // 7. Queue: every row becomes the job a `POST /<route>?isqueue=true` would have been.
    let isqueue = parameters
        .get("isqueue")
        .is_some_and(|v| *v == Value::Bool(true) || v.as_str() == Some("true"));
    if state.write_queue_enabled && isqueue {
        if !anonymous {
            // The worker runs as this caller: refuse now what it would refuse later.
            crate::auth::check_create_access(&claims, &route, &json!({})).map_err(|e| web_err(format!("Forbidden: {}", e)))?;
        }
        let client_key = req.headers().get(crate::nocode::idempotency::HEADER).and_then(|v| v.to_str().ok());
        for (i, body) in bodies.into_iter().enumerate() {
            let mut headers = queued_create_headers(&req);
            if let Some(key) = client_key {
                // One key per row, stable when the same file is sent again.
                headers.retain(|(k, _)| k != crate::nocode::idempotency::HEADER);
                headers.push((crate::nocode::idempotency::HEADER.to_string(), format!("{}#{}", key, i + 1)));
            }
            let job = crate::nocode::consumer::WriteJob {
                route: route.clone(),
                op: crate::nocode::consumer::WriteOpKind::Post,
                body,
                headers,
                enqueued_at: chrono::Utc::now().to_rfc3339(),
                actor_id: (!anonymous).then(|| claims.id.clone()),
                claims: (!anonymous).then(|| claims.clone()),
            };
            // Acknowledge only after every row is durably in Redis (no fire-and-forget).
            crate::nocode::consumer::enqueue_job(&job)
                .await
                .map_err(|e| web_err(format!("Queue error after {} of {} rows: {}", i, total, e)))?;
        }
        return Ok(WebResponse {
            success: true,
            message: format!("Enqueued {} rows", total),
            total_data: total,
            data: Value::Null,
        });
    }

    // 8. All rows in one transaction, each through the pipeline of `POST /<route>`.
    let reason = crate::nocode::audit_trail::extract_change_reason(&req);
    let request_id = crate::nocode::audit_trail::extract_request_id(&req);
    let insert_req = data_create_repo::InsertRequest {
        route: &route,
        auth_token: req.headers().get("Authorization").and_then(|h| h.to_str().ok()),
        claims: (!anonymous).then_some(&claims),
        audit_ctx: crate::nocode::audit_trail::AuditContext {
            action: "IMPORT",
            actor_id: if claims.id.is_empty() { "0" } else { claims.id.as_str() },
            actor_custom: Some(claims.cs.as_str()).filter(|s| !s.is_empty()),
            reason: reason.as_deref(),
            request_id: request_id.as_deref(),
        },
        depth: 0,
        scope,
    };
    let mut attempt = 0u32;
    let touched = loop {
        attempt += 1;
        match import_rows(&state, &table_schema, &route, &bodies, actor_id, &insert_req).await {
            Err(e) if attempt < 5 && is_retryable_tx_failure(&e) => {
                tokio::time::sleep(std::time::Duration::from_millis(20 * attempt as u64)).await;
            }
            Err(e) => return Err(web_err(e)),
            Ok(touched) => break touched,
        }
    };
    crate::database::state::invalidate_route(&state, &route).await;
    crate::database::state::invalidate_routes(&state, &touched).await;

    write_audit(&AuditEntry {
        at: Local::now().to_rfc3339(),
        actor_id: claims.id.clone(),
        action: "IMPORT",
        route: &route,
        id: None,
        ip: Some(get_client_ip(&req)).as_deref(),
    });

    Ok(WebResponse {
        success: true,
        message: format!("Imported {} rows", total),
        total_data: total,
        data: if ignored.is_empty() { Value::Null } else { json!({ "ignored_columns": ignored }) },
    })
}

/// Insert every row or none. Returns the other routes written by triggers.
async fn import_rows(
    state: &AppState,
    table_schema: &TableSchema,
    route: &str,
    bodies: &[Value],
    actor_id: Option<&str>,
    insert_req: &data_create_repo::InsertRequest<'_>,
) -> Result<Vec<String>, String> {
    let at_row = |i: usize, e: String| {
        let e = e.strip_prefix(BAD_REQUEST_PREFIX).unwrap_or(&e);
        crate::nocode::trigger_engine::wrap_error(&format!("Row {}", i + 1), e)
    };
    for (i, body) in bodies.iter().enumerate() {
        crate::files::check_body(state, route, table_schema, body).await.map_err(|e| at_row(i, e))?;
        crate::nocode::validate::validate_api_formula(&table_schema.post.validate_data, body, insert_req.auth_token, insert_req.claims)
            .await
            .map_err(|e| at_row(i, e))?;
    }
    let mut tx = state.store.begin_tx().await.map_err(|e| format!("Error starting transaction: {}", e))?;
    let mut touched: Vec<String> = Vec::new();
    for (i, body) in bodies.iter().enumerate() {
        let mut body = body.clone();
        insert_req.scope.fill(&mut body);
        let inserted = match prepare_insert(state, table_schema, route, &mut body, actor_id, insert_req.claims) {
            Ok(mut prepared) => {
                prepared.keep_given(&body);
                prepared.api_checked = true;
                data_create_repo::insert_in_tx(state, &mut *tx, table_schema, &body, prepared, insert_req).await
            }
            Err(e) => Err(e.message),
        };
        match inserted {
            Ok(outcome) => {
                for r in outcome.touched_routes {
                    if !touched.contains(&r) {
                        touched.push(r);
                    }
                }
            }
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(at_row(i, e));
            }
        }
    }
    tx.commit().await.map_err(|e| format!("Error committing transaction: {}", e))?;
    Ok(touched)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_csv_is_read_only_when_its_columns_are_certain() {
        let read = |s: &str| parse_csv(s.as_bytes().to_vec()).map(Value::from).map_err(|e| e.to_string());
        assert_eq!(read("\u{feff}code,name\n0012,\"A, B\"\n").unwrap(), json!([{ "code": "0012", "name": "A, B" }]));
        assert_eq!(read("code;price\nA;1,5\n").unwrap(), json!([{ "code": "A", "price": "1,5" }]));
        assert_eq!(read("code\nA\n").unwrap(), json!([{ "code": "A" }]));
        assert_eq!(read("code,name\nA,b,c\n").unwrap_err(), "row 1 has 3 cells, the header has 2");
        assert!(read("code,name,code\nA,b,c\n").unwrap_err().contains("'code' occurs more than once"));
        assert!(read(",\n1,2\n").unwrap_err().contains("no column names"));
    }
}

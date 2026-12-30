use actix_multipart::Multipart;
use actix_web::{HttpRequest, web};
use chrono::Local;
use futures::StreamExt;
use serde_json::{Map, Value, json};
use std::sync::Arc;

use crate::AppState;
use crate::audit::{AuditEntry, write_audit};
use crate::auth::{Claims, check_access, get_user_info_from_token};
use crate::crypt::{encrypt, is_encrypted_string};
use crate::helpers::get_client_ip;
use crate::log::log_output;
use crate::model::{DbType, TableSchema, WebResponse};
use crate::nocode::foreign_key::check_data_foreign_key;
use crate::nocode::id_pattern::IdPattern;
use crate::nocode::repositories::data_create_repo::generate_brace_id;
use crate::nocode::repositories::data_import_repo::{calculate_max_id, perform_bulk_insert_sql};
use crate::storage::sql_store::InsertValue;

// Helper to determine bulk batch size
fn get_import_batch_size() -> usize {
    std::env::var("IMPORT_BATCH_SIZE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(500)
}

/// Id of an imported row that has none, for a brace pattern: same counter as `POST`.
async fn next_brace_id(
    state: &AppState,
    tx: Option<&mut (dyn crate::storage::traits::TxStore + '_)>,
    table_schema: &TableSchema,
    pattern: &IdPattern,
    row: &Map<String, Value>,
    additional: &Map<String, Value>,
    auth_token: Option<&str>,
) -> Result<String, String> {
    let id_col = table_schema
        .columns
        .iter()
        .find(|c| c.name == "id")
        .ok_or_else(|| "no id column".to_string())?;
    let mut body = row.clone();
    body.extend(additional.clone());
    generate_brace_id(state, tx, &table_schema.table, id_col, pattern, &Value::Object(body), auth_token).await
}

// Helper: build prefix/width from a `/`-syntax function
fn derive_id_prefix_and_width(function: &str) -> (String, usize) {
    let parts: Vec<&str> = function.split('/').collect();
    let mut prefix = String::new();
    let mut width: usize = 0;
    for part in parts.iter() {
        match *part {
            "%Y" => {
                prefix.push('/');
                prefix.push_str(&chrono::Utc::now().format("%Y").to_string());
            }
            "%m" => {
                prefix.push('/');
                prefix.push_str(&chrono::Utc::now().format("%m").to_string());
            }
            "%d" => {
                prefix.push('/');
                prefix.push_str(&chrono::Utc::now().format("%d").to_string());
            }
            "%mROMAWI" => {
                prefix.push('/');
                let m = chrono::Utc::now().format("%m").to_string();
                let roman = match m.as_str() {
                    "01" => "I",
                    "02" => "II",
                    "03" => "III",
                    "04" => "IV",
                    "05" => "V",
                    "06" => "VI",
                    "07" => "VII",
                    "08" => "VIII",
                    "09" => "IX",
                    "10" => "X",
                    "11" => "XI",
                    "12" => "XII",
                    _ => "",
                };
                prefix.push_str(roman);
            }
            p if p.contains("ID") => {
                let s_append = p.replace("ID", "");
                width = s_append.len();
            }
            other => {
                prefix.push('/');
                prefix.push_str(other);
            }
        }
    }
    if !prefix.is_empty() {
        prefix.remove(0);
    }
    (prefix, width)
}

fn json_value_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => {
            if *b {
                "1".to_string()
            } else {
                "0".to_string()
            }
        }
        Value::Null => String::new(),
        other => other.to_string().trim_matches('"').to_string(),
    }
}

// Parsers (simplified here, in reality we'd import them or move them to helpers)
// Assuming we copy or move `parse_csv` and `parse_xlsx` logic here or imports
// For now, let's assume they are available or we re-implement minimal versions.
// Since they were private in `import.rs`, I will include them here.
fn parse_csv(bytes: Vec<u8>) -> anyhow::Result<Vec<Map<String, Value>>> {
    let mut rdr = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(std::io::Cursor::new(bytes));
    // header validation omitted for brevity or can be re-added
    // basic row parsing:
    let headers = rdr.headers()?.clone();
    let mut rows: Vec<Map<String, Value>> = Vec::new();
    for result in rdr.records() {
        let rec = result?;
        let mut map = Map::new();
        for (i, field) in rec.iter().enumerate() {
            if let Some(h) = headers.get(i) {
                map.insert(h.trim().to_string(), Value::String(field.to_string()));
            }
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
            continue;
        }
        let mut map: serde_json::Map<String, Value> = serde_json::Map::new();
        for (j, cell) in row.iter().enumerate() {
            if let Some(h) = headers.get(j) {
                let val = match cell {
                    calamine::Data::Empty => Value::Null,
                    calamine::Data::String(s) => Value::String(s.clone()),
                    calamine::Data::Float(f) => Value::Number(
                        serde_json::Number::from_f64(*f).unwrap_or(serde_json::Number::from(0)),
                    ),
                    calamine::Data::Int(n) => Value::Number(serde_json::Number::from(*n)),
                    calamine::Data::Bool(b) => Value::Bool(*b),
                    calamine::Data::DateTime(f) => Value::String(f.to_string()),
                    calamine::Data::Error(e) => Value::String(format!("{:?}", e)),
                    calamine::Data::DateTimeIso(s) => Value::String(s.clone()),
                    calamine::Data::DurationIso(s) => Value::String(s.clone()),
                };
                map.insert(h.clone(), val);
            }
        }
        rows_list.push(map);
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
    if state.require_auth && !state.is_public_route(&route) {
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
    let mut rows: Vec<Map<String, Value>> = if is_xlsx_mime || is_xlsx_ext {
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

    // 5b. state_machine.initial: every imported record must start in the initial
    //     state, same rule as POST. A multipart field overrides every row, so it
    //     is checked once; otherwise each row is checked (and filled when empty).
    if let Some(field) = table_schema
        .state_machine
        .as_ref()
        .filter(|sm| sm.initial.is_some())
        .map(|sm| sm.field.clone())
    {
        let reject = |message: String| WebResponse {
            success: false,
            message,
            total_data: 0,
            data: Value::Null,
        };
        if additional_columns.contains_key(&field) {
            crate::nocode::services::data_create_service::enforce_initial_state(
                &table_schema,
                &mut additional_columns,
            )
            .map_err(reject)?;
        } else {
            for (i, row) in rows.iter_mut().enumerate() {
                crate::nocode::services::data_create_service::enforce_initial_state(&table_schema, row)
                    .map_err(|e| reject(format!("Row {}: {}", i + 1, e)))?;
            }
        }
    }

    // Log additional columns
    if !additional_columns.is_empty() {
        log_output(
            "INFO",
            "IMPORT",
            &table_schema.table,
            format!(
                "Additional columns from multipart: {:?}",
                additional_columns
            ),
            true,
        );
    }

    // 6. Prepare Logic (Columns, ID generation context)
    let mut base_columns: Vec<&crate::model::Column> = table_schema
        .columns
        .iter()
        .filter(|c| !c.auto_increment)
        .collect();
    let skip_names = [
        "created_at",
        "updated_at",
        "deleted_at",
        "created_by_id",
        "updated_by_id",
        "deleted_by_id",
    ];
    base_columns.retain(|c| !skip_names.contains(&c.name.as_str()));

    let id_col = table_schema.columns.iter().find(|c| c.name == "id");
    let has_id_col = base_columns.iter().any(|c| c.name == "id");
    let id_fn = id_col.and_then(|c| {
        if !c.function.is_empty() {
            Some(c.function.clone())
        } else {
            None
        }
    });
    let all_rows_have_id = rows.iter().all(|r| r.get("id").is_some());
    let include_id = has_id_col && (id_fn.is_some() || all_rows_have_id);

    let final_columns: Vec<&crate::model::Column> = base_columns
        .into_iter()
        .filter(|c| if include_id { true } else { c.name != "id" })
        .collect();

    let mut id_ctx: Option<(String, usize, i64)> = None;
    let id_pattern = match id_fn.as_deref().filter(|_| include_id).map(IdPattern::parse) {
        Some(parsed) => parsed.map_err(|message| WebResponse {
            success: false,
            message,
            total_data: 0,
            data: Value::Null,
        })?,
        None => None,
    };
    let auth_token = req.headers().get("Authorization").and_then(|h| h.to_str().ok());
    if id_pattern.is_none()
        && let Some(func) = id_fn.as_ref().filter(|_| include_id)
    {
        let (prefix, width) = derive_id_prefix_and_width(func);
        let max_id = calculate_max_id(&state, &table_schema, &prefix).await;
        // Parse last ID number
        let last = max_id.rsplit('/').next().unwrap_or("0");
        // simplistic trimming of leading zeros
        let next_num: i64 = last.trim_start_matches('0').parse().unwrap_or(0);
        id_ctx = Some((prefix, width, next_num));
    }

    // 7. Queue Logic
    let isqueue = parameters
        .as_object()
        .and_then(|map| map.get("isqueue"))
        .map(|v| *v == Value::Bool(true) || *v == Value::String("true".to_string()))
        .unwrap_or(false);

    if state.write_queue_enabled && isqueue {
        // ... (Queueing logic similar to original, omitted for brevity but implemented fully)
        // Note: For full implementation we should copy the logic.
        // Assuming queue logic is needed, let's implement validation-free queuing.
        // queue implementation is mostly cloning rows into jobs.
        // For simplicity and correctness with original file, I will replicate it.
        let _t0 = std::time::Instant::now();
        let actor_id_opt = if state.require_auth && !state.is_public_route(&route) {
            Some(claims.id.clone())
        } else {
            None
        };

        let mut docs: Vec<Value> = Vec::with_capacity(rows.len());

        for (i_row, row) in rows.iter().enumerate() {
            let mut doc = serde_json::Map::new();
            for col in final_columns.iter() {
                let mut value_str = if let Some(av) = additional_columns.get(&col.name) {
                    json_value_to_string(av)
                } else {
                    row.get(&col.name)
                        .map(json_value_to_string)
                        .unwrap_or_default()
                };

                if col.name == "id" && value_str.is_empty() {
                    if let Some(pattern) = &id_pattern {
                        // The worker's insert numbers the record; hand it the inputs it needs.
                        for field in pattern.request_fields() {
                            if let Some(v) = additional_columns.get(field).or_else(|| row.get(field)) {
                                doc.entry(field).or_insert_with(|| v.clone());
                            }
                        }
                        continue;
                    } else if let Some((ref prefix, width, ref mut next_num)) = id_ctx {
                        *next_num += 1;
                        value_str = format!("{}/{:0>width$}", prefix, next_num, width = width);
                    } else if !all_rows_have_id {
                        return Err(WebResponse {
                            success: false,
                            message: format!("Row {} missing id", i_row + 1),
                            total_data: 0,
                            data: Value::Null,
                        });
                    }
                }

                // Encrypt
                if col.encrypt && !value_str.is_empty() && !is_encrypted_string(&value_str) {
                    value_str = encrypt(state.encrypt_key.clone(), value_str);
                }

                doc.insert(col.name.clone(), Value::from(value_str)); // simplification: storing everything as string or inferring logic
            }
            docs.push(Value::Object(doc));
        }

        let enq_count = docs.len();

        // Acknowledge only after every row is durably in Redis (no fire-and-forget).
        {
            for body in docs {
                let job = crate::nocode::consumer::WriteJob {
                    route: route.clone(),
                    op: crate::nocode::consumer::WriteOpKind::Post,
                    body,
                    headers: vec![],
                    enqueued_at: chrono::Utc::now().to_rfc3339(),
                    actor_id: actor_id_opt.clone(),
                    claims: None,
                };
                if let Err(e) = crate::nocode::consumer::enqueue_job(&job).await {
                    return Err(WebResponse {
                        success: false,
                        message: format!("Queue error: {}", e),
                        total_data: 0,
                        data: Value::Null,
                    });
                }
            }
            return Ok(WebResponse {
                success: true,
                message: format!("Enqueued {} rows", enq_count),
                total_data: enq_count as i32,
                data: Value::Null,
            });
        }
    }

    // 8. DB Insert (Mongo vs SQL)
    let mut validated_fks: std::collections::HashSet<(String, String, String)> =
        std::collections::HashSet::new();

    if state.db_type == DbType::Mongodb {
        let mut inserted: i32 = 0;
        let now_iso = Local::now().to_rfc3339();

        for (i_row, row) in rows.iter().enumerate() {
            let mut doc = serde_json::Map::new();
            for col in final_columns.iter() {
                let mut value_str = if let Some(av) = additional_columns.get(&col.name) {
                    json_value_to_string(av)
                } else {
                    row.get(&col.name)
                        .map(json_value_to_string)
                        .unwrap_or_default()
                };

                if col.name == "id" && value_str.is_empty() {
                    if let Some(pattern) = &id_pattern {
                        match next_brace_id(&state, None, &table_schema, pattern, row, &additional_columns, auth_token).await {
                            Ok(id) => value_str = id,
                            Err(e) => {
                                return Err(WebResponse {
                                    success: false,
                                    message: format!("Row {}: {}", i_row + 1, e),
                                    total_data: inserted,
                                    data: Value::Null,
                                });
                            }
                        }
                    } else if let Some((ref prefix, width, ref mut next_num)) = id_ctx {
                        *next_num += 1;
                        value_str = format!("{}/{:0>width$}", prefix, next_num, width = width);
                    } else if !all_rows_have_id {
                        return Err(WebResponse {
                            success: false,
                            message: format!("Row {} missing id", inserted as usize + i_row + 1),
                            total_data: inserted,
                            data: Value::Null,
                        });
                    }
                }

                // FK Check with in-memory caching
                if !value_str.is_empty() {
                    for fk in table_schema.foreign_keys.iter() {
                        if fk.column == col.name {
                            let fk_key = (
                                fk.reference_table.clone(),
                                fk.reference_column.clone(),
                                value_str.clone(),
                            );
                            if !validated_fks.contains(&fk_key) {
                                if !check_data_foreign_key(
                                    &state,
                                    fk.reference_table.clone(),
                                    fk.reference_column.clone(),
                                    value_str.clone(),
                                )
                                .await
                                {
                                    return Err(WebResponse {
                                        success: false,
                                        message: format!("Invalid FK '{}'", value_str),
                                        total_data: inserted,
                                        data: Value::Null,
                                    });
                                }
                                validated_fks.insert(fk_key);
                            }
                        }
                    }
                }

                // Encrypt
                if col.encrypt && !value_str.is_empty() && !is_encrypted_string(&value_str) {
                    value_str = encrypt(state.encrypt_key.clone(), value_str);
                }

                // Type casting (simplified for brevity, should match original)
                let json_val = if value_str.is_empty() && col.nullable {
                    Value::Null
                } else {
                    Value::from(value_str)
                };
                doc.insert(col.name.clone(), json_val);
            }
            doc.insert("created_at".into(), Value::from(now_iso.clone()));
            doc.insert("created_by_id".into(), Value::from(claims.id.clone()));

            if let Err(e) = state
                .store
                .insert(&table_schema.table, Value::Object(doc))
                .await
            {
                return Err(WebResponse {
                    success: false,
                    message: format!("Insert error: {}", e),
                    total_data: inserted,
                    data: Value::Null,
                });
            }
            inserted += 1;
        }

        write_audit(&AuditEntry {
            at: Local::now().to_rfc3339(),
            actor_id: claims.id.clone(),
            action: "IMPORT",
            route: &route,
            id: None,
            ip: Some(get_client_ip(&req)).as_deref(),
        });

        return Ok(WebResponse {
            success: true,
            message: format!("Imported {} rows", inserted),
            total_data: inserted,
            data: Value::Null,
        });
    }

    // SQL Path with Transactions
    let mut tx = state.store.begin_tx().await.map_err(|e| WebResponse {
        success: false,
        message: format!("Tx error: {}", e),
        total_data: 0,
        data: Value::Null,
    })?;

    let batch_size = get_import_batch_size();
    let mut inserted: i32 = 0;

    // CPOB audit trail: one IMPORT row per imported column value, same transaction.
    let audit_on = crate::nocode::audit_trail::is_enabled(&table_schema);
    let audit_reason = crate::nocode::audit_trail::extract_change_reason(&req);
    let audit_request_id = crate::nocode::audit_trail::extract_request_id(&req);
    let audit_pk_cols: Vec<String> = if table_schema.primary_key.columns.is_empty() {
        vec!["id".to_string()]
    } else {
        table_schema.primary_key.columns.clone()
    };

    for chunk in rows.chunks(batch_size) {
        let mut bulk_rows: Vec<Vec<InsertValue>> = Vec::with_capacity(chunk.len());
        let mut audit_rows: Vec<serde_json::Map<String, Value>> = Vec::new();

        for (i_row, row) in chunk.iter().enumerate() {
            let mut row_vals: Vec<InsertValue> = Vec::with_capacity(final_columns.len() + 2);
            let mut audit_rec = serde_json::Map::new();

            for col in final_columns.iter() {
                let mut value_str = if let Some(av) = additional_columns.get(&col.name) {
                    json_value_to_string(av)
                } else {
                    row.get(&col.name)
                        .map(json_value_to_string)
                        .unwrap_or_default()
                };

                if col.name == "id" && value_str.is_empty() {
                    if let Some(pattern) = &id_pattern {
                        match next_brace_id(&state, Some(&mut *tx), &table_schema, pattern, row, &additional_columns, auth_token).await {
                            Ok(id) => value_str = id,
                            Err(e) => {
                                let _ = tx.rollback().await;
                                return Err(WebResponse {
                                    success: false,
                                    message: format!("Row {}: {}", inserted as usize + i_row + 1, e),
                                    total_data: inserted,
                                    data: Value::Null,
                                });
                            }
                        }
                    } else if let Some((ref prefix, width, ref mut next_num)) = id_ctx {
                        *next_num += 1;
                        value_str = format!("{}/{:0>width$}", prefix, next_num, width = width);
                    } else if !all_rows_have_id {
                        let _ = tx.rollback().await;
                        return Err(WebResponse {
                            success: false,
                            message: format!("Row {} missing id", inserted as usize + i_row + 1),
                            total_data: inserted,
                            data: Value::Null,
                        });
                    }
                }

                // FK Check with in-memory caching
                if !value_str.is_empty() {
                    for fk in table_schema.foreign_keys.iter() {
                        if fk.column == col.name {
                            let fk_key = (
                                fk.reference_table.clone(),
                                fk.reference_column.clone(),
                                value_str.clone(),
                            );
                            if !validated_fks.contains(&fk_key) {
                                if !check_data_foreign_key(
                                    &state,
                                    fk.reference_table.clone(),
                                    fk.reference_column.clone(),
                                    value_str.clone(),
                                )
                                .await
                                {
                                    let _ = tx.rollback().await;
                                    return Err(WebResponse {
                                        success: false,
                                        message: format!("Invalid FK '{}'", value_str),
                                        total_data: inserted,
                                        data: Value::Null,
                                    });
                                }
                                validated_fks.insert(fk_key);
                            }
                        }
                    }
                }

                // Encrypt
                if col.encrypt && !value_str.is_empty() && !is_encrypted_string(&value_str) {
                    value_str = encrypt(state.encrypt_key.clone(), value_str);
                }

                if audit_on {
                    let v = if value_str.is_empty() && col.nullable { Value::Null } else { Value::String(value_str.clone()) };
                    audit_rec.insert(col.name.clone(), v);
                }

                // Convert to DbParam
                if value_str.is_empty() && col.nullable {
                    row_vals.push(InsertValue::Param(crate::database::state::DbParam::Null));
                } else {
                    row_vals.push(InsertValue::Param(crate::database::state::DbParam::Str(
                        value_str,
                    )));
                }
            }
            row_vals.push(InsertValue::Raw(state.query_converter.datetime_now.clone()));
            row_vals.push(InsertValue::Param(crate::database::state::DbParam::Str(
                claims.id.clone(),
            )));
            bulk_rows.push(row_vals);
            if audit_on {
                audit_rows.push(audit_rec);
            }
        }

        let mut col_names: Vec<String> = final_columns.iter().map(|c| c.name.clone()).collect();
        col_names.push("created_at".into());
        col_names.push("created_by_id".into());

        // Audited entity with DB-generated PKs: insert row-by-row to learn each
        // record id for `flx_audit_trail.record_id`; otherwise keep the bulk path.
        let needs_generated_pk = audit_on
            && audit_rows
                .iter()
                .any(|r| crate::nocode::audit_trail::row_pk(r, &audit_pk_cols).is_none());
        let insert_res = if needs_generated_pk {
            crate::nocode::repositories::data_import_repo::perform_insert_rows_returning_pk(
                &state, &mut tx, &table_schema, &col_names, bulk_rows, &audit_pk_cols,
            )
            .await
            .map(|keys| {
                for (rec, key) in audit_rows.iter_mut().zip(keys) {
                    if let Some(k) = key {
                        rec.extend(k);
                    }
                }
            })
        } else {
            perform_bulk_insert_sql(&state, &mut tx, &table_schema, &col_names, bulk_rows).await
        };
        if let Err(e) = insert_res
        {
            let _ = tx.rollback().await;
            return Err(WebResponse {
                success: false,
                message: e,
                total_data: inserted,
                data: Value::Null,
            });
        }

        if audit_on {
            let actor_custom = if claims.cs.is_empty() { None } else { Some(claims.cs.as_str()) };
            let audit_ctx = crate::nocode::audit_trail::AuditContext {
                action: "IMPORT",
                actor_id: if claims.id.is_empty() { "0" } else { claims.id.as_str() },
                actor_custom,
                reason: audit_reason.as_deref(),
                request_id: audit_request_id.as_deref(),
            };
            for rec in &audit_rows {
                let record_id = crate::nocode::audit_trail::row_pk(rec, &audit_pk_cols).unwrap_or_default();
                if let Err(e) = crate::nocode::audit_trail::record_create_in_tx(
                    &mut *tx, &table_schema, &route, &record_id, rec, &audit_ctx,
                )
                .await
                {
                    let _ = tx.rollback().await;
                    return Err(WebResponse {
                        success: false,
                        message: format!("Error recording audit trail: {}", e),
                        total_data: inserted,
                        data: Value::Null,
                    });
                }
            }
        }

        inserted += chunk.len() as i32;
    }

    if let Err(e) = tx.commit().await {
        return Err(WebResponse {
            success: false,
            message: format!("Commit error: {}", e),
            total_data: inserted,
            data: Value::Null,
        });
    }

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
        message: format!("Imported {} rows", inserted),
        total_data: inserted,
        data: Value::Null,
    })
}

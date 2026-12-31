use actix_web::{web, HttpRequest, HttpResponse};
use serde_json::Value;
use std::sync::Arc;

use crate::AppState;
use crate::auth::{check_access, get_user_info_from_token};
use actix_web::http::header;
use crate::database::redis::{redis_get, redis_set, route_version};
use crate::database::state::{build_cache_key, CachedPage};
use crate::metrics::METRICS;
use crate::log::{log_output, log_output_lazy};
use crate::model::{TableSchema, WebResponse};
use crate::nocode::repositories::data_read_repo;
use crate::nocode::row_scope::Scope;

/// `Cache-Control` for a GET page of `schema`: an explicit lifetime when the
/// entity opts in (`http_cache_secs`), otherwise `no-cache` so clients keep the
/// body but revalidate with `If-None-Match` (answered with 304).
pub fn cache_control_for(schema: &TableSchema) -> String {
    if schema.http_cache_secs > 0 {
        format!("private, max-age={}, must-revalidate", schema.http_cache_secs)
    } else {
        "private, no-cache".to_string()
    }
}

/// `Link: </route?…&after=<cursor>>; rel="next"` so clients can prefetch the
/// next page while the user is still reading this one. `page` is dropped
/// (cursor pagination ignores it) and any previous `after` is replaced.
pub fn next_page_link(path: &str, query: &str, cursor: &str) -> String {
    let mut pairs: Vec<(String, String)> = url::form_urlencoded::parse(query.as_bytes())
        .filter(|(k, _)| k != "after" && k != "page")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    pairs.push(("after".to_string(), cursor.to_string()));
    let qs = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(pairs).finish();
    format!("<{}?{}>; rel=\"next\"", path, qs)
}

fn apply_page_headers(resp: &mut actix_web::HttpResponseBuilder, req: &HttpRequest, schema: &TableSchema, etag: &str, next_cursor: Option<&str>) {
    resp.insert_header((header::ETAG, etag.to_string()));
    resp.insert_header((header::CACHE_CONTROL, cache_control_for(schema)));
    resp.insert_header((header::VARY, "Authorization, Accept-Encoding"));
    if let Some(c) = next_cursor {
        resp.insert_header(("X-Next-Cursor", c.to_string()));
        resp.insert_header((header::LINK, next_page_link(req.path(), req.query_string(), c)));
    }
}

fn not_found(route: &str, id: &str) -> HttpResponse {
    HttpResponse::NotFound().json(super::web_err(format!("Record '{}' not found in '{}'", id, route)))
}

/// `GET /<route>` (`id` = `None`) and `GET /<route>/{id}`: same access rules,
/// projection, detail embedding and caching; a missing id answers 404.
pub async fn process_get_request(
    state: &web::Data<AppState>,
    parameters: &web::Query<Value>,
    route: &str,
    table_schema: &Arc<TableSchema>,
    id: Option<&str>,
    req: &HttpRequest,
) -> HttpResponse {
    // Role-specific projection from rules.json `allowed_fields` (None = no restriction).
    let mut field_filter: Option<Vec<String>> = None;
    let mut decrypt_columns: Vec<&str> = Vec::new();
    let mut caller = None;

    // Auth Check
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

        // NOTE: the cache key is intentionally NOT scoped to the user. Read results depend
        // on the caller only through its details and row scope (part of the key), and every
        // writer invalidates `flx:public:<route>*`; a per-user key was never
        // invalidated and served stale rows until the Redis TTL expired.
        if let Err(e) = check_access(&claims, req) {
            return HttpResponse::Unauthorized().json(WebResponse {
                success: false,
                message: format!("Unauthorized: {}", e),
                total_data: 0,
                data: Value::Null,
            });
        }
        field_filter = crate::auth::allowed_fields_for(&claims, req);
        decrypt_columns = super::decryptable_columns(table_schema, Some(&claims));
        caller = Some(claims);
    }
    let details = data_read_repo::detail_views(state, table_schema, caller.as_ref());
    // One record is among the rows the caller sees in the list.
    let list_path = format!("/{}", route);
    let scope = Scope::of(table_schema, caller.as_ref(), &[(req.path(), "GET"), (&list_path, "GET")]);

    // Schema Validations
    if table_schema.table.is_empty() {
        let message_error = format!(
            "ER01(nocode_get): Entity {} on folder config/{}.json not found",
            route, route
        );
        return HttpResponse::FailedDependency().json(WebResponse {
            success: false,
            message: message_error,
            total_data: 0,
            data: Value::Null,
        });
    }

    if table_schema.get.columns.is_empty() {
        let message_error = format!(
            "ER02(nocode_get): No columns defined for GET operation on entity {}",
            route
        );
        return HttpResponse::FailedDependency().json(WebResponse {
            success: false,
            message: message_error,
            total_data: 0,
            data: Value::Null,
        });
    }

    // Parameter parsing (one clone of the extractor; the map is then owned).
    let mut params_map = match parameters.clone().into_inner() {
        Value::Object(map) => map,
        _ => {
            return HttpResponse::BadRequest().json(WebResponse {
                success: false,
                message: "Invalid parameters format".to_string(),
                total_data: 0,
                data: Value::Null,
            });
        }
    };
    let mut table_schema_get_params = table_schema.get.parameters.clone();

    // Required Param Validation
    let mut missing_required =
        super::collect_missing_required_params(&mut table_schema_get_params, &params_map);
    if id.is_some() {
        // The path already supplies the primary key.
        missing_required.retain(|name| {
            let col = name.strip_suffix(".eq").unwrap_or(name);
            let col = col.strip_prefix(&format!("{}.", table_schema.table)).unwrap_or(col);
            !table_schema.primary_key.columns.iter().any(|pk| pk == col)
        });
    }
    if !missing_required.is_empty() {
        return HttpResponse::BadRequest().json(super::web_err(format!(
            "Required parameters missing: {}",
            missing_required.join(", ")
        )));
    }

    let mut pk_filter = None;
    if let Some(id) = id {
        match data_read_repo::pk_read_filter(table_schema, id) {
            Ok(Some(f)) => pk_filter = Some(f),
            Ok(None) => return not_found(route, id),
            Err(e) => return HttpResponse::BadRequest().json(super::web_err(e)),
        }
        // Paging has no meaning for a single record (`?page=2` would hide it).
        for p in ["page", "limit", "after", "count", "with_count"] {
            params_map.remove(p);
        }
    }

    // A filter that is not applied would return rows the client meant to exclude.
    let ignored = data_read_repo::undeclared_filter_keys(table_schema, &params_map);
    if let Some(message) = super::refuse_ignored_filters(table_schema, route, &ignored) {
        return HttpResponse::BadRequest().json(super::web_err(message));
    }

    if let Err(e) = super::refuse_hidden_columns(table_schema, &params_map, field_filter.as_deref()) {
        return crate::error::ApiError::respond_message(&e);
    }
    let visible = data_read_repo::searchable_for(table_schema, field_filter.as_deref()).map(Arc::new);
    let table_schema = visible.as_ref().unwrap_or(table_schema);

    // Totals have columns of their own: the columns they read are checked instead of trimmed.
    let mut trim = field_filter.clone();
    if crate::nocode::report::is_requested(&params_map) && id.is_none() {
        if let Err(e) = crate::nocode::report::check_fields(&params_map, field_filter.as_deref()) {
            return crate::error::ApiError::respond_message(&e);
        }
        trim = None;
    } else {
        params_map.remove("agg");
        params_map.remove("group_by");
    }

    // `?redis=` is a control parameter: honoured, then removed before planning.
    let isredis = match params_map.remove("redis") {
        Some(Value::Bool(b)) => b,
        Some(Value::String(s)) => {
            let s_lower = s.to_ascii_lowercase();
            s_lower == "true" || s_lower == "1" || s_lower == "yes"
        }
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        _ => false,
    };
    log_output_lazy("DEBUG", "ISREDIS", route, || format!("isredis: {}", isredis), true);

    // A role-specific projection or plaintext must never be served from, or written to, the shared cache.
    let use_cache = (isredis || table_schema.redis.ttl > 0) && field_filter.is_none() && decrypt_columns.is_empty();

    if use_cache {
        let version = route_version(route, state.is_cachedb).await;
        // Callers who see other details share no page.
        let mut key_params = params_map.clone();
        // These names are ours.
        key_params.retain(|k, _| !k.starts_with("__"));
        if !details.is_empty() {
            key_params.insert("__details".to_string(), Value::String(format!("{:?}", details)));
        }
        if let Some(scope) = &scope {
            key_params.insert("__scope".to_string(), Value::String(format!("{:?}", scope)));
        }
        if crate::nocode::report::is_personal(table_schema) {
            key_params.insert("__caller".to_string(), serde_json::to_value(&caller).unwrap_or_default());
        }
        // A route never contains '/', so by-id keys cannot collide with list keys.
        let key = match id {
            Some(id) => build_cache_key(&format!("{}/{}", route, Value::from(id)), version, &key_params),
            None => build_cache_key(route, version, &key_params),
        };
        let if_none_match = req
            .headers()
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());

        // Single-flight: concurrent requests for the same key share ONE loader
        // (L2 lookup, then DB). No stampede when a hot page expires.
        let st = state.clone();
        let route_s = route.to_string();
        let schema = table_schema.clone();
        let pm = params_map.clone();
        let who = caller.clone();
        let k2 = key.clone();
        let ttl = if table_schema.redis.ttl > 0 { table_schema.redis.ttl as usize } else { 300 };
        let loaded = state
            .l1_cache
            .try_get_with(key, async move {
                // Tier 2: Redis (bounded by REDIS_CACHE_TIMEOUT_MS; errors = miss).
                if st.is_cachedb {
                    match redis_get(&k2).await {
                        Ok(Some(raw)) => {
                            if let Some(page) = CachedPage::decode(raw) {
                                METRICS.record_cache_hit();
                                log_output_lazy("REDIS", "CACHE HIT", &route_s, || format!("Key: {}, Records: {}", k2, page.total_data), true);
                                return Ok::<CachedPage, String>(page);
                            }
                        }
                        Ok(None) => {}
                        Err(e) => log_output("ERROR", "CACHE READ", &route_s, format!("Redis error: {} - falling back to DB", e), false),
                    }
                }
                METRICS.record_cache_miss();

                let (rows, total, next_cursor) =
                    data_read_repo::fetch_dynamic_data(&st, &route_s, &schema, &pm, pk_filter, &details, scope.as_ref(), who.as_ref()).await?;
                let result = WebResponse {
                    success: true,
                    message: "Data found".to_string(),
                    total_data: total as i32,
                    data: Value::Array(rows),
                };
                let page = CachedPage::from_response(&result, next_cursor)
                    .ok_or_else(|| "Failed to serialize response".to_string())?;

                // Tier 2 write: never make the client wait for the Redis round-trip.
                if st.is_cachedb {
                    let payload = page.encode();
                    let route2 = route_s.clone();
                    tokio::spawn(async move {
                        if let Err(e) = redis_set(&k2, &payload, Some(ttl)).await {
                            log_output("ERROR", "CACHE WRITE", &route2, format!("Failed to cache: {}", e), false);
                        }
                    });
                }
                Ok(page)
            })
            .await;

        return match loaded {
            Ok(page) => {
                if let Some(id) = id && page.total_data == 0 {
                    return not_found(route, id);
                }
                if if_none_match.as_deref() == Some(page.etag.as_str()) {
                    let mut resp = HttpResponse::NotModified();
                    apply_page_headers(&mut resp, req, table_schema, &page.etag, page.next_cursor.as_deref());
                    return resp.finish();
                }
                let mut resp = HttpResponse::Ok();
                resp.insert_header((header::CONTENT_TYPE, "application/json"));
                apply_page_headers(&mut resp, req, table_schema, &page.etag, page.next_cursor.as_deref());
                // `Bytes` clone is a ref-count increment: no copy, no re-serialization.
                resp.body(page.body.clone())
            }
            Err(e) => crate::error::ApiError::respond_message(&e),
        };
    }

    // Uncached path (role-specific projection, or caching disabled for the entity).
    match data_read_repo::fetch_dynamic_data(state, route, table_schema, &params_map, pk_filter, &details, scope.as_ref(), caller.as_ref()).await {
        Ok((mut rows, total, next_cursor)) => {
            super::decrypt_rows(&state.encrypt_key, &decrypt_columns, &mut rows);
            if let Some(id) = id && rows.is_empty() {
                return not_found(route, id);
            }
            let mut data = Value::Array(rows);
            if let Some(allowed) = trim.as_deref() {
                crate::auth::retain_fields_on(allowed, &mut data);
            }
            let result = WebResponse {
                success: true,
                message: "Data found".to_string(),
                total_data: total as i32,
                data,
            };
            // Same conditional-request contract as the cached path: ETag + 304.
            let body = serde_json::to_vec(&result).unwrap_or_default();
            let etag = CachedPage::etag_for(&body);
            let if_none_match = req.headers().get(header::IF_NONE_MATCH).and_then(|v| v.to_str().ok());
            if if_none_match == Some(etag.as_str()) {
                let mut resp = HttpResponse::NotModified();
                apply_page_headers(&mut resp, req, table_schema, &etag, next_cursor.as_deref());
                return resp.finish();
            }
            let mut resp = HttpResponse::Ok();
            resp.insert_header((header::CONTENT_TYPE, "application/json"));
            apply_page_headers(&mut resp, req, table_schema, &etag, next_cursor.as_deref());
            resp.body(body)
        }
        Err(e) => crate::error::ApiError::respond_message(&e),
    }
}

#[cfg(test)]
mod http_cache_tests {
    use super::*;

    #[test]
    fn cache_control_reflects_entity_setting() {
        let mut t = TableSchema::default();
        assert_eq!(cache_control_for(&t), "private, no-cache");
        t.http_cache_secs = 300;
        assert_eq!(cache_control_for(&t), "private, max-age=300, must-revalidate");
    }

    #[test]
    fn next_link_replaces_cursor_and_drops_page() {
        let l = next_page_link("/orders", "limit=50&page=3&after=OLD&sort=-id", "NEW");
        assert_eq!(l, "</orders?limit=50&sort=-id&after=NEW>; rel=\"next\"");
        let l = next_page_link("/orders", "", "c/1+2");
        assert_eq!(l, "</orders?after=c%2F1%2B2>; rel=\"next\"");
    }
}

use actix_multipart::Multipart;
use base64::Engine;
use tokio::io::AsyncWriteExt;
use colored::Colorize;
use futures::StreamExt;
use once_cell::sync::Lazy;
use regex::Regex;
use serde_json::{json, Value};
use std::collections::HashSet;

use crate::{log::log_output, ISDEBUG};

// Env vars are loaded once at process start (dotenv in main()) and never change
// afterward, so resolve upload limits once instead of on every multipart request.
pub(crate) static UPLOAD_MAX_FILE_SIZE: Lazy<usize> = Lazy::new(|| {
    let mb: usize = std::env::var("UPLOAD_LIMIT_MB").ok().and_then(|s| s.parse().ok()).unwrap_or(10);
    mb * 1024 * 1024
});
static UPLOAD_MAX_FIELD_SIZE: Lazy<usize> = Lazy::new(|| {
    let kb: usize = std::env::var("UPLOAD_TEXT_LIMIT_KB").ok().and_then(|s| s.parse().ok()).unwrap_or(1024);
    kb * 1024
});
static UPLOAD_MAX_FILES: Lazy<usize> = Lazy::new(|| {
    std::env::var("UPLOAD_MAX_FILES").ok().and_then(|s| s.parse().ok()).unwrap_or(10)
});
static UPLOAD_MAX_FIELDS: Lazy<usize> = Lazy::new(|| {
    std::env::var("UPLOAD_MAX_FIELDS").ok().and_then(|s| s.parse().ok()).unwrap_or(200)
});
pub(crate) static UPLOAD_EXT_ALLOW: Lazy<Option<HashSet<String>>> = Lazy::new(|| {
    std::env::var("UPLOAD_EXT_ALLOW").ok().map(|v| {
        v.split(',')
            .filter_map(|s| {
                let t = s.trim().to_lowercase();
                if t.is_empty() { None } else { Some(t) }
            })
            .collect()
    })
});
// Trust X-Forwarded-For / X-Real-IP for client IP resolution (rate limiting, IP
// allowlists, audit). Off by default: without a reverse proxy in front, any
// client can put any address in these headers.
pub static TRUST_PROXY_HEADERS: Lazy<bool> = Lazy::new(|| {
    std::env::var("TRUST_PROXY_HEADERS")
        .map(|v| matches!(v.trim().to_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
});
/// Addresses / CIDR ranges of the reverse proxies (`TRUSTED_PROXIES`). Empty = the
/// directly connected peer is the only proxy.
static TRUSTED_PROXIES: Lazy<Vec<String>> = Lazy::new(|| {
    std::env::var("TRUSTED_PROXIES")
        .unwrap_or_default()
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
});

/// Does `ip` equal `rule` or fall inside it when `rule` is a CIDR range?
/// IPv4-mapped IPv6 addresses are compared as IPv4.
pub fn ip_matches(ip: &str, rule: &str) -> bool {
    use std::net::IpAddr;
    let parse = |s: &str| s.trim().parse::<IpAddr>().ok().map(|a| a.to_canonical());
    let (net, bits) = match rule.split_once('/') {
        Some((net, bits)) => match bits.trim().parse::<u32>() {
            Ok(b) => (net, Some(b)),
            Err(_) => return false,
        },
        None => (rule, None),
    };
    let same_prefix = |a: u128, b: u128, width: u32| {
        let bits = bits.unwrap_or(width);
        bits <= width && (bits == 0 || (a ^ b) >> (width - bits) == 0)
    };
    match (parse(ip), parse(net)) {
        (Some(IpAddr::V4(a)), Some(IpAddr::V4(b))) => same_prefix(a.to_bits().into(), b.to_bits().into(), 32),
        (Some(IpAddr::V6(a)), Some(IpAddr::V6(b))) => same_prefix(a.to_bits(), b.to_bits(), 128),
        _ => false,
    }
}

/// Client address behind trusted proxies. Each proxy appends the address it saw,
/// so the chain is read from the right: the first hop that is not one of our
/// proxies is the client. Everything left of it was written by the client.
fn resolve_client_ip(peer: &str, forwarded_for: &str, real_ip: Option<&str>, proxies: &[String]) -> String {
    let is_proxy = |ip: &str| proxies.iter().any(|p| ip_matches(ip, p));
    if !proxies.is_empty() && !is_proxy(peer) {
        return peer.to_string();
    }
    let mut hops = forwarded_for.split(',').map(str::trim).filter(|s| !s.is_empty()).rev().peekable();
    if hops.peek().is_none() {
        return real_ip.map(str::trim).filter(|s| !s.is_empty()).unwrap_or(peer).to_string();
    }
    let mut last = peer;
    for hop in hops {
        last = hop;
        if !is_proxy(hop) {
            break;
        }
    }
    last.to_string()
}

#[cfg(test)]
mod client_ip_tests {
    use super::{ip_matches, resolve_client_ip};

    #[test]
    fn cidr() {
        assert!(ip_matches("10.1.2.3", "10.0.0.0/8"));
        assert!(!ip_matches("11.1.2.3", "10.0.0.0/8"));
        assert!(ip_matches("10.1.2.3", "10.1.2.3"));
        assert!(ip_matches("::ffff:10.1.2.3", "10.1.2.3"));
        assert!(ip_matches("2001:db8::1", "2001:db8::/32"));
        assert!(ip_matches("1.2.3.4", "0.0.0.0/0"));
        assert!(!ip_matches("1.2.3.4", "1.2.3.4/33"));
        assert!(!ip_matches("unknown", "0.0.0.0/0"));
    }

    #[test]
    fn spoofed_hops_are_ignored() {
        let none: Vec<String> = vec![];
        assert_eq!(resolve_client_ip("10.0.0.1", "1.1.1.1, 9.9.9.9", None, &none), "9.9.9.9");
        let proxies = vec!["10.0.0.0/8".to_string()];
        assert_eq!(resolve_client_ip("10.0.0.1", "1.1.1.1, 9.9.9.9, 10.0.0.2", None, &proxies), "9.9.9.9");
        assert_eq!(resolve_client_ip("8.8.8.8", "1.1.1.1", Some("1.1.1.1"), &proxies), "8.8.8.8");
        assert_eq!(resolve_client_ip("10.0.0.1", "", Some("7.7.7.7"), &proxies), "7.7.7.7");
        assert_eq!(resolve_client_ip("10.0.0.1", "", None, &proxies), "10.0.0.1");
    }
}

pub fn cetak_label(host: String, port: u16) {
    // print version from cargo.toml

    println!("\n\nFlexurio ");

    println!(
        "Server started at http://{}:{}",
        host.green(),
        port.to_string().green()
    );
    if *ISDEBUG {
        println!("\n{}\n", "<   Running in DEBUG mode   >".on_red());
    }
}

// Whitelist of safe MIME prefixes
fn is_safe_mime_type(mime: &str) -> bool {
    // Common safe types: images, pdf, text, json, csv, excel openxml, zip
    let allowed = [
        "image/", // png, jpeg, gif, webp, svg+xml
        "application/pdf",
        "text/plain",
        "application/json",
        "text/csv",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "application/zip",
    ];
    allowed.iter().any(|p| {
        if p.ends_with('/') {
            mime.starts_with(p)
        } else {
            mime == *p
        }
    })
}

// create function to split column and operator
pub fn split_column_operator(key: &str, s_table: &str, value: &str) -> (String, String, String) {
    let parts: Vec<&str> = key.split('.').collect();
    let n = parts.len();
    // If key doesn't have expected pattern, fall back to s_table.key = value
    if n < 2 {
        let col = format!("{}.{}", s_table, key);
        return (col, "=".to_string(), value.to_string());
    }

    let mut column = parts[n - 2].to_string();
    let opertr = parts[n - 1].to_string();

    if n >= 3 {
        column = format!("{}.{}", parts[n - 3], column);
    } else {
        column = format!("{}.{}", s_table, column);
    }

    let operator = operator_query(&opertr);
    let operator = if operator.is_empty() { "=".to_string() } else { operator };

    let value = if operator.eq_ignore_ascii_case("like") {
        format!("%{}%", value)
    } else {
        value.to_string()
    };

    (column, operator, value)
}

/// Client IP of a request: the socket peer, or the address reported by a trusted
/// reverse proxy when `TRUST_PROXY_HEADERS=true` (see [`resolve_client_ip`]).
pub fn get_client_ip(req: &actix_web::HttpRequest) -> String {
    let peer = req.peer_addr().map(|a| a.ip().to_string()).unwrap_or_else(|| "unknown".to_string());
    if !*TRUST_PROXY_HEADERS {
        return peer;
    }
    // A client may send its own X-Forwarded-For line; the proxy's line comes last.
    let forwarded: Vec<&str> =
        req.headers().get_all("x-forwarded-for").filter_map(|h| h.to_str().ok()).collect();
    let real_ip = req.headers().get("x-real-ip").and_then(|h| h.to_str().ok());
    resolve_client_ip(&peer, &forwarded.join(","), real_ip, &TRUSTED_PROXIES)
}

/// HTTP client for calls configured in entity files (`API:` formulas, id endpoints):
/// bounded in time (`OUTBOUND_HTTP_TIMEOUT_SECS`, default 10) and never redirected,
/// so a target cannot bounce the caller's token to another host.
pub static OUTBOUND_HTTP: Lazy<reqwest::Client> = Lazy::new(|| {
    let secs = std::env::var("OUTBOUND_HTTP_TIMEOUT_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(10u64).max(1);
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(secs))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("HTTP client")
});

/// May a configured call go to `url`? `OUTBOUND_ALLOWED_HOSTS` (comma-separated, `*.example.com`
/// for every host below it) limits them; without it, every host may be called.
pub fn check_outbound(url: &str) -> Result<(), String> {
    static ALLOWED: Lazy<Vec<String>> = Lazy::new(|| {
        let hosts = std::env::var("OUTBOUND_ALLOWED_HOSTS").unwrap_or_default();
        hosts.split(',').map(|h| h.trim().to_ascii_lowercase()).filter(|h| !h.is_empty()).collect()
    });
    if ALLOWED.is_empty() || host_is_allowed(&ALLOWED, url) {
        return Ok(());
    }
    Err("The address of a configured call is not in OUTBOUND_ALLOWED_HOSTS".to_string())
}

fn host_is_allowed(allowed: &[String], url: &str) -> bool {
    let Some(host) = url::Url::parse(url).ok().and_then(|u| u.host_str().map(str::to_ascii_lowercase)) else { return false };
    allowed.iter().any(|a| match a.strip_prefix("*.") {
        Some(domain) => host.strip_suffix(domain).is_some_and(|h| h.ends_with('.')),
        None => *a == host,
    })
}

#[cfg(test)]
mod outbound_tests {
    #[test]
    fn only_listed_hosts() {
        let allowed = ["erp.local".to_string(), "*.example.com".to_string()];
        let ok = |url: &str| super::host_is_allowed(&allowed, url);
        assert!(ok("http://ERP.local:8080/x") && ok("https://api.example.com/"));
        assert!(!ok("https://example.com.evil.test/") && !ok("https://evilexample.com/") && !ok("http://169.254.169.254/") && !ok("http://erp.local@evil.test/"));
    }
}

pub fn operator_query(symbol: &str) -> String {
    let operator = match symbol {
        "eq" => "=",
        "like" => "like",
        "lt" => "<",
        "lte" => "<=",
        "gt" => ">",
        "gte" => ">=",
        "is" => "is",
        // new operators
        "nin" => "nin",
        "between" => "between",
        "ne" | "neq" => "<>",
        "in" => "in",
        "isnull" => "isnull",
        "notnull" | "isnotnull" => "notnull",
        "nlike" | "notlike" => "nlike",
        "ilike" => "ilike",
        "startswith" => "startswith",
        "endswith" => "endswith",
        "contains" => "contains",
        _ => "",
    };

    operator.to_string()
}

/// Every operator suffix accepted in `get.parameters` declarations, request query
/// params and `?filter=` JSON leaves. Kept in sync with `operator_query`.
pub const SUPPORTED_OPERATORS: &[&str] = &[
    "eq", "ne", "neq", "lt", "lte", "gt", "gte", "like", "ilike", "nlike", "notlike",
    "startswith", "endswith", "contains", "is", "isnull", "notnull", "isnotnull",
    "in", "nin", "between",
];

/// True when `symbol` (e.g. `"gte"`) is a known filter operator suffix.
pub fn is_supported_operator(symbol: &str) -> bool {
    SUPPORTED_OPERATORS.contains(&symbol)
}

/// Escape SQL LIKE metacharacters (`%`, `_`, `\`) in a user value so it matches
/// literally when embedded into a pattern built by the server.
pub fn escape_like(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 4);
    for c in value.chars() {
        match c {
            '\\' | '%' | '_' => { out.push('\\'); out.push(c); }
            _ => out.push(c),
        }
    }
    out
}

/// Sortable, unguessable file name: UTC timestamp and 80 random bits.
pub(crate) fn new_file_id() -> String {
    let random: [u8; 10] = rand::random();
    let hex: String = random.iter().map(|b| format!("{:02x}", b)).collect();
    format!("{}{}", chrono::Utc::now().format("%Y%m%d%H%M%S"), hex)
}

/// Reject content whose signature is a type outside the allow-lists. Text formats
/// have no signature and pass (their declared type was checked already).
fn check_sniffed_type(head: &[u8], allowed_ext: Option<&HashSet<String>>) -> Result<(), actix_web::Error> {
    let Some(kind) = infer::get(head) else { return Ok(()) };
    if !is_safe_mime_type(kind.mime_type()) {
        return Err(actix_web::error::ErrorBadRequest("Detected MIME not allowed"));
    }
    if allowed_ext.is_some_and(|allow| !allow.contains(&kind.extension().to_lowercase())) {
        return Err(actix_web::error::ErrorBadRequest("Detected extension not allowed"));
    }
    Ok(())
}

/// Store an upload under `path`, which must not exist yet.
async fn save_upload(
    field: &mut actix_multipart::Field,
    path: &std::path::Path,
    max_size: usize,
    allowed_ext: Option<&HashSet<String>>,
) -> Result<(), actix_web::Error> {
    const SNIFF: usize = 8192;
    let io_err = |what: &str, e: std::io::Error| {
        log_output("ERROR", "UPLOAD", what, e.to_string(), true);
        actix_web::error::ErrorInternalServerError("Could not store the file")
    };
    let mut head: Vec<u8> = Vec::with_capacity(SNIFF);
    let mut file: Option<tokio::fs::File> = None;
    let mut total = 0usize;
    loop {
        let chunk = field.next().await.transpose()?;
        let done = chunk.is_none();
        let data = chunk.unwrap_or_default();
        total += data.len();
        if total > max_size {
            return Err(actix_web::error::ErrorPayloadTooLarge("File too large"));
        }
        if let Some(f) = &mut file {
            f.write_all(&data).await.map_err(|e| io_err("write", e))?;
        } else {
            // Nothing reaches the disk before the content type is known.
            head.extend_from_slice(&data);
            if done || head.len() >= SNIFF {
                check_sniffed_type(&head, allowed_ext)?;
                let mut f = tokio::fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(path)
                    .await
                    .map_err(|e| io_err("open", e))?;
                f.write_all(&head).await.map_err(|e| io_err("write", e))?;
                file = Some(f);
            }
        }
        if done {
            break;
        }
    }
    if let Some(mut f) = file {
        f.flush().await.map_err(|e| io_err("flush", e))?;
    }
    Ok(())
}

/// The whole part, at most `max` bytes.
pub(crate) async fn read_part(field: &mut actix_multipart::Field, max: usize) -> Result<actix_web::web::Bytes, actix_web::Error> {
    let mut content = actix_web::web::BytesMut::new();
    while let Some(chunk) = field.next().await.transpose()? {
        if content.len() + chunk.len() > max {
            return Err(actix_web::error::ErrorPayloadTooLarge("File too large"));
        }
        content.extend_from_slice(&chunk);
    }
    Ok(content.freeze())
}

/// The entity a form is for: its `file` columns take their parts.
#[derive(Clone, Copy)]
pub struct FormOf<'a> {
    pub state: &'a crate::AppState,
    pub route: &'a str,
    pub schema: &'a crate::model::TableSchema,
    pub actor: Option<&'a str>,
}

/// Multipart form as a JSON object. Files for a column with `file` go to the file store, others are
/// stored as described by `LOC_IMAGE`; without an entity a file part is an error.
pub async fn multipart_to_json(mut multipart: Multipart, target: Option<FormOf<'_>>) -> Result<Value, actix_web::Error> {
    let mut json_data = json!({});
    // Limits (configurable via env; cached at process start — see statics above)
    let max_file_size: usize = *UPLOAD_MAX_FILE_SIZE;
    let max_field_size: usize = *UPLOAD_MAX_FIELD_SIZE;
    let max_files: usize = *UPLOAD_MAX_FILES;
    let max_fields: usize = *UPLOAD_MAX_FIELDS;
    // Clone (cheap: usually None, otherwise a handful of strings) to preserve the
    // original owned-Option call sites below without touching their match arms.
    let allowed_ext: Option<HashSet<String>> = UPLOAD_EXT_ALLOW.clone();

    let mut file_count = 0usize;
    let mut field_count = 0usize;

    while let Some(item) = multipart.next().await {
        let mut field = item.map_err(actix_web::Error::from)?;

        let content_disposition = field.content_disposition().cloned();
        let field_name = content_disposition
            .as_ref()
            .and_then(|cd| cd.get_name())
            .map(|name| name.to_string())
            .unwrap_or_else(|| "unnamed".to_string());

        // Validate field name to prevent path traversal
        if field_name.contains("..") || field_name.contains('/') || field_name.contains('\\') {
            return Err(actix_web::error::ErrorBadRequest("Invalid field name"));
        }

        if let Some(filename) = content_disposition
            .as_ref()
            .and_then(|cd| cd.get_filename())
        {
            let Some(form) = target else {
                return Err(actix_web::error::ErrorBadRequest("Files are not accepted here"));
            };
            file_count += 1;
            if file_count > max_files {
                return Err(actix_web::error::ErrorPayloadTooLarge("Too many files"));
            }

            if let Some(column) = form.schema.columns.iter().find(|c| c.name == field_name && c.file.is_some()) {
                let filename = filename.to_string();
                let content = read_part(&mut field, column.file.as_ref().map_or(0, |f| f.max_bytes())).await?;
                // Browsers send an empty part for a file input that was left alone.
                if !(content.is_empty() && filename.is_empty()) {
                    let stored = crate::files::store(form.state, form.route, column, &filename, content, form.actor).await;
                    json_data[field_name] = stored.map_err(|e| actix_web::error::ErrorBadRequest(e.message))?["key"].take();
                }
                continue;
            }

            // MIME validation (declared by client); verify later with sniffing
            let client_mime = field
                .content_type()
                .map(|t| t.to_string())
                .unwrap_or_else(|| "application/octet-stream".to_string());
            if !is_safe_mime_type(&client_mime) {
                return Err(actix_web::error::ErrorBadRequest("Unsupported file type"));
            }

            // Extension validation (if provided)
            let safe_name = sanitize_filename::sanitize(filename);
            if let Some(ref allow) = allowed_ext {
                let disallowed = std::path::Path::new(&safe_name)
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|s| s.to_lowercase())
                    .filter(|ext| !allow.contains(ext))
                    .is_some();
                if disallowed {
                    return Err(actix_web::error::ErrorBadRequest(
                        "File extension not allowed",
                    ));
                }
            }

            let image_storage = std::env::var("LOC_IMAGE").unwrap_or("DB".to_string());
            if image_storage == "DB" {
                // Base64 (still buffered) — keep strict size limit
                let mut buffer = Vec::new();
                let mut total_size = 0usize;
                let mut sniff_buf: Vec<u8> = Vec::with_capacity(8192);
                while let Some(chunk) = field.next().await {
                    let data = chunk?;
                    total_size += data.len();
                    if total_size > max_file_size {
                        return Err(actix_web::error::ErrorPayloadTooLarge("File too large"));
                    }
                    if sniff_buf.len() < 8192 {
                        let take = 8192 - sniff_buf.len();
                        sniff_buf.extend_from_slice(&data[..data.len().min(take)]);
                    }
                    buffer.extend_from_slice(&data);
                }
                check_sniffed_type(&sniff_buf, allowed_ext.as_ref())?;
                let base64_data = base64::engine::general_purpose::STANDARD.encode(&buffer);
                let data_uri = format!("data:{};base64,{}", client_mime, base64_data);
                json_data[field_name] = json!(data_uri);
            } else {
                // Stream to disk under LOC_STATIC/<LOC_IMAGE>
                let static_root =
                    std::env::var("LOC_STATIC").unwrap_or_else(|_| "static".to_string());
                // The client's name only contributes its extension: two uploads of
                // `photo.jpg` must not overwrite each other.
                let ext = std::path::Path::new(&safe_name)
                    .extension()
                    .and_then(|e| e.to_str())
                    .filter(|e| e.len() <= 10 && e.chars().all(|c| c.is_ascii_alphanumeric()))
                    .map(|e| format!(".{}", e.to_ascii_lowercase()))
                    .unwrap_or_default();
                let file_rel = format!("{}/{}{}", image_storage.trim_matches('/'), new_file_id(), ext);
                let file_path = std::path::Path::new(&static_root).join(&file_rel);

                // Ensure directory
                if let Some(parent) = file_path.parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }

                // Defensive path check
                if !file_path.starts_with(&static_root) {
                    return Err(actix_web::error::ErrorBadRequest("Invalid file path"));
                }

                if let Err(e) = save_upload(&mut field, &file_path, max_file_size, allowed_ext.as_ref()).await {
                    let _ = tokio::fs::remove_file(&file_path).await;
                    return Err(e);
                }
                let base_url = std::env::var("BASE_URL")
                    .unwrap_or_else(|_| "http://localhost:8080".to_string());
                let url = format!("{}/static/{}", base_url.trim_end_matches('/'), file_rel);
                log_output(
                    "QUERY",
                    "POST IMAGE",
                    field_name.clone().as_str(),
                    url.clone(),
                    true,
                );
                json_data[field_name] = json!(url);
            }
        } else {
            // Text field handling with size limit and count
            field_count += 1;
            if field_count > max_fields {
                return Err(actix_web::error::ErrorPayloadTooLarge("Too many fields"));
            }

            let mut text_data = String::new();
            let mut total_size = 0usize;
            while let Some(chunk) = field.next().await {
                let data = chunk?;
                total_size += data.len();
                if total_size > max_field_size {
                    return Err(actix_web::error::ErrorPayloadTooLarge("Field too large"));
                }
                text_data.push_str(&String::from_utf8_lossy(&data));
            }
            json_data[field_name] = match serde_json::from_str(&text_data) {
                Ok(parsed) => parsed,
                Err(_) => json!(text_data),
            };
        }
    }

    Ok(json_data)
}

/// Extract JSON payload from HTTP request body, supporting both `application/json`,
/// `multipart/form-data`, and `application/x-www-form-urlencoded`.
pub async fn extract_request_payload(
    req: &actix_web::HttpRequest,
    mut payload: actix_web::web::Payload,
    target: FormOf<'_>,
) -> Result<Value, actix_web::Error> {
    let content_type = req
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_lowercase();

    if content_type.starts_with("multipart/form-data") {
        let multipart = Multipart::new(req.headers(), payload);
        multipart_to_json(multipart, Some(target)).await
    } else {
        let mut buffer = Vec::new();
        let max_size: usize = *UPLOAD_MAX_FIELD_SIZE;
        while let Some(chunk) = payload.next().await {
            let data = chunk.map_err(actix_web::Error::from)?;
            buffer.extend_from_slice(&data);
            if buffer.len() > max_size {
                return Err(actix_web::error::ErrorPayloadTooLarge("Payload too large"));
            }
        }
        if buffer.is_empty() {
            return Ok(json!({}));
        }
        if content_type.starts_with("application/x-www-form-urlencoded") {
            let s = String::from_utf8_lossy(&buffer);
            let mut map = serde_json::Map::new();
            for (k, v) in url::form_urlencoded::parse(s.as_bytes()) {
                let parsed_val = match serde_json::from_str::<Value>(&v) {
                    Ok(val) => val,
                    Err(_) => json!(v.to_string()),
                };
                map.insert(k.to_string(), parsed_val);
            }
            Ok(Value::Object(map))
        } else {
            match serde_json::from_slice::<Value>(&buffer) {
                Ok(val) => Ok(val),
                Err(e) => Err(actix_web::error::ErrorBadRequest(format!(
                    "Invalid JSON payload: {}",
                    e
                ))),
            }
        }
    }
}

// (removed duplicate is_safe_mime_type; using the public version defined earlier)

// Static compiled regex for performance - compiled only once instead of every call
static EXPR_REGEX: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"\{([^{}]+)\}").expect("Failed to compile expression regex")
});

/// Contents of every `{...}` in `input`, in order of appearance (repeats included).
pub fn extract_expressions(input: &str) -> Vec<String> {
    EXPR_REGEX.captures_iter(input).map(|cap| cap[1].to_string()).collect()
}

pub fn find_column_match<'a>(columns: &'a [&str], target: &str) -> (bool, Option<&'a str>) {
    for col in columns.iter() {
        if col
            .split_once('=')
            .map(|(name, _)| name == target)
            .unwrap_or(false)
        {
            return (true, Some(*col));
        }
    }
    (false, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- operator_query ---

    #[test]
    fn test_operator_query_all_known_operators() {
        assert_eq!(operator_query("eq"), "=");
        assert_eq!(operator_query("like"), "like");
        assert_eq!(operator_query("lt"), "<");
        assert_eq!(operator_query("lte"), "<=");
        assert_eq!(operator_query("gt"), ">");
        assert_eq!(operator_query("gte"), ">=");
        assert_eq!(operator_query("is"), "is");
        assert_eq!(operator_query("nin"), "nin");
        assert_eq!(operator_query("between"), "between");
    }

    #[test]
    fn test_operator_query_unknown_returns_empty() {
        assert_eq!(operator_query("unknown"), "");
        assert_eq!(operator_query(""), "");
        assert_eq!(operator_query("EQ"), "", "Operator lookup is case-sensitive");
    }

    // --- split_column_operator ---

    #[test]
    fn test_split_column_operator_eq() {
        let (col, op, val) = split_column_operator("name.eq", "users", "John");
        assert_eq!(col, "users.name");
        assert_eq!(op, "=");
        assert_eq!(val, "John");
    }

    #[test]
    fn test_split_column_operator_like_wraps_value() {
        let (col, op, val) = split_column_operator("name.like", "users", "John");
        assert_eq!(col, "users.name");
        assert_eq!(op, "like");
        assert_eq!(val, "%John%", "LIKE value should be wrapped with %");
    }

    #[test]
    fn test_split_column_operator_no_dot_falls_back_to_eq() {
        let (col, op, val) = split_column_operator("status", "orders", "active");
        assert_eq!(col, "orders.status");
        assert_eq!(op, "=");
        assert_eq!(val, "active");
    }

    #[test]
    fn test_split_column_operator_with_table_prefix() {
        let (col, op, val) = split_column_operator("orders.amount.gt", "users", "100");
        assert_eq!(col, "orders.amount");
        assert_eq!(op, ">");
        assert_eq!(val, "100");
    }

    #[test]
    fn test_split_column_operator_lte() {
        let (col, op, val) = split_column_operator("age.lte", "employees", "65");
        assert_eq!(col, "employees.age");
        assert_eq!(op, "<=");
        assert_eq!(val, "65");
    }

    #[test]
    fn test_split_column_operator_unknown_op_defaults_to_eq() {
        let (col, op, val) = split_column_operator("name.foobar", "users", "Alice");
        assert_eq!(col, "users.name");
        assert_eq!(op, "=", "Unknown operator should fall back to =");
        assert_eq!(val, "Alice");
    }

    // --- is_safe_mime_type ---

    #[test]
    fn test_is_safe_mime_type_images() {
        assert!(is_safe_mime_type("image/png"));
        assert!(is_safe_mime_type("image/jpeg"));
        assert!(is_safe_mime_type("image/gif"));
        assert!(is_safe_mime_type("image/webp"));
        assert!(is_safe_mime_type("image/svg+xml"));
    }

    #[test]
    fn test_is_safe_mime_type_allowed_document_types() {
        assert!(is_safe_mime_type("application/pdf"));
        assert!(is_safe_mime_type("text/plain"));
        assert!(is_safe_mime_type("application/json"));
        assert!(is_safe_mime_type("text/csv"));
        assert!(is_safe_mime_type(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        ));
        assert!(is_safe_mime_type("application/zip"));
    }

    #[test]
    fn test_is_safe_mime_type_blocked_dangerous_types() {
        assert!(!is_safe_mime_type("application/octet-stream"));
        assert!(!is_safe_mime_type("text/html"));
        assert!(!is_safe_mime_type("application/javascript"));
        assert!(!is_safe_mime_type("application/x-executable"));
        assert!(!is_safe_mime_type("application/x-sh"));
        assert!(!is_safe_mime_type("text/x-python"));
    }

    #[test]
    fn test_is_safe_mime_type_empty_string() {
        assert!(!is_safe_mime_type(""));
    }

    #[test]
    fn test_dotenv_ng_literal_dollar_parsing() {
        let env_content = b"TEST_KEY=secret$value$123\nANOTHER_KEY=\"quoted$val\"";
        let loader = dotenv::EnvLoader::with_reader(&env_content[..]);
        let map = loader.load().expect("dotenv-ng should parse reader successfully");
        assert_eq!(map.get("TEST_KEY").map(String::as_str), Some("secret$value$123"));
        assert_eq!(map.get("ANOTHER_KEY").map(String::as_str), Some("quoted$val"));
    }
}


/// Interpret the first column of a `validate_data` SQL result row as a boolean.
///
/// Rows from every backend are JSON objects (`{"col": value}`), so the first
/// *value* is inspected regardless of its column name. Returns `None` when the
/// row is empty or the value cannot be read as a boolean, which callers treat
/// as a failed validation instead of silently passing.
pub fn validation_row_is_truthy(row: &serde_json::Value) -> Option<bool> {
    use serde_json::Value;
    let first = match row {
        Value::Object(map) => map.values().next()?,
        Value::Array(arr) => arr.first()?,
        other => other,
    };
    match first {
        Value::Bool(b) => Some(*b),
        Value::Number(n) => Some(n.as_f64().map(|f| f != 0.0).unwrap_or(false)),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "t" | "yes" | "y" => Some(true),
            "0" | "false" | "f" | "no" | "n" | "" => Some(false),
            _ => None,
        },
        Value::Null => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod validation_row_tests {
    use super::validation_row_is_truthy;
    use serde_json::json;

    #[test]
    fn reads_first_value_of_object_row() {
        assert_eq!(validation_row_is_truthy(&json!({"ok": true})), Some(true));
        assert_eq!(validation_row_is_truthy(&json!({"ok": false})), Some(false));
        assert_eq!(validation_row_is_truthy(&json!({"cnt": 0})), Some(false));
        assert_eq!(validation_row_is_truthy(&json!({"cnt": 3})), Some(true));
        assert_eq!(validation_row_is_truthy(&json!({"v": "1"})), Some(true));
        assert_eq!(validation_row_is_truthy(&json!({"v": "nope"})), None);
        assert_eq!(validation_row_is_truthy(&json!({})), None);
        assert_eq!(validation_row_is_truthy(&json!([false])), Some(false));
    }
}

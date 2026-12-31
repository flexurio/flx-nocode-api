//! Files of records: columns with `file`.
//!
//! The column holds the key of a file; the content is in `LOC_FILES`, or in an S3 bucket, and is
//! only handed out through the record (`GET /{route}/{id}/files/{column}`). A file that no record
//! has used a day after its upload is removed.

use actix_web::http::StatusCode;
use actix_web::web::Bytes;
use futures_util::stream::{LocalBoxStream, StreamExt};
use hmac::{Hmac, KeyInit, Mac};
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::auth::Claims;
use crate::database::state::AppState;
use crate::error::ApiError;
use crate::model::{Column, PrimaryKey, TableSchema};
use crate::nocode::repositories::data_update_repo::BAD_REQUEST_PREFIX;
use crate::storage::ast::{Filter, Query, Val};

pub const TABLE: &str = "flx_files";
/// Hours an unused upload is kept.
const UNUSED_HOURS: i64 = 24;

/// `columns[].file`
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct FileRule {
    /// Extensions (`pdf`, `jpg`); empty = [`USUAL`], or `UPLOAD_EXT_ALLOW` when that is set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub accept: Vec<String>,
    /// Default and upper bound: `UPLOAD_LIMIT_MB`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_mb: Option<usize>,
}

const USUAL: [&str; 13] = ["pdf", "png", "jpg", "jpeg", "gif", "webp", "txt", "csv", "json", "xlsx", "docx", "pptx", "zip"];

impl FileRule {
    pub fn extensions(&self) -> Vec<String> {
        if !self.accept.is_empty() {
            return self.accept.iter().map(|e| e.trim().trim_start_matches('.').to_ascii_lowercase()).collect();
        }
        match &*crate::helpers::UPLOAD_EXT_ALLOW {
            Some(allowed) => {
                let mut list: Vec<String> = allowed.iter().cloned().collect();
                list.sort();
                list
            }
            None => USUAL.iter().map(|e| e.to_string()).collect(),
        }
    }

    pub fn max_bytes(&self) -> usize {
        let general = *crate::helpers::UPLOAD_MAX_FILE_SIZE;
        self.max_mb.map_or(general, |mb| mb.saturating_mul(1024 * 1024).min(general))
    }
}

pub fn table_schema() -> TableSchema {
    let col = |name: &str, type_data: &str, nullable: bool| Column { name: name.into(), type_data: type_data.into(), nullable, ..Default::default() };
    TableSchema {
        table: TABLE.into(),
        primary_key: PrimaryKey { columns: vec!["id".into()] },
        columns: vec![
            Column { auto_increment: true, ..col("id", "bigint", false) },
            col("file_key", "varchar(190)", false),
            col("name", "varchar(255)", false),
            col("mime", "varchar(100)", false),
            col("size", "bigint", false),
            col("sha256", "varchar(64)", false),
            // the column it was uploaded for
            col("route", "varchar(100)", false),
            col("column_name", "varchar(100)", false),
            col("created_by_id", "varchar(100)", true),
            col("created_at", "varchar(40)", false),
            // NULL until a record uses it
            col("used_at", "varchar(40)", true),
        ],
        indexes: vec![
            crate::model::Index { name: "uq_flx_files_key".into(), columns: vec!["file_key".into()], unique: true },
            crate::model::Index { name: "ix_flx_files_used".into(), columns: vec!["used_at".into()], unique: false },
        ],
        auto_generate: true,
        ..Default::default()
    }
}

fn error(status: StatusCode, code: &'static str, message: impl Into<String>) -> ApiError {
    ApiError { status, code, message: message.into(), detail: None }
}

fn refused(message: impl Into<String>) -> ApiError {
    error(StatusCode::BAD_REQUEST, "validation_failed", message)
}

fn failed(e: impl std::fmt::Display) -> ApiError {
    ApiError { detail: Some(e.to_string()), ..error(StatusCode::INTERNAL_SERVER_ERROR, "internal", "The file could not be stored or read") }
}

fn stamp(at: chrono::DateTime<chrono::Utc>) -> String {
    at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

// ── Where the content is ──────────────────────────────────────────────────────

type HmacSha256 = Hmac<Sha256>;

struct S3 {
    /// `https://host[:port]`, and the path of the bucket on it
    origin: String,
    host: String,
    base: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

enum Store {
    Folder(std::path::PathBuf),
    S3(S3),
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

static STORE: Lazy<Result<Store, String>> = Lazy::new(|| match var("FILE_STORE").unwrap_or_else(|| "local".into()).to_ascii_lowercase().as_str() {
    "local" => {
        let folder = std::path::PathBuf::from(var("LOC_FILES").unwrap_or_else(|| "files".into()));
        // Everything below `LOC_STATIC` can be read by whoever has a token.
        match folder.starts_with(var("LOC_STATIC").unwrap_or_else(|| "static".into())) {
            true => Err("LOC_FILES must not be inside LOC_STATIC".into()),
            false => Ok(Store::Folder(folder)),
        }
    }
    "s3" => S3::from_env().map(Store::S3),
    other => Err(format!("FILE_STORE '{}' is neither 'local' nor 's3'", other)),
});

/// Boot check: wrong settings stop the start, not the first upload.
pub fn check_settings() -> Result<(), String> {
    STORE.as_ref().map(|_| ()).map_err(Clone::clone)
}

fn encode_path(path: &str) -> String {
    let keep = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/');
    path.bytes().map(|b| if keep(b) { (b as char).to_string() } else { format!("%{:02X}", b) }).collect()
}

impl S3 {
    fn from_env() -> Result<S3, String> {
        let need = |name: &str| var(name).ok_or_else(|| format!("FILE_STORE=s3 needs {}", name));
        let bucket = need("S3_BUCKET")?;
        let region = var("S3_REGION").unwrap_or_else(|| "us-east-1".into());
        let own = var("S3_ENDPOINT");
        // Servers other than AWS rarely have a host name per bucket.
        let in_path = var("S3_PATH_STYLE").map_or(own.is_some(), |v| v.eq_ignore_ascii_case("true") || v == "1");
        let endpoint = own.unwrap_or_else(|| format!("https://s3.{}.amazonaws.com", region));
        let url = url::Url::parse(&endpoint).map_err(|e| format!("S3_ENDPOINT: {}", e))?;
        let server = url.host_str().ok_or("S3_ENDPOINT has no host")?;
        let mut host = if in_path { server.to_string() } else { format!("{}.{}", bucket, server) };
        if let Some(port) = url.port() {
            host.push_str(&format!(":{}", port));
        }
        let mut base = url.path().trim_end_matches('/').to_string();
        for part in in_path.then_some(bucket).into_iter().chain(var("S3_PREFIX")) {
            base.push_str(&format!("/{}", part.trim_matches('/')));
        }
        Ok(S3 {
            origin: format!("{}://{}", url.scheme(), host),
            host,
            base,
            region,
            access_key: need("S3_ACCESS_KEY_ID")?,
            secret_key: need("S3_SECRET_ACCESS_KEY")?,
            session_token: var("S3_SESSION_TOKEN"),
        })
    }

    /// The headers of a signed request (AWS Signature Version 4), `path` already encoded.
    fn sign(&self, method: &str, path: &str, extra: &[(&str, &str)], body_hash: &str, at: chrono::DateTime<chrono::Utc>) -> Vec<(String, String)> {
        let time = at.format("%Y%m%dT%H%M%SZ").to_string();
        let day = &time[..8];
        let mut headers: Vec<(String, String)> = vec![
            ("host".into(), self.host.clone()),
            ("x-amz-content-sha256".into(), body_hash.into()),
            ("x-amz-date".into(), time.clone()),
        ];
        headers.extend(self.session_token.iter().map(|t| ("x-amz-security-token".to_string(), t.clone())));
        headers.extend(extra.iter().map(|(k, v)| (k.to_ascii_lowercase(), v.to_string())));
        headers.sort();
        let names = headers.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>().join(";");
        let lines: String = headers.iter().map(|(k, v)| format!("{}:{}\n", k, v.trim())).collect();
        let request = format!("{}\n{}\n\n{}\n{}\n{}", method, path, lines, names, body_hash);
        let scope = format!("{}/{}/s3/aws4_request", day, self.region);
        let text = format!("AWS4-HMAC-SHA256\n{}\n{}\n{}", time, scope, hex(&Sha256::digest(request.as_bytes())));
        let mac = |key: &[u8], data: &str| {
            let mut mac = HmacSha256::new_from_slice(key).expect("HMAC takes any key");
            mac.update(data.as_bytes());
            mac.finalize().into_bytes().to_vec()
        };
        let key = [day, self.region.as_str(), "s3", "aws4_request"].iter().fold(format!("AWS4{}", self.secret_key).into_bytes(), |key, part| mac(&key, part));
        let auth = format!("AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders={},Signature={}", self.access_key, scope, names, hex(&mac(&key, &text)));
        headers.retain(|(k, _)| k != "host");
        headers.push(("authorization".into(), auth));
        headers
    }

    async fn send(&self, method: reqwest::Method, key: &str, extra: &[(&str, &str)], body: Option<Bytes>) -> Result<reqwest::Response, String> {
        static HTTP: Lazy<reqwest::Client> = Lazy::new(|| {
            // No limit on the whole transfer, only on silence.
            let wait = std::time::Duration::from_secs(30);
            reqwest::Client::builder().connect_timeout(wait).read_timeout(wait).redirect(reqwest::redirect::Policy::none()).build().expect("HTTP client")
        });
        let path = encode_path(&format!("{}/{}", self.base, key));
        let body_hash = hex(&Sha256::digest(body.as_deref().unwrap_or_default()));
        let mut rb = HTTP.request(method.clone(), format!("{}{}", self.origin, path));
        for (name, value) in self.sign(method.as_str(), &path, extra, &body_hash, chrono::Utc::now()) {
            rb = rb.header(name, value);
        }
        if let Some(body) = body {
            rb = rb.body(body);
        }
        let answer = rb.send().await.map_err(|e| e.without_url().to_string())?;
        if answer.status().is_success() {
            return Ok(answer);
        }
        let status = answer.status();
        let text: String = answer.text().await.unwrap_or_default().chars().take(400).collect();
        Err(format!("S3 {} answered {}: {}", method, status, text))
    }
}

type Content = LocalBoxStream<'static, Result<Bytes, std::io::Error>>;

impl Store {
    fn current() -> Result<&'static Store, ApiError> {
        STORE.as_ref().map_err(failed)
    }

    async fn put(&self, key: &str, mime: &str, content: Bytes) -> Result<(), ApiError> {
        match self {
            Store::Folder(folder) => {
                let path = folder.join(key);
                if let Some(parent) = path.parent() {
                    tokio::fs::create_dir_all(parent).await.map_err(failed)?;
                }
                tokio::fs::write(&path, &content).await.map_err(failed)
            }
            Store::S3(s3) => s3.send(reqwest::Method::PUT, key, &[("content-type", mime)], Some(content)).await.map(|_| ()).map_err(failed),
        }
    }

    async fn get(&self, key: &str) -> Result<Content, ApiError> {
        match self {
            Store::Folder(folder) => {
                use tokio::io::AsyncReadExt;
                let file = tokio::fs::File::open(folder.join(key)).await.map_err(failed)?;
                Ok(futures_util::stream::try_unfold(file, |mut file| async move {
                    let mut part = Vec::with_capacity(64 * 1024);
                    let read = file.read_buf(&mut part).await?;
                    Ok((read > 0).then(|| (Bytes::from(part), file)))
                })
                .boxed_local())
            }
            Store::S3(s3) => {
                let answer = s3.send(reqwest::Method::GET, key, &[], None).await.map_err(failed)?;
                Ok(futures_util::stream::try_unfold(answer, |mut answer| async move {
                    let part = answer.chunk().await.map_err(std::io::Error::other)?;
                    Ok(part.map(|p| (p, answer)))
                })
                .boxed_local())
            }
        }
    }

    async fn remove(&self, key: &str) -> Result<(), String> {
        match self {
            Store::Folder(folder) => match tokio::fs::remove_file(folder.join(key)).await {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.to_string()),
                _ => Ok(()),
            },
            Store::S3(s3) => s3.send(reqwest::Method::DELETE, key, &[], None).await.map(|_| ()),
        }
    }
}

// ── Upload ────────────────────────────────────────────────────────────────────

/// Is the content what the extension says? Formats without a signature pass, programs never do.
fn check_content(ext: &str, content: &[u8]) -> Result<(), String> {
    let found = infer::get(content);
    if found.is_some_and(|k| k.matcher_type() == infer::MatcherType::App) {
        return Err("Programs are not accepted".into());
    }
    let is = |list: &[&str]| found.is_some_and(|k| list.contains(&k.extension()));
    let fits = match ext {
        "jpg" | "jpeg" => is(&["jpg"]),
        "pdf" | "png" | "gif" | "webp" | "zip" => is(&[ext]),
        "docx" | "xlsx" | "pptx" => is(&[ext, "zip"]),
        "txt" | "csv" | "json" => found.is_none_or(|k| k.matcher_type() == infer::MatcherType::Text),
        _ => true,
    };
    if fits { Ok(()) } else { Err(format!("The content is not a .{} file", ext)) }
}

/// Store a file for `column` of `route`. Answers what the client needs to use it.
pub async fn store(state: &AppState, route: &str, column: &Column, name: &str, content: Bytes, actor: Option<&str>) -> Result<Value, ApiError> {
    let rule = column.file.as_ref().ok_or_else(|| refused(format!("'{}' does not hold files", column.name)))?;
    if content.is_empty() {
        return Err(refused("The file is empty"));
    }
    if content.len() > rule.max_bytes() {
        return Err(error(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", "File too large"));
    }
    let clean: String = sanitize_filename::sanitize(name).chars().filter(|c| !c.is_control()).collect();
    let clean = if clean.is_empty() { "file".to_string() } else { clean };
    let ext = std::path::Path::new(&clean).extension().and_then(|e| e.to_str()).unwrap_or_default().to_ascii_lowercase();
    if !rule.extensions().contains(&ext) || !ext.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(refused(format!("'{}' accepts {}", column.name, rule.extensions().join(", "))));
    }
    check_content(&ext, &content).map_err(refused)?;
    let mime = actix_files::file_extension_to_mime(&ext).essence_str().to_string();
    // The end of a long name is the part that says what it is.
    let name: String = clean.chars().skip(clean.chars().count().saturating_sub(200)).collect();
    let key = format!("{}/{}/{}.{}", route, chrono::Utc::now().format("%Y%m"), crate::helpers::new_file_id(), ext);
    let row = json!({
        "file_key": key, "name": name, "mime": mime, "size": content.len(), "sha256": hex(&Sha256::digest(&content)),
        "route": route, "column_name": column.name, "created_by_id": actor, "created_at": stamp(chrono::Utc::now()),
    });
    // The row first: whatever fails after it, the sweep finds the file.
    state.store.insert(TABLE, row).await.map_err(failed)?;
    let size = content.len();
    Store::current()?.put(&key, &mime, content).await?;
    Ok(json!({ "key": key, "name": name, "type": mime, "size": size }))
}

/// May the caller upload for `column`: write it on a record of `route`, or of a document with its lines?
pub fn may_upload(claims: &Claims, route: &str, column: &str) -> bool {
    let may = |route: &str, column: Option<&str>| {
        [(format!("/{}", route), "POST"), (format!("/{}/0", route), "PUT"), (format!("/{}/0", route), "PATCH")].iter().any(|(path, method)| {
            match crate::auth::check_path_access(claims, path, method) {
                Ok(Some(fields)) => column.is_none_or(|c| fields.iter().any(|f| f == c)),
                Ok(None) => true,
                Err(_) => false,
            }
        })
    };
    may(route, Some(column)) || crate::registry::routes_embedding(route).iter().any(|r| may(r, None))
}

// ── Use by a record ───────────────────────────────────────────────────────────

/// Has the entity, or have its lines, a file column?
fn has_files(schema: &TableSchema) -> bool {
    let mut seen: Vec<String> = Vec::new();
    let mut todo: Vec<String> = schema.details.iter().map(|d| d.target_table.clone()).collect();
    if schema.columns.iter().any(|c| c.file.is_some()) {
        return true;
    }
    while let Some(table) = todo.pop() {
        if seen.contains(&table) {
            continue;
        }
        if let Some(child) = crate::registry::schema_of_table(&table) {
            if child.columns.iter().any(|c| c.file.is_some()) {
                return true;
            }
            todo.extend(child.details.iter().map(|d| d.target_table.clone()));
        }
        seen.push(table);
    }
    false
}

/// Every file column of `body`, and of its lines, must name a file that was uploaded for it.
pub async fn check_body(state: &AppState, route: &str, schema: &TableSchema, body: &Value) -> Result<(), String> {
    if !has_files(schema) {
        return Ok(());
    }
    let mut todo = vec![(route.to_string(), std::sync::Arc::new(schema.clone()), body.clone())];
    while let Some((route, schema, record)) = todo.pop() {
        for column in schema.columns.iter().filter(|c| c.file.is_some()) {
            match record.get(&column.name) {
                None | Some(Value::Null) => {}
                Some(Value::String(key)) if key.is_empty() => {}
                Some(Value::String(key)) => use_file(state, &route, &schema, column, key).await?,
                Some(_) => return Err(format!("{}'{}' must be the key of an uploaded file", BAD_REQUEST_PREFIX, column.name)),
            }
        }
        for detail in &schema.details {
            let Some(Value::Array(lines)) = record.get(&detail.field) else { continue };
            let Some((child_route, child)) = crate::registry::route_of_table(&detail.target_table) else { continue };
            todo.extend(lines.iter().map(|line| (child_route.clone(), child.clone(), line.clone())));
        }
    }
    Ok(())
}

async fn find(state: &AppState, key: &str) -> Result<Option<Value>, String> {
    let q = Query::from(TABLE).select(["*"]).r#where(Filter::Eq("file_key".into(), Val::Str(key.into()))).limit(1);
    state.store.query(&q).await.map(|rows| rows.into_iter().next()).map_err(|e| format!("Error reading the files: {}", e))
}

async fn use_file(state: &AppState, route: &str, schema: &TableSchema, column: &Column, key: &str) -> Result<(), String> {
    let broken = |e: anyhow::Error| format!("Error reading the files: {}", e);
    let file = find(state, key).await?.filter(|f| f["route"] == route && f["column_name"] == column.name.as_str());
    let held = match file {
        Some(file) if !file["used_at"].is_null() => true,
        Some(_) => {
            // The sweep removes the row with the opposite condition: one of the two wins.
            let unused = Filter::And(vec![Filter::Eq("file_key".into(), Val::Str(key.into())), Filter::IsNull("used_at".into())]);
            state.store.update(TABLE, Some(unused), json!({ "used_at": stamp(chrono::Utc::now()) })).await.map_err(broken)?;
            find(state, key).await?.is_some()
        }
        // What the column holds already may be sent back, wherever it came from.
        None => {
            let q = Query::from(schema.table.clone()).select([column.name.clone()]).r#where(Filter::Eq(column.name.clone(), Val::Str(key.into()))).limit(1);
            !state.store.query(&q).await.map_err(broken)?.is_empty()
        }
    };
    if held { Ok(()) } else { Err(format!("{}'{}' must be the key of a file uploaded for it", BAD_REQUEST_PREFIX, column.name)) }
}

// ── Download ──────────────────────────────────────────────────────────────────

/// A file of a record the caller may see.
pub struct Found {
    pub key: String,
    pub name: String,
    pub mime: String,
    pub size: u64,
    pub sha256: String,
}

impl Found {
    pub fn describe(&self) -> Value {
        json!({ "key": self.key, "name": self.name, "type": self.mime, "size": self.size, "sha256": self.sha256 })
    }

    pub async fn content(&self) -> Result<Content, ApiError> {
        Store::current()?.get(&self.key).await
    }

    /// May a browser show it itself? Nothing that could run a script.
    pub fn is_displayable(&self) -> bool {
        matches!(self.mime.as_str(), "application/pdf" | "image/png" | "image/jpeg" | "image/gif" | "image/webp")
    }
}

/// The file in `column` of record `id`, with the rights of `GET /{route}/{id}`.
pub async fn of_record(state: &AppState, claims: Option<&Claims>, route: &str, schema: &TableSchema, id: &str, column: &str) -> Result<Found, ApiError> {
    let missing = || error(StatusCode::NOT_FOUND, "not_found", "File not found");
    let column = schema.columns.iter().find(|c| c.name == column && c.file.is_some()).ok_or_else(missing)?;
    let listed = schema.get.columns.iter().any(|g| g == "*" || g.rsplit('.').next() == Some(column.name.as_str()));
    if !schema.get.enable_method || !(listed || schema.get.columns.is_empty()) {
        return Err(missing());
    }
    if let Some(claims) = claims {
        let fields = crate::auth::check_path_access(claims, &format!("/{}/{}", route, id), "GET").map_err(|e| ApiError::from_route_error(&format!("Unauthorized: {}", e)))?;
        if fields.is_some_and(|f| !f.contains(&column.name)) {
            return Err(missing());
        }
    }
    let record = crate::nocode::approval::visible(state, claims, route, schema, id).await.map_err(|e| ApiError::from_message(&e))?.ok_or_else(missing)?;
    let key = record.get(&column.name).and_then(Value::as_str).filter(|k| !k.is_empty()).ok_or_else(missing)?;
    let file = find(state, key).await.map_err(failed)?.ok_or_else(missing)?;
    let text = |name: &str| file[name].as_str().unwrap_or_default().to_string();
    let size = file["size"].as_u64().or_else(|| file["size"].as_str()?.parse().ok()).unwrap_or(0);
    Ok(Found { key: text("file_key"), name: text("name"), mime: text("mime"), size, sha256: text("sha256") })
}

// ── Unused uploads ────────────────────────────────────────────────────────────

pub fn start_sweep(state: actix_web::web::Data<AppState>) {
    crate::workers::spawn("files", std::time::Duration::from_secs(3 * 3600), move || {
        let state = state.clone();
        async move {
            loop {
                crate::workers::beat("files");
                if let Err(e) = sweep(&state, chrono::Utc::now() - chrono::Duration::hours(UNUSED_HOURS)).await {
                    crate::log::log_output("ERROR", "FILES", "sweep", e.to_string(), true);
                }
                tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
            }
        }
    });
}

async fn sweep(state: &AppState, before: chrono::DateTime<chrono::Utc>) -> anyhow::Result<()> {
    let Ok(store) = Store::current() else { return Ok(()) };
    let old = || vec![Filter::IsNull("used_at".into()), Filter::Lt("created_at".into(), Val::Str(stamp(before)))];
    loop {
        let rows = state.store.query(&Query::from(TABLE).select(["file_key"]).r#where(Filter::And(old())).limit(100)).await?;
        for key in rows.iter().filter_map(|r| r["file_key"].as_str()) {
            let mut mine = old();
            mine.push(Filter::Eq("file_key".into(), Val::Str(key.into())));
            // Only who removes the row removes the content.
            if state.store.delete(TABLE, Some(Filter::And(mine))).await? > 0
                && let Err(e) = store.remove(key).await
            {
                crate::log::log_output("ERROR", "FILES", "sweep", format!("{}: {}", key, e), true);
            }
        }
        if rows.len() < 100 {
            return Ok(());
        }
    }
}

/// Problems of the `file` columns of an entity.
pub fn lint(schema: &TableSchema) -> Vec<String> {
    let mut out = Vec::new();
    for c in schema.columns.iter().filter(|c| c.file.is_some()) {
        let t = c.type_data.to_ascii_lowercase();
        let length = t.split_once('(').and_then(|(_, rest)| rest.trim_end_matches(')').trim().parse::<usize>().ok());
        if !(t.contains("char") || t.contains("text")) || length.is_some_and(|l| l < 190) {
            out.push(format!("column '{}' holds files and must be varchar(190) or longer", c.name));
        }
        if c.encrypt || !c.compute.is_empty() || !c.function.is_empty() {
            out.push(format!("column '{}' holds files and cannot have encrypt, compute or function", c.name));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_requests_are_signed() {
        // "GET Object" example of the AWS Signature Version 4 documentation.
        let s3 = S3 {
            origin: "https://examplebucket.s3.amazonaws.com".into(),
            host: "examplebucket.s3.amazonaws.com".into(),
            base: String::new(),
            region: "us-east-1".into(),
            access_key: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
        };
        let at = chrono::DateTime::parse_from_rfc3339("2013-05-24T00:00:00Z").unwrap().into();
        let headers = s3.sign("GET", "/test.txt", &[("range", "bytes=0-9")], &hex(&Sha256::digest(b"")), at);
        let auth = &headers.iter().find(|(k, _)| k == "authorization").unwrap().1;
        assert!(auth.ends_with("SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"), "{auth}");
        assert_eq!(encode_path("/a b/ü+1.pdf"), "/a%20b/%C3%BC%2B1.pdf");
    }

    #[test]
    fn content_must_fit_the_extension() {
        let pdf = b"%PDF-1.7 rest";
        assert!(check_content("pdf", pdf).is_ok());
        for (ext, content) in [("png", &pdf[..]), ("txt", pdf), ("pdf", b"hello"), ("bin", b"\x7fELF\x02\x01\x01\0\0\0\0\0\0\0\0\0\x02\0\x3e\0\x01\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0")] {
            assert!(check_content(ext, content).is_err(), "{ext}");
        }
        assert!(check_content("csv", b"a,b\n1,2\n").is_ok() && check_content("dwg", b"AC1032").is_ok());
    }
}

use anyhow::Result;
use base64::Engine;
use serde_json::{Map, Value};
use tiberius::{AuthMethod, Client, EncryptionLevel, Query, Row};
use tokio_util::compat::TokioAsyncWriteCompatExt;

use super::numeric::{decimal_to_json, f32_to_json};
use super::state::{rehydrate_placeholders, DbParam, DbRepository, DbTransaction};

#[cfg(feature = "bb8")]
use bb8::{Pool, ManageConnection};
#[cfg(not(feature = "bb8"))]
use std::sync::Arc;

// Placeholder conversion centralized in state::rehydrate_placeholders

// Replace bare TRUE/FALSE literals (common in other SQL dialects) with MSSQL-friendly forms.
// This scan avoids changing text inside single-quoted string literals.
fn normalize_mssql_booleans(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    let mut in_str = false;
    while i < bytes.len() {
        let c = bytes[i] as char;
        if c == '\'' {
            // handle escaped '' inside strings
            out.push(c);
            if in_str {
                if i + 1 < bytes.len() && bytes[i + 1] as char == '\'' {
                    // escaped quote inside string, keep in string
                    out.push('\'');
                    i += 2;
                    continue;
                } else {
                    in_str = false;
                    i += 1;
                    continue;
                }
            } else {
                in_str = true;
                i += 1;
                continue;
            }
        }
        if !in_str {
            // Helper to check if a byte is part of a SQL identifier (alphanumeric or underscore)
            let is_ident_char = |b: u8| b.is_ascii_alphanumeric() || b == b'_';

            // Try TRUE/FALSE tokens with word boundaries
            // Check for TRUE
            if i + 4 <= bytes.len() {
                let token = &sql[i..i + 4];
                if token.eq_ignore_ascii_case("true") {
                    // ensure word boundary before and after
                    let prev_ok = i == 0 || !is_ident_char(sql.as_bytes()[i - 1]);
                    let next_ok = i + 4 == bytes.len() || !is_ident_char(sql.as_bytes()[i + 4]);
                    if prev_ok && next_ok {
                        out.push_str("CAST(1 AS bit)");
                        i += 4;
                        continue;
                    }
                }
            }
            // Check for FALSE
            if i + 5 <= bytes.len() {
                let token = &sql[i..i + 5];
                if token.eq_ignore_ascii_case("false") {
                    let prev_ok = i == 0 || !is_ident_char(sql.as_bytes()[i - 1]);
                    let next_ok = i + 5 == bytes.len() || !is_ident_char(sql.as_bytes()[i + 5]);
                    if prev_ok && next_ok {
                        out.push_str("CAST(0 AS bit)");
                        i += 5;
                        continue;
                    }
                }
            }
        }
        out.push(c);
        i += 1;
    }
    out
}

// ================================
// CONNECTION POOL IMPLEMENTATION
// ================================

type TiberiusClient = Client<tokio_util::compat::Compat<tokio::net::TcpStream>>;

/// A pooled connection that knows whether a transaction is open on it. MSSQL does not roll back
/// when a transaction is merely dropped (client gone, panic, timeout): the next user of the
/// connection would work inside it, and its COMMIT would only close the inner level.
#[cfg(feature = "bb8")]
pub struct PooledClient {
    client: TiberiusClient,
    /// Set from BEGIN until COMMIT or ROLLBACK has succeeded.
    unfinished: bool,
}

#[cfg(feature = "bb8")]
impl std::ops::Deref for PooledClient {
    type Target = TiberiusClient;
    fn deref(&self) -> &TiberiusClient {
        &self.client
    }
}

#[cfg(feature = "bb8")]
impl std::ops::DerefMut for PooledClient {
    fn deref_mut(&mut self) -> &mut TiberiusClient {
        &mut self.client
    }
}

#[cfg(feature = "bb8")]
#[derive(Clone)]
pub struct MssqlConnectionManager {
    pub connection_string: String,
    pub timeout_secs: u64,
}

#[cfg(feature = "bb8")]
impl MssqlConnectionManager {
    pub fn new(connection_string: String, timeout_secs: u64) -> Self {
        Self {
            connection_string,
            timeout_secs,
        }
    }
}

#[cfg(feature = "bb8")]
impl ManageConnection for MssqlConnectionManager {
    type Connection = PooledClient;
    type Error = anyhow::Error;

    fn connect(&self) -> impl std::future::Future<Output = Result<Self::Connection, Self::Error>> + Send {
        let connection_string = self.connection_string.clone();
        let timeout_secs = self.timeout_secs;
        async move {
            let client = connect_mssql(&connection_string, timeout_secs).await?;
            Ok(PooledClient { client, unfinished: false })
        }
    }

    async fn is_valid(
        &self,
        conn: &mut Self::Connection,
    ) -> Result<(), Self::Error> {
        // Alive, and without a transaction somebody left open.
        conn.simple_query("IF @@TRANCOUNT > 0 ROLLBACK TRAN; SELECT 1").await?.into_results().await?;
        Ok(())
    }

    /// `true` closes the connection instead of returning it to the pool.
    fn has_broken(&self, conn: &mut Self::Connection) -> bool {
        conn.unfinished
    }
}

// New pooled repository struct
#[cfg(feature = "bb8")]
pub struct MssqlRepo {
    pub pool: Pool<MssqlConnectionManager>,
}

// Fallback for non-pooled (backwards compatibility)
#[cfg(not(feature = "bb8"))]
pub struct MssqlRepo {
    pub client: Arc<tokio::sync::Mutex<TiberiusClient>>,
}

/// DECIMAL(p,s) up to 38 digits; beyond rust_decimal's 28 it keeps the exact string.
fn mssql_numeric_to_json(n: tiberius::numeric::Numeric) -> Value {
    match rust_decimal::Decimal::try_from_i128_with_scale(n.value(), u32::from(n.scale())) {
        Ok(d) => decimal_to_json(d),
        Err(_) => Value::String(n.to_string()),
    }
}

pub fn mssql_rows_to_json(rows: &[Row]) -> Vec<Value> {
    if rows.is_empty() {
        return Vec::new();
    }
    let col_names: Vec<String> = rows[0]
        .columns()
        .iter()
        .map(|c| c.name().to_string())
        .collect();

    let mut json_array = Vec::with_capacity(rows.len());

    for row in rows {
        let mut obj = Map::with_capacity(col_names.len());
        for (idx, name) in col_names.iter().enumerate() {
            let val = if let Ok(v) = row.try_get::<i32, _>(idx) {
                v.map(|n| Value::Number(n.into())).unwrap_or(Value::Null)
            } else if let Ok(v) = row.try_get::<i64, _>(idx) {
                v.map(|n| Value::Number(n.into())).unwrap_or(Value::Null)
            } else if let Ok(v) = row.try_get::<f64, _>(idx) {
                v.and_then(serde_json::Number::from_f64)
                    .map(Value::Number)
                    .unwrap_or(Value::Null)
            } else if let Ok(v) = row.try_get::<f32, _>(idx) {
                // REAL: not readable as f64, came back NULL.
                v.map(f32_to_json).unwrap_or(Value::Null)
            } else if let Ok(v) = row.try_get::<tiberius::numeric::Numeric, _>(idx) {
                // DECIMAL/NUMERIC: not readable as f64, came back NULL.
                v.map(mssql_numeric_to_json).unwrap_or(Value::Null)
            } else if let Ok(v) = row.try_get::<bool, _>(idx) {
                v.map(Value::Bool).unwrap_or(Value::Null)
            } else if let Ok(v) = row.try_get::<chrono::NaiveDateTime, _>(idx) {
                v.map(|dt| Value::String(dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()))
                    .unwrap_or(Value::Null)
            } else if let Ok(v) = row.try_get::<&str, _>(idx) {
                v.map(|s| Value::String(s.to_string())).unwrap_or(Value::Null)
            } else if let Ok(v) = row.try_get::<&[u8], _>(idx) {
                v.map(|b| Value::String(base64::engine::general_purpose::STANDARD.encode(b)))
                    .unwrap_or(Value::Null)
            } else {
                Value::Null
            };
            obj.insert(name.clone(), val);
        }
        json_array.push(Value::Object(obj));
    }
    json_array.shrink_to_fit();
    json_array
}

// ================================
// DbRepository Implementation for BB8 Pool
// ================================

#[cfg(feature = "bb8")]
#[async_trait::async_trait]
impl DbRepository for MssqlRepo {
    async fn query(&self, sql: &str) -> Result<Vec<Value>, anyhow::Error> {
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|e| anyhow::anyhow!("Pool error: {:?}", e))?;
        let norm = normalize_mssql_booleans(sql);
        let stream = conn.simple_query(&norm).await?;
        let rows: Vec<Row> = stream.into_first_result().await?;
        Ok(mssql_rows_to_json(&rows))
    }

    async fn query_with_params(
        &self,
        sql: &str,
        params: Vec<DbParam>,
    ) -> Result<Vec<Value>, anyhow::Error> {
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|e| anyhow::anyhow!("Pool error: {:?}", e))?;
        let converted = rehydrate_placeholders(sql, "mssql");
        let norm = normalize_mssql_booleans(&converted);
        let mut q = Query::new(norm);
        for p in params {
            match p {
                DbParam::I64(v) => {
                    q.bind(v);
                }
                DbParam::F64(v) => {
                    q.bind(v);
                }
                DbParam::Str(v) => {
                    q.bind(v);
                }
                DbParam::Bool(v) => {
                    q.bind(v);
                }
                DbParam::Null => {
                    q.bind(Option::<i32>::None);
                }
            }
        }
        let stream = q.query(&mut *conn).await?;
        let rows: Vec<Row> = stream.into_first_result().await?;
        Ok(mssql_rows_to_json(&rows))
    }

    async fn begin_transaction(&self) -> Result<Box<dyn DbTransaction>, anyhow::Error> {
        // Check out ONE connection and keep it for the whole transaction.
        // Previously the connection was returned to the pool right after
        // `BEGIN TRAN`, so every later statement (and COMMIT) ran on a different
        // connection: writes were never atomic and the original connection sat
        // in the pool with an open transaction.
        let mut conn = self
            .pool
            .get_owned()
            .await
            .map_err(|e| anyhow::anyhow!("Pool error: {:?}", e))?;
        conn.unfinished = true;
        conn.simple_query("BEGIN TRAN").await?.into_results().await?;
        Ok(Box::new(MssqlTransaction {
            conn: Some(conn),
        }))
    }
}

// ================================
// DbRepository Implementation for Non-Pooled (Fallback)
// ================================

#[cfg(not(feature = "bb8"))]
#[async_trait::async_trait]
impl DbRepository for MssqlRepo {
    async fn query(&self, sql: &str) -> Result<Vec<Value>, anyhow::Error> {
        let mut client = self.client.lock().await;
        let norm = normalize_mssql_booleans(sql);
        let stream = client.simple_query(&norm).await?;
        let rows: Vec<Row> = stream.into_first_result().await?;
        Ok(mssql_rows_to_json(&rows))
    }

    async fn query_with_params(
        &self,
        sql: &str,
        params: Vec<DbParam>,
    ) -> Result<Vec<Value>, anyhow::Error> {
        let mut client = self.client.lock().await;
        let converted = rehydrate_placeholders(sql, "mssql");
        let norm = normalize_mssql_booleans(&converted);
        let mut q = Query::new(norm);
        for p in params {
            match p {
                DbParam::I64(v) => {
                    q.bind(v);
                }
                DbParam::F64(v) => {
                    q.bind(v);
                }
                DbParam::Str(v) => {
                    q.bind(v);
                }
                DbParam::Bool(v) => {
                    q.bind(v);
                }
                DbParam::Null => {
                    q.bind(Option::<i32>::None);
                }
            }
        }
        let stream = q.query(&mut *client).await?;
        let rows: Vec<Row> = stream.into_first_result().await?;
        Ok(mssql_rows_to_json(&rows))
    }

    async fn begin_transaction(&self) -> Result<Box<dyn DbTransaction>, anyhow::Error> {
        // Start a transaction by issuing BEGIN TRAN
        {
            let mut client = self.client.lock().await;
            client.simple_query("BEGIN TRAN").await?;
        }
        // Clone the shared client handle into the transaction to satisfy 'static lifetime
        Ok(Box::new(MssqlTransaction {
            #[cfg(not(feature = "bb8"))]
            client: self.client.clone(),
            #[cfg(feature = "bb8")]
            conn: None,
        }))
    }
}

// ================================
// Transaction Implementation
// ================================

#[cfg(feature = "bb8")]
pub struct MssqlTransaction {
    /// The dedicated connection for this transaction. `None` once committed or
    /// rolled back. Dropping it before that closes the connection (`has_broken`), and the server
    /// rolls back.
    conn: Option<bb8::PooledConnection<'static, MssqlConnectionManager>>,
}

#[cfg(feature = "bb8")]
fn bind_mssql_params(q: &mut Query<'_>, params: Vec<DbParam>) {
    for p in params {
        match p {
            DbParam::I64(v) => {
                q.bind(v);
            }
            DbParam::F64(v) => {
                q.bind(v);
            }
            DbParam::Str(v) => {
                q.bind(v);
            }
            DbParam::Bool(v) => {
                q.bind(v);
            }
            DbParam::Null => {
                q.bind(Option::<i32>::None);
            }
        }
    }
}

#[cfg(not(feature = "bb8"))]
pub struct MssqlTransaction {
    client: Arc<tokio::sync::Mutex<TiberiusClient>>,
}

// BB8 Transaction Implementation
#[cfg(feature = "bb8")]
#[async_trait::async_trait]
impl DbTransaction for MssqlTransaction {
    async fn query_with_params(
        &mut self,
        sql: &str,
        params: Vec<DbParam>,
    ) -> Result<Vec<Value>, anyhow::Error> {
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("Transaction already committed/rolled back"))?;
        let converted = rehydrate_placeholders(sql, "mssql");
        let norm = normalize_mssql_booleans(&converted);
        let mut q = Query::new(norm);
        bind_mssql_params(&mut q, params);
        let stream = q.query(&mut **conn).await?;
        let rows: Vec<Row> = stream.into_first_result().await?;
        Ok(mssql_rows_to_json(&rows))
    }

    async fn execute(
        &mut self,
        sql: &str,
        params: Vec<DbParam>,
    ) -> Result<u64, anyhow::Error> {
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("Transaction already committed/rolled back"))?;
        let converted = rehydrate_placeholders(sql, "mssql");
        let norm = normalize_mssql_booleans(&converted);
        let mut q = Query::new(norm);
        bind_mssql_params(&mut q, params);
        let res = q.execute(&mut **conn).await?;
        Ok(res.rows_affected().iter().sum())
    }

    async fn commit(mut self: Box<Self>) -> Result<(), anyhow::Error> {
        if let Some(mut conn) = self.conn.take() {
            conn.simple_query("COMMIT TRAN").await?.into_results().await?;
            conn.unfinished = false;
        }
        Ok(())
    }

    async fn rollback(mut self: Box<Self>) -> Result<(), anyhow::Error> {
        if let Some(mut conn) = self.conn.take() {
            // A deadlock victim has been rolled back by the server already.
            conn.simple_query("IF @@TRANCOUNT > 0 ROLLBACK TRAN").await?.into_results().await?;
            conn.unfinished = false;
        }
        Ok(())
    }
}

// Non-BB8 Transaction Implementation
#[cfg(not(feature = "bb8"))]
#[async_trait::async_trait]
impl DbTransaction for MssqlTransaction {
    async fn query_with_params(
        &mut self,
        sql: &str,
        params: Vec<DbParam>,
    ) -> Result<Vec<Value>, anyhow::Error> {
        let mut client = self.client.lock().await;
        let converted = rehydrate_placeholders(sql, "mssql");
        let norm = normalize_mssql_booleans(&converted);
        let mut q = Query::new(norm);
        for p in params {
            match p {
                DbParam::I64(v) => {
                    q.bind(v);
                }
                DbParam::F64(v) => {
                    q.bind(v);
                }
                DbParam::Str(v) => {
                    q.bind(v);
                }
                DbParam::Bool(v) => {
                    q.bind(v);
                }
                DbParam::Null => {
                    q.bind(Option::<i32>::None);
                }
            }
        }
        let stream = q.query(&mut *client).await?;
        let rows: Vec<Row> = stream.into_first_result().await?;
        Ok(mssql_rows_to_json(&rows))
    }

    async fn execute(
        &mut self,
        sql: &str,
        params: Vec<DbParam>,
    ) -> Result<u64, anyhow::Error> {
        let mut client = self.client.lock().await;
        let converted = rehydrate_placeholders(sql, "mssql");
        let norm = normalize_mssql_booleans(&converted);
        let mut q = Query::new(norm);
        for p in params {
            match p {
                DbParam::I64(v) => {
                    q.bind(v);
                }
                DbParam::F64(v) => {
                    q.bind(v);
                }
                DbParam::Str(v) => {
                    q.bind(v);
                }
                DbParam::Bool(v) => {
                    q.bind(v);
                }
                DbParam::Null => {
                    q.bind(Option::<i32>::None);
                }
            }
        }
        let res = q.execute(&mut *client).await?;
        Ok(res.rows_affected().iter().sum())
    }

    async fn commit(self: Box<Self>) -> Result<(), anyhow::Error> {
        let mut client = self.client.lock().await;
        client.simple_query("COMMIT TRAN").await?;
        Ok(())
    }

    async fn rollback(self: Box<Self>) -> Result<(), anyhow::Error> {
        let mut client = self.client.lock().await;
        client.simple_query("ROLLBACK TRAN").await?;
        Ok(())
    }
}

// Helper to connect via TDS from connection string format similar to other DB URLs
pub async fn connect_mssql(url: &str, timeout_secs: u64) -> Result<Client<tokio_util::compat::Compat<tokio::net::TcpStream>>> {
    // Accept formats like: mssql://user:pass@host:port/db
    let parsed = url::Url::parse(url)?;
    let host = parsed.host_str().ok_or_else(|| anyhow::anyhow!("Missing host"))?;
    let port = parsed.port().unwrap_or(1433);
    let database = parsed.path().trim_start_matches('/');
    let username = parsed.username();
    let password = parsed.password().unwrap_or("");
    // Optional toggles via URL query or env vars
    let mut trust_cert_flag = false;
    let mut enc_level: Option<EncryptionLevel> = None;
    for (k, v) in parsed.query_pairs() {
        match k.as_ref() {
            "trust_cert" | "trustservercertificate" => {
                let vv = v.to_ascii_lowercase();
                trust_cert_flag = matches!(vv.as_str(), "1" | "true" | "yes");
            }
            "encrypt" | "encryption" => {
                let vv = v.to_ascii_lowercase();
                enc_level = Some(match vv.as_str() {
                    "off" => EncryptionLevel::Off,
                    "not_supported" | "notsupported" => EncryptionLevel::NotSupported,
                    _ => EncryptionLevel::Required,
                });
            }
            _ => {}
        }
    }
    // Env overrides
    if std::env::var("MSSQL_TRUST_CERT").map(|s| matches!(s.to_lowercase().as_str(), "1"|"true"|"yes")).unwrap_or(false) {
        trust_cert_flag = true;
    }
    if let Ok(s) = std::env::var("MSSQL_ENCRYPTION") {
        enc_level = Some(match s.to_lowercase().as_str() {
            "off" => EncryptionLevel::Off,
            "not_supported" | "notsupported" => EncryptionLevel::NotSupported,
            _ => EncryptionLevel::Required,
        });
    }

    let addr = format!("{}:{}", host, port);
    let tcp = tokio::time::timeout(std::time::Duration::from_secs(timeout_secs), tokio::net::TcpStream::connect(addr)).await??;
    tcp.set_nodelay(true)?;
    let mut config = tiberius::Config::new();
    config.host(host);
    config.port(port);
    if !database.is_empty() { config.database(database); }
    config.authentication(AuthMethod::sql_server(username.to_string(), password.to_string()));
    // TLS
    config.encryption(enc_level.unwrap_or(EncryptionLevel::Required));
    if trust_cert_flag {
        // Equivalent to TrustServerCertificate=Yes in connection strings
        config.trust_cert();
    }

    let mut client = tiberius::Client::connect(config, tcp.compat_write()).await?;
    // Server-side guard rails: a blocked lock or runaway statement must fail
    // instead of pinning the connection. Best-effort; failure only logs.
    let ms = *crate::database::timeout::STATEMENT_TIMEOUT_MS;
    let sql = format!("SET LOCK_TIMEOUT {}", ms);
    match client.simple_query(sql).await {
        Ok(stream) => { let _ = stream.into_results().await; }
        Err(e) => eprintln!("MSSQL: could not set LOCK_TIMEOUT: {}", e),
    }
    Ok(client)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_mssql_booleans_replaces_bare_keywords() {
        let sql = "SELECT * FROM users WHERE active = true AND verified = FALSE";
        let normalized = normalize_mssql_booleans(sql);
        assert_eq!(
            normalized,
            "SELECT * FROM users WHERE active = CAST(1 AS bit) AND verified = CAST(0 AS bit)"
        );
    }

    #[test]
    fn test_normalize_mssql_booleans_preserves_strings() {
        let sql = "SELECT 'true' AS a, 'false' AS b, 'it is TRUE indeed' AS c";
        let normalized = normalize_mssql_booleans(sql);
        assert_eq!(normalized, sql);
    }

    #[test]
    fn test_normalize_mssql_booleans_preserves_escaped_quotes() {
        let sql = "SELECT 'Don''t say true or false' AS msg";
        let normalized = normalize_mssql_booleans(sql);
        assert_eq!(normalized, sql);
    }

    #[test]
    fn test_normalize_mssql_booleans_avoids_identifiers() {
        let sql = "SELECT is_true, true_value, false_flag, notfalse FROM table_true";
        let normalized = normalize_mssql_booleans(sql);
        assert_eq!(normalized, sql);
    }

    #[cfg(feature = "bb8")]
    #[test]
    fn test_mssql_connection_manager_init() {
        let manager = MssqlConnectionManager::new("server=localhost;port=1433".to_string(), 30);
        assert_eq!(manager.timeout_secs, 30);
        assert_eq!(manager.connection_string, "server=localhost;port=1433");
    }
}


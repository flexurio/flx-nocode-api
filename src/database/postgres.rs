use base64::Engine;
use serde_json::{Map, Value};
use sqlx::{
    postgres::{PgArguments, PgRow, Postgres},
    Arguments, Column, Executor, Pool, Row, SqlSafeStr, Statement, Transaction, TypeInfo,
};
use std::sync::Arc;
use std::time::Duration;

use super::numeric::{decimal_to_json, f32_to_json};
use super::state::{rehydrate_placeholders, DbParam, DbRepository, DbTransaction};

pub struct PostgresRepo {
    pub pool: Pool<Postgres>,
    types: ParamTypes,
}

impl PostgresRepo {
    pub fn new(pool: Pool<Postgres>) -> Self {
        let types = ParamTypes::new(&pool);
        Self { pool, types }
    }
}

/// Parameter types PostgreSQL expects for a statement.
///
/// PostgreSQL never converts a parameter implicitly: `bigint = text`, a date sent as
/// text or a NULL sent as `int4` into a timestamp column are all errors, while the
/// engine only knows strings, numbers and booleans. So the server is asked once per
/// statement text which types it infers, and [`bind`] casts where they differ.
#[derive(Clone)]
struct ParamTypes {
    /// Separate from the main pool: a transaction holds its connection while asking (two
    /// pools cannot deadlock on each other) and a statement that fails to prepare must
    /// not abort that transaction.
    pool: Pool<Postgres>,
    cache: moka::sync::Cache<String, Arc<Vec<String>>>,
}

impl ParamTypes {
    fn new(main: &Pool<Postgres>) -> Self {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .min_connections(0)
            .acquire_timeout(main.options().get_acquire_timeout())
            .idle_timeout(Duration::from_secs(300))
            .connect_lazy_with(main.connect_options().as_ref().clone());
        let cache = moka::sync::Cache::builder().max_capacity(10_000).time_to_live(Duration::from_secs(600)).build();
        Self { pool, cache }
    }

    /// `None` when the server cannot tell (e.g. `$1 + $2`, or a table created by the
    /// still open transaction): the values are then bound with their own types.
    async fn of(&self, sql: &str) -> Option<Arc<Vec<String>>> {
        if let Some(types) = self.cache.get(sql) {
            return Some(types);
        }
        // SAFETY: internal SQL text, see `PostgresRepo::query`; it is only prepared here.
        let statement = (&self.pool).prepare(sqlx::AssertSqlSafe(sql.to_string()).into_sql_str()).await.ok()?;
        let Some(sqlx::Either::Left(types)) = statement.parameters() else { return None };
        let types = Arc::new(types.iter().map(|t| t.name().to_string()).collect::<Vec<_>>());
        self.cache.insert(sql.to_string(), types.clone());
        Some(types)
    }

    /// Final SQL (`?` or `$n` placeholders accepted) and arguments of a statement.
    async fn bind(&self, sql: &str, params: Vec<DbParam>) -> Result<(String, PgArguments), anyhow::Error> {
        let sql = rehydrate_placeholders(sql, "postgres");
        let types = if params.is_empty() { None } else { self.of(&sql).await };
        let (casts, params): (Vec<Option<String>>, Vec<DbParam>) = params
            .into_iter()
            .enumerate()
            .map(|(i, p)| match types.as_ref().and_then(|t| t.get(i)) {
                Some(expected) => fit(p, expected),
                None => (None, p),
            })
            .unzip();
        let sql = if casts.iter().any(Option::is_some) { cast_placeholders(&sql, &casts) } else { sql };
        let mut args = PgArguments::default();
        for p in params {
            match p {
                DbParam::I64(v) => args.add(v),
                DbParam::F64(v) => args.add(v),
                DbParam::Str(v) => args.add(v),
                DbParam::Bool(v) => args.add(v),
                DbParam::Null => args.add(Option::<String>::None),
            }
            .map_err(|e| anyhow::anyhow!("Error binding parameter: {}", e))?;
        }
        Ok((sql, args))
    }
}

/// How to send `param` where the server expects type `expected`: the cast its
/// placeholder needs (from text) and the value to bind.
fn fit(param: DbParam, expected: &str) -> (Option<String>, DbParam) {
    let text = matches!(expected, "TEXT" | "VARCHAR" | "CHAR" | "NAME" | "UNKNOWN");
    let float = matches!(expected, "FLOAT4" | "FLOAT8");
    let int = matches!(expected, "INT2" | "INT4" | "INT8");
    let cast = || Some(expected.to_string());
    match param {
        DbParam::Str(_) | DbParam::Null if text => (None, param),
        DbParam::Str(_) | DbParam::Null => (cast(), param),
        DbParam::I64(v) if text => (None, DbParam::Str(v.to_string())),
        DbParam::I64(v) if expected == "BOOL" => (None, DbParam::Bool(v != 0)),
        DbParam::F64(v) if text => (None, DbParam::Str(v.to_string())),
        // Through text, so 0.1 stays 0.1 instead of the nearest binary fraction.
        DbParam::F64(v) if expected == "NUMERIC" => (cast(), DbParam::Str(v.to_string())),
        DbParam::Bool(v) if int || float || expected == "NUMERIC" => (None, DbParam::I64(v.into())),
        DbParam::Bool(v) if text => (None, DbParam::Str(v.to_string())),
        other => (None, other),
    }
}

/// `$n` becomes `$n::text::<type>` where `casts[n-1]` names a type.
fn cast_placeholders(sql: &str, casts: &[Option<String>]) -> String {
    let mut out = String::with_capacity(sql.len() + casts.len() * 16);
    let mut quote: Option<char> = None;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        out.push(c);
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
                continue;
            }
            None if c == '\'' || c == '"' => {
                quote = Some(c);
                continue;
            }
            None => {}
        }
        if c != '$' {
            continue;
        }
        let mut n = 0usize;
        while let Some(d) = chars.peek().and_then(|d| d.to_digit(10)) {
            n = n * 10 + d as usize;
            out.push(char::from_digit(d, 10).unwrap_or('0'));
            chars.next();
        }
        if let Some(Some(ty)) = n.checked_sub(1).and_then(|i| casts.get(i)) {
            out.push_str("::text::");
            out.push_str(ty);
        }
    }
    out
}

#[derive(Clone, Copy, Debug)]
enum PgColType {
    Int8,
    Int4Or2,
    Float4,
    Float8,
    Numeric,
    Money,
    TextLike,
    Bytea,
    Bool,
    Json,
    Timestamp,
    Date,
    Time,
    Fallback,
}

struct PgColMeta {
    name: String,
    col_type: PgColType,
}

fn determine_pg_col_type(column: &sqlx::postgres::PgColumn) -> PgColType {
    let type_info_debug = format!("{:?}", column.type_info()).to_uppercase();

    if type_info_debug.contains("INT8") {
        PgColType::Int8
    } else if type_info_debug.contains("INT4") || type_info_debug.contains("INT2") {
        PgColType::Int4Or2
    } else if type_info_debug.contains("NUMERIC") {
        // sqlx decodes NUMERIC/DECIMAL only as rust_decimal; reading it as f64 failed
        // the type check and returned NULL for every DECIMAL column and SUM()/AVG().
        PgColType::Numeric
    } else if type_info_debug.contains("MONEY") {
        PgColType::Money
    } else if type_info_debug.contains("FLOAT4") {
        // REAL is not f64-compatible in sqlx either.
        PgColType::Float4
    } else if type_info_debug.contains("FLOAT") {
        PgColType::Float8
    } else if type_info_debug.contains("CHAR")
        || type_info_debug.contains("TEXT")
        || type_info_debug.contains("UUID")
        || type_info_debug.contains("VARCHAR")
    {
        PgColType::TextLike
    } else if type_info_debug.contains("BYTEA") {
        PgColType::Bytea
    } else if type_info_debug.contains("BOOL") {
        PgColType::Bool
    } else if type_info_debug.contains("JSON") {
        PgColType::Json
    } else if type_info_debug.contains("TIMESTAMPTZ") || type_info_debug.contains("TIMESTAMP") {
        PgColType::Timestamp
    } else if type_info_debug.contains("DATE") {
        PgColType::Date
    } else if type_info_debug.contains("TIME") {
        PgColType::Time
    } else {
        PgColType::Fallback
    }
}

pub fn pgrows_to_json(rows: Vec<PgRow>) -> Vec<Value> {
    if rows.is_empty() {
        return Vec::new();
    }

    // Inspect column schema ONCE from the first row
    let meta_list: Vec<PgColMeta> = rows[0]
        .columns()
        .iter()
        .map(|col| PgColMeta {
            name: col.name().to_string(),
            col_type: determine_pg_col_type(col),
        })
        .collect();

    let mut json_array = Vec::with_capacity(rows.len());

    for row in rows {
        let mut obj = Map::with_capacity(meta_list.len());

        for (idx, meta) in meta_list.iter().enumerate() {
            let name = &meta.name;
            let value = match meta.col_type {
                PgColType::Int8 => match row.try_get::<Option<i64>, _>(idx) {
                    Ok(Some(v)) => Value::Number(v.into()),
                    Ok(None) => Value::Null,
                    Err(e) => {
                        println!("Failed to get {} as Option<i64>: {:?}", name, e);
                        Value::Null
                    }
                },
                PgColType::Int4Or2 => match row.try_get::<Option<i32>, _>(idx) {
                    Ok(Some(v)) => Value::Number(v.into()),
                    Ok(None) => Value::Null,
                    Err(e) => {
                        println!("Failed to get {} as Option<i32>: {:?}", name, e);
                        Value::Null
                    }
                },
                PgColType::Float8 => match row.try_get::<Option<f64>, _>(idx) {
                    Ok(Some(v)) => serde_json::Number::from_f64(v)
                        .map(Value::Number)
                        .unwrap_or(Value::Null),
                    Ok(None) => Value::Null,
                    Err(e) => {
                        println!("Failed to get {} as Option<f64>: {:?}", name, e);
                        Value::Null
                    }
                },
                PgColType::Float4 => match row.try_get::<Option<f32>, _>(idx) {
                    Ok(Some(v)) => f32_to_json(v),
                    Ok(None) => Value::Null,
                    Err(e) => {
                        println!("Failed to get {} as Option<f32>: {:?}", name, e);
                        Value::Null
                    }
                },
                PgColType::Numeric => match row.try_get::<Option<rust_decimal::Decimal>, _>(idx) {
                    Ok(Some(d)) => decimal_to_json(d),
                    Ok(None) => Value::Null,
                    Err(e) => {
                        println!("Failed to get {} as Option<Decimal>: {:?}", name, e);
                        Value::Null
                    }
                },
                // Assumes the default 2 fractional digits (lc_monetary); MONEY carries no scale.
                PgColType::Money => match row.try_get::<Option<sqlx::postgres::types::PgMoney>, _>(idx) {
                    Ok(Some(m)) => decimal_to_json(m.to_decimal(2)),
                    Ok(None) => Value::Null,
                    Err(e) => {
                        println!("Failed to get {} as Option<PgMoney>: {:?}", name, e);
                        Value::Null
                    }
                },
                PgColType::TextLike => match row.try_get::<Option<String>, _>(idx) {
                    Ok(Some(v)) => Value::String(v),
                    Ok(None) => Value::Null,
                    Err(e) => {
                        println!("Failed to get {} as Option<String>: {:?}", name, e);
                        Value::Null
                    }
                },
                PgColType::Bytea => match row.try_get::<Option<Vec<u8>>, _>(idx) {
                    Ok(Some(v)) => {
                        Value::String(base64::engine::general_purpose::STANDARD.encode(v))
                    }
                    Ok(None) => Value::Null,
                    Err(e) => {
                        println!("Failed to get {} as Option<Vec<u8>>: {:?}", name, e);
                        Value::Null
                    }
                },
                PgColType::Bool => match row.try_get::<Option<bool>, _>(idx) {
                    Ok(Some(v)) => Value::Bool(v),
                    Ok(None) => Value::Null,
                    Err(e) => {
                        println!("Failed to get {} as Option<bool>: {:?}", name, e);
                        Value::Null
                    }
                },
                PgColType::Json => row
                    .try_get::<Option<String>, _>(idx)
                    .ok()
                    .and_then(|opt| opt.and_then(|s| serde_json::from_str::<Value>(&s).ok()))
                    .unwrap_or(Value::Null),
                PgColType::Timestamp => row
                    .try_get::<Option<chrono::NaiveDateTime>, _>(idx)
                    .or_else(|_| row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>(idx).map(|v| v.map(|dt| dt.naive_utc())))
                    .map(|opt| {
                        opt.map(|dt| Value::String(dt.format("%Y-%m-%dT%H:%M:%S%.fZ").to_string()))
                            .unwrap_or(Value::Null)
                    })
                    .unwrap_or(Value::Null),
                PgColType::Date => row
                    .try_get::<Option<chrono::NaiveDate>, _>(idx)
                    .map(|opt| {
                        opt.map(|d| Value::String(d.to_string()))
                            .unwrap_or(Value::Null)
                    })
                    .unwrap_or(Value::Null),
                PgColType::Time => row
                    .try_get::<Option<chrono::NaiveTime>, _>(idx)
                    .map(|opt| {
                        opt.map(|t| Value::String(t.to_string()))
                            .unwrap_or(Value::Null)
                    })
                    .unwrap_or(Value::Null),
                PgColType::Fallback => row
                    .try_get::<Option<String>, _>(idx)
                    .map(|opt| opt.map(Value::String).unwrap_or(Value::Null))
                    .unwrap_or(Value::Null),
            };

            obj.insert(meta.name.clone(), value);
        }

        json_array.push(Value::Object(obj));
    }

    json_array.shrink_to_fit();
    json_array
}

#[async_trait::async_trait]
impl DbRepository for PostgresRepo {
    async fn query(&self, sql: &str) -> Result<Vec<Value>, anyhow::Error> {
        // SAFETY: `sql` is built by our internal query compiler (storage::sql_store),
        // not raw-concatenated user input; user-supplied values are always bound
        // as parameters, never interpolated into the SQL text.
        match sqlx::query(sqlx::AssertSqlSafe(sql)).fetch_all(&self.pool).await {
            Ok(rows) => {
                // Jika berhasil, konversi hasilnya ke dalam JSON
                let rows: Vec<PgRow> = rows.into_iter().collect();
                let result_val = pgrows_to_json(rows);
                return Ok(result_val);
            }
            Err(e) => {
                // Jika terjadi error, kembalikan error
                return Err(anyhow::anyhow!("Error executing query: {}", e));
            }
        }
    }

    async fn query_with_params(
        &self,
        sql: &str,
        params: Vec<DbParam>,
    ) -> Result<Vec<Value>, anyhow::Error> {
        // SAFETY: see comment on `query` above — internal query text, params are always bound.
        let (sql, args) = self.types.bind(sql, params).await?;
        let q = sqlx::query_with(sqlx::AssertSqlSafe(sql), args);
        match q.fetch_all(&self.pool).await {
            Ok(rows) => {
                let rows: Vec<PgRow> = rows.into_iter().collect();
                Ok(pgrows_to_json(rows))
            }
            Err(e) => Err(anyhow::anyhow!("Error executing query: {}", e)),
        }
    }

    fn pool_stats(&self) -> Option<super::state::PoolStats> {
        Some(super::state::PoolStats {
            size: self.pool.size(),
            idle: self.pool.num_idle() as u32,
            max: self.pool.options().get_max_connections(),
        })
    }

    async fn begin_transaction(&self) -> Result<Box<dyn DbTransaction>, anyhow::Error> {
        let tx = self.pool.begin().await?;
        Ok(Box::new(PostgresTransaction { tx, types: self.types.clone() }))
    }
}

pub struct PostgresTransaction {
    tx: Transaction<'static, Postgres>,
    types: ParamTypes,
}

#[async_trait::async_trait]
impl DbTransaction for PostgresTransaction {
    async fn query_with_params(
        &mut self,
        sql: &str,
        params: Vec<DbParam>,
    ) -> Result<Vec<Value>, anyhow::Error> {
        // SAFETY: see comment on `query` above — internal query text, params are always bound.
        let (sql, args) = self.types.bind(sql, params).await?;
        let q = sqlx::query_with(sqlx::AssertSqlSafe(sql), args);
        match q.fetch_all(&mut *self.tx).await {
            Ok(rows) => {
                let rows: Vec<PgRow> = rows.into_iter().collect();
                Ok(pgrows_to_json(rows))
            }
            Err(e) => Err(anyhow::anyhow!("Error executing query: {}", e)),
        }
    }

    async fn execute(
        &mut self,
        sql: &str,
        params: Vec<DbParam>,
    ) -> Result<u64, anyhow::Error> {
        // SAFETY: see comment on `query` above — internal query text, params are always bound.
        let (sql, args) = self.types.bind(sql, params).await?;
        let q = sqlx::query_with(sqlx::AssertSqlSafe(sql), args);
        match q.execute(&mut *self.tx).await {
            Ok(res) => Ok(res.rows_affected()),
            Err(e) => Err(anyhow::anyhow!("Error executing statement: {}", e)),
        }
    }

    async fn commit(self: Box<Self>) -> Result<(), anyhow::Error> {
        self.tx
            .commit()
            .await
            .map_err(|e| anyhow::anyhow!("Transaction commit failed: {}", e))
    }

    async fn rollback(self: Box<Self>) -> Result<(), anyhow::Error> {
        self.tx
            .rollback()
            .await
            .map_err(|e| anyhow::anyhow!("Transaction rollback failed: {}", e))
    }
}

#[cfg(test)]
mod bind_tests {
    use super::*;

    #[test]
    fn values_are_fitted_to_the_expected_type() {
        assert!(matches!(fit(DbParam::Str("1".into()), "INT8"), (Some(t), DbParam::Str(_)) if t == "INT8"));
        assert!(matches!(fit(DbParam::Str("a".into()), "VARCHAR"), (None, DbParam::Str(_))));
        assert!(matches!(fit(DbParam::Null, "TIMESTAMP"), (Some(t), DbParam::Null) if t == "TIMESTAMP"));
        assert!(matches!(fit(DbParam::I64(7), "VARCHAR"), (None, DbParam::Str(s)) if s == "7"));
        assert!(matches!(fit(DbParam::I64(1), "BOOL"), (None, DbParam::Bool(true))));
        // `current_date - ?` is inferred as a date; the number must stay a number.
        assert!(matches!(fit(DbParam::I64(7), "DATE"), (None, DbParam::I64(7))));
        assert!(matches!(fit(DbParam::F64(0.1), "NUMERIC"), (Some(_), DbParam::Str(s)) if s == "0.1"));
        assert!(matches!(fit(DbParam::Bool(true), "INT2"), (None, DbParam::I64(1))));
    }

    #[test]
    fn only_placeholders_are_cast() {
        let mut casts = vec![None; 11];
        casts[0] = Some("INT8".to_string());
        casts[10] = Some("DATE".to_string());
        assert_eq!(
            cast_placeholders("a = $1 AND b = '$1 é' AND c = $2 AND \"$1\" = $11", &casts),
            "a = $1::text::INT8 AND b = '$1 é' AND c = $2 AND \"$1\" = $11::text::DATE"
        );
    }
}

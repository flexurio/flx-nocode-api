use crate::storage::ast::{Filter as QF, Val as QV};
use crate::database::state::DbParam;
use serde_json::Value as JsonValue;

/// Split a `/{route}/{id}` segment into the values of a key with `columns` columns.
/// `~` delimits composite keys only: in a single-column key it is an ordinary character.
pub fn parse_pk_values(id_raw: &str, columns: usize) -> Vec<String> {
    if columns <= 1 {
        return vec![id_raw.to_string()];
    }
    id_raw.split('~').map(|s| s.to_string()).collect()
}

/// Validate that a composite-PK path segment is well-formed: no empty parts,
/// and every part is non-empty after trimming. Returns an error message suitable
/// for a 400 response when the input is malformed.
///
/// `~` is reserved in the values of composite keys (there is no escape).
pub fn validate_pk_path(id_raw: &str, expected_parts: usize) -> Result<Vec<String>, String> {
    if id_raw.is_empty() {
        return Err("Primary key path is empty".to_string());
    }
    let parts = parse_pk_values(id_raw, expected_parts);
    if parts.len() != expected_parts {
        return Err(format!(
            "Expected {} primary key parts (delimited by '~'), got {}",
            expected_parts,
            parts.len()
        ));
    }
    for (i, p) in parts.iter().enumerate() {
        if p.trim().is_empty() {
            return Err(format!("Primary key part #{} is empty", i + 1));
        }
    }
    Ok(parts)
}

/// Typed filter selecting the row addressed by a `/{route}/{id}` path.
pub fn pk_filter(schema: &crate::model::TableSchema, id_raw: &str) -> Result<QF, String> {
    let cols = &schema.primary_key.columns;
    if cols.is_empty() {
        return Err("No primary key columns defined".to_string());
    }
    let values = validate_pk_path(id_raw, cols.len())?;
    let mut filters: Vec<QF> = cols
        .iter()
        .zip(&values)
        .map(|(col, raw)| {
            let type_data = schema.columns.iter().find(|c| c.name == *col).map_or("", |c| c.type_data.as_str());
            let val = match dbparam_from_str_and_type(raw, type_data) {
                DbParam::I64(v) => QV::I64(v),
                DbParam::F64(v) => QV::F64(v),
                DbParam::Bool(v) => QV::Bool(v),
                DbParam::Str(v) => QV::Str(v),
                DbParam::Null => QV::Null,
            };
            QF::Eq(col.clone(), val)
        })
        .collect();
    Ok(if filters.len() == 1 { filters.remove(0) } else { QF::And(filters) })
}

/// 404 for an id that cannot be a key of `schema` (`/orders/abc` where the key is a number):
/// PostgreSQL refuses the comparison instead of finding nothing.
pub fn check_key_types(schema: &crate::model::TableSchema, id_raw: &str) -> Result<(), String> {
    let keys = &schema.primary_key.columns;
    for (column, raw) in keys.iter().zip(parse_pk_values(id_raw, keys.len())) {
        let type_data = schema.columns.iter().find(|c| c.name == *column).map_or("", |c| c.type_data.as_str());
        let numeric = type_data.to_ascii_lowercase().contains("int") && !is_bool_type(type_data);
        if numeric && raw.trim().parse::<i64>().is_err() {
            return Err(format!("{}{} not found", crate::nocode::repositories::data_update_repo::NOT_FOUND_PREFIX, id_raw));
        }
    }
    Ok(())
}

/// `WHERE` text (`a = ? AND b = ?`) and typed parameters selecting the row
/// addressed by a `/{route}/{id}` path, including composite `a~b` keys.
pub fn pk_where_clause(schema: &crate::model::TableSchema, id_raw: &str) -> (String, Vec<DbParam>) {
    let typed = |col: &str, raw: &str| {
        let type_data = schema.columns.iter().find(|c| c.name == col).map_or("", |c| c.type_data.as_str());
        dbparam_from_str_and_type(raw, type_data)
    };
    match schema.primary_key.columns.as_slice() {
        [] => ("id = ?".to_string(), vec![typed("id", id_raw)]),
        [col] => (format!("{} = ?", col), vec![typed(col, id_raw)]),
        cols => {
            let parts = parse_pk_values(id_raw, cols.len());
            let part = |i: usize| parts.get(i).map_or("", String::as_str);
            (
                cols.iter().map(|c| format!("{} = ?", c)).collect::<Vec<_>>().join(" AND "),
                cols.iter().enumerate().map(|(i, c)| typed(c, part(i))).collect(),
            )
        }
    }
}

/// Read a row and keep it locked until the transaction ends (SQLite has no row
/// locks). `where_sql` uses `?` placeholders.
pub fn select_for_update_sql(table: &str, where_sql: &str, dialect: &str) -> String {
    let sql = match dialect {
        "postgres" | "mysql" => format!("SELECT * FROM {} WHERE {} FOR UPDATE", table, where_sql),
        "mssql" => format!("SELECT * FROM {} WITH (UPDLOCK, ROWLOCK) WHERE {}", table, where_sql),
        _ => format!("SELECT * FROM {} WHERE {}", table, where_sql),
    };
    crate::database::state::rehydrate_placeholders(&sql, dialect)
}

/// Boolean column kinds. `bool`/`boolean` bind as a native boolean; `bit`/`tinyint(1)`
/// bind as integer `0`/`1` (the portable encoding for MySQL/MSSQL/SQLite).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoolKind {
    Native,
    Int01,
}

/// Classify a column type as boolean-like, if it is one.
pub fn bool_kind(type_data: &str) -> Option<BoolKind> {
    let td: String = type_data
        .to_ascii_lowercase()
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    if td.starts_with("bool") {
        return Some(BoolKind::Native);
    }
    if td == "bit" || td.starts_with("bit(") || td == "tinyint(1)" || td.starts_with("tinyint(1)") {
        return Some(BoolKind::Int01);
    }
    None
}

/// True when the column type is boolean-like (`bool`, `boolean`, `bit`, `tinyint(1)`).
pub fn is_bool_type(type_data: &str) -> bool {
    bool_kind(type_data).is_some()
}

/// Parse a loose boolean string: true/false, 1/0, yes/no, y/n, t/f, on/off (case-insensitive).
pub fn parse_bool_str(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "y" | "t" | "on" => Some(true),
        "false" | "0" | "no" | "n" | "f" | "off" => Some(false),
        _ => None,
    }
}

/// Parse a loose boolean from a JSON value (bool, 0/1 number, or boolean-ish string).
pub fn parse_bool_value(value: &JsonValue) -> Option<bool> {
    match value {
        JsonValue::Bool(b) => Some(*b),
        JsonValue::Number(n) => match n.as_f64() {
            Some(0.0) => Some(false),
            Some(1.0) => Some(true),
            _ => None,
        },
        JsonValue::String(s) => parse_bool_str(s),
        _ => None,
    }
}

fn bool_dbparam(b: bool, kind: BoolKind) -> DbParam {
    match kind {
        BoolKind::Native => DbParam::Bool(b),
        BoolKind::Int01 => DbParam::I64(b as i64),
    }
}

fn bool_json(b: bool, kind: BoolKind) -> JsonValue {
    match kind {
        BoolKind::Native => JsonValue::Bool(b),
        BoolKind::Int01 => serde_json::json!(b as i64),
    }
}

/// Coerce string input into typed DB parameter based on column type metadata.
pub fn dbparam_from_str_and_type(raw: &str, type_data: &str) -> DbParam {
    if let Some(kind) = bool_kind(type_data) {
        if let Some(b) = parse_bool_str(raw) {
            return bool_dbparam(b, kind);
        }
        return DbParam::Str(raw.to_string());
    }
    let td = type_data.to_ascii_lowercase();
    if td.contains("int") {
        if let Ok(n) = raw.parse::<i64>() {
            return DbParam::I64(n);
        }
        return DbParam::Str(raw.to_string());
    }
    if td.contains("float") || td.contains("double") || td.contains("decimal") || td.contains("money") || td.contains("numeric") || td.contains("real") {
        if let Ok(n) = raw.parse::<f64>()
            && crate::database::numeric::fits_f64(raw)
        {
            return DbParam::F64(n);
        }
        return DbParam::Str(raw.to_string());
    }
    DbParam::Str(raw.to_string())
}

/// Coerce a JSON body value into a typed DB parameter based on column type metadata.
/// Booleans (`true`/`false`, `"yes"`, `1`, ...) on boolean columns become `DbParam::Bool`
/// (bool/boolean) or `DbParam::I64(0|1)` (bit/tinyint(1)); JSON null becomes `DbParam::Null`.
pub fn dbparam_from_value_and_type(value: &JsonValue, type_data: &str) -> DbParam {
    if value.is_null() {
        return DbParam::Null;
    }
    if let Some(kind) = bool_kind(type_data) {
        if let Some(b) = parse_bool_value(value) {
            return bool_dbparam(b, kind);
        }
        return DbParam::Str(loose_str(value));
    }
    match value {
        JsonValue::Bool(b) => DbParam::Str(b.to_string()),
        JsonValue::Number(n) => {
            let td = type_data.to_ascii_lowercase();
            if td.contains("int") {
                if let Some(i) = n.as_i64() {
                    return DbParam::I64(i);
                }
                return DbParam::Str(n.to_string());
            }
            if let Some(i) = n.as_i64()
                && !(td.contains("float") || td.contains("double") || td.contains("decimal") || td.contains("money") || td.contains("numeric") || td.contains("real"))
            {
                return DbParam::I64(i);
            }
            n.as_f64().map(DbParam::F64).unwrap_or_else(|| DbParam::Str(n.to_string()))
        }
        JsonValue::String(s) => dbparam_from_str_and_type(s.trim(), type_data),
        other => DbParam::Str(other.to_string()),
    }
}

/// JSON response value for a body value, based on column type metadata (mirror of
/// [`dbparam_from_value_and_type`]).
pub fn json_value_from_value_and_type(value: &JsonValue, type_data: &str) -> JsonValue {
    if value.is_null() {
        return JsonValue::Null;
    }
    if let Some(kind) = bool_kind(type_data) {
        return match parse_bool_value(value) {
            Some(b) => bool_json(b, kind),
            None => JsonValue::String(loose_str(value)),
        };
    }
    match value {
        JsonValue::String(s) => json_value_from_str_and_type(s.trim(), type_data),
        other => other.clone(),
    }
}

/// Loose string form of a JSON scalar (strings untouched, no surrounding quotes).
fn loose_str(value: &JsonValue) -> String {
    match value {
        JsonValue::String(s) => s.trim().to_string(),
        JsonValue::Null => String::new(),
        other => other.to_string(),
    }
}

/// Coerce string input into JSON value based on column type metadata.
pub fn json_value_from_str_and_type(raw: &str, type_data: &str) -> JsonValue {
    if let Some(kind) = bool_kind(type_data) {
        if let Some(b) = parse_bool_str(raw) {
            return bool_json(b, kind);
        }
        return serde_json::json!(raw);
    }
    let td = type_data.to_ascii_lowercase();
    if td.contains("int") {
        if let Ok(n) = raw.parse::<i64>() {
            return serde_json::json!(n);
        }
        return serde_json::json!(raw);
    }
    if td.contains("float") || td.contains("double") || td.contains("decimal") || td.contains("money") || td.contains("numeric") || td.contains("real") {
        if let Ok(n) = raw.parse::<f64>()
            && crate::database::numeric::fits_f64(raw)
        {
            return serde_json::json!(n);
        }
        return serde_json::json!(raw);
    }
    serde_json::json!(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keyed(cols: &[(&str, &str)]) -> crate::model::TableSchema {
        let mut t = crate::model::TableSchema::default();
        t.primary_key.columns = cols.iter().map(|(n, _)| n.to_string()).collect();
        t.columns = cols
            .iter()
            .map(|(n, ty)| crate::model::Column { name: n.to_string(), type_data: ty.to_string(), ..Default::default() })
            .collect();
        t
    }

    #[test]
    fn tilde_splits_composite_keys_only() {
        assert_eq!(parse_pk_values("A~1", 1), vec!["A~1"]);
        assert_eq!(parse_pk_values("A~1", 2), vec!["A", "1"]);
        assert_eq!(validate_pk_path("A~1", 1).unwrap(), vec!["A~1"]);
        assert!(validate_pk_path("A", 2).is_err());
        assert!(validate_pk_path("A~ ", 2).is_err());
    }

    #[test]
    fn pk_filter_is_typed() {
        assert!(matches!(pk_filter(&keyed(&[("id", "bigint")]), "7"), Ok(QF::Eq(c, QV::I64(7))) if c == "id"));
        assert!(matches!(pk_filter(&keyed(&[("id", "varchar(20)")]), "0~7"), Ok(QF::Eq(_, QV::Str(s))) if s == "0~7"));
        match pk_filter(&keyed(&[("a", "varchar(5)"), ("b", "int")]), "x~3").unwrap() {
            QF::And(f) => assert!(matches!(f.as_slice(), [QF::Eq(_, QV::Str(_)), QF::Eq(_, QV::I64(3))])),
            other => panic!("{:?}", other),
        }
        assert!(pk_filter(&keyed(&[]), "1").is_err());
    }

    #[test]
    fn test_dbparam_from_str_and_type() {
        assert!(matches!(dbparam_from_str_and_type("12", "int"), DbParam::I64(12)));
        assert!(matches!(dbparam_from_str_and_type("12.5", "decimal"), DbParam::F64(v) if (v - 12.5).abs() < f64::EPSILON));
        assert!(matches!(dbparam_from_str_and_type("abc", "varchar"), DbParam::Str(v) if v == "abc"));
    }

    #[test]
    fn test_bool_kind_classification() {
        assert_eq!(bool_kind("bool"), Some(BoolKind::Native));
        assert_eq!(bool_kind("BOOLEAN"), Some(BoolKind::Native));
        assert_eq!(bool_kind("bit"), Some(BoolKind::Int01));
        assert_eq!(bool_kind("bit(1)"), Some(BoolKind::Int01));
        assert_eq!(bool_kind("tinyint(1)"), Some(BoolKind::Int01));
        assert_eq!(bool_kind("TINYINT (1)"), Some(BoolKind::Int01));
        assert_eq!(bool_kind("tinyint"), None, "plain tinyint is a number");
        assert_eq!(bool_kind("tinyint(4)"), None);
        assert_eq!(bool_kind("bigint"), None);
        assert_eq!(bool_kind("varchar(10)"), None);
        assert!(is_bool_type("boolean") && !is_bool_type("int"));
    }

    #[test]
    fn test_parse_bool_str() {
        for t in ["true", "TRUE", "1", "yes", "Y", "on", " t "] {
            assert_eq!(parse_bool_str(t), Some(true), "{}", t);
        }
        for f in ["false", "0", "no", "N", "off", "f"] {
            assert_eq!(parse_bool_str(f), Some(false), "{}", f);
        }
        assert_eq!(parse_bool_str("maybe"), None);
        assert_eq!(parse_bool_str(""), None);
    }

    #[test]
    fn test_dbparam_bool_typing_from_value() {
        use serde_json::json;
        // JSON bool on a native boolean column -> DbParam::Bool
        assert!(matches!(dbparam_from_value_and_type(&json!(true), "boolean"), DbParam::Bool(true)));
        assert!(matches!(dbparam_from_value_and_type(&json!(false), "bool"), DbParam::Bool(false)));
        // bit / tinyint(1) -> I64 0/1
        assert!(matches!(dbparam_from_value_and_type(&json!(true), "tinyint(1)"), DbParam::I64(1)));
        assert!(matches!(dbparam_from_value_and_type(&json!(false), "bit"), DbParam::I64(0)));
        // strings accepted on boolean columns
        assert!(matches!(dbparam_from_value_and_type(&json!("yes"), "boolean"), DbParam::Bool(true)));
        assert!(matches!(dbparam_from_value_and_type(&json!("0"), "boolean"), DbParam::Bool(false)));
        assert!(matches!(dbparam_from_value_and_type(&json!("no"), "tinyint(1)"), DbParam::I64(0)));
        // numbers 0/1 accepted
        assert!(matches!(dbparam_from_value_and_type(&json!(1), "bool"), DbParam::Bool(true)));
        // unparsable stays a string (caller decides to reject)
        assert!(matches!(dbparam_from_value_and_type(&json!("maybe"), "bool"), DbParam::Str(v) if v == "maybe"));
        // null -> Null
        assert!(matches!(dbparam_from_value_and_type(&serde_json::Value::Null, "bool"), DbParam::Null));
        // bool on a non-boolean column stays a string "true"
        assert!(matches!(dbparam_from_value_and_type(&json!(true), "varchar(10)"), DbParam::Str(v) if v == "true"));
    }

    #[test]
    fn test_dbparam_from_value_numbers() {
        use serde_json::json;
        assert!(matches!(dbparam_from_value_and_type(&json!(12), "int"), DbParam::I64(12)));
        assert!(matches!(dbparam_from_value_and_type(&json!(12), "decimal(10,2)"), DbParam::F64(v) if v == 12.0));
        assert!(matches!(dbparam_from_value_and_type(&json!(12.5), "decimal(10,2)"), DbParam::F64(v) if v == 12.5));
        assert!(matches!(dbparam_from_value_and_type(&json!("12.5"), "numeric"), DbParam::F64(v) if v == 12.5));
        assert!(matches!(dbparam_from_value_and_type(&json!(7), "varchar(5)"), DbParam::I64(7)));
        assert!(matches!(dbparam_from_value_and_type(&json!("abc"), "varchar(5)"), DbParam::Str(v) if v == "abc"));
    }

    #[test]
    fn test_str_and_json_bool_typing() {
        assert!(matches!(dbparam_from_str_and_type("true", "boolean"), DbParam::Bool(true)));
        assert!(matches!(dbparam_from_str_and_type("1", "tinyint(1)"), DbParam::I64(1)));
        assert!(matches!(dbparam_from_str_and_type("5", "tinyint"), DbParam::I64(5)));
        assert_eq!(json_value_from_str_and_type("true", "bool"), serde_json::json!(true));
        assert_eq!(json_value_from_str_and_type("yes", "tinyint(1)"), serde_json::json!(1));
    }

    #[test]
    fn test_json_value_from_str_and_type() {
        assert_eq!(json_value_from_str_and_type("12", "int"), serde_json::json!(12));
        assert_eq!(json_value_from_str_and_type("12.5", "money"), serde_json::json!(12.5));
        assert_eq!(json_value_from_str_and_type("abc", "varchar"), serde_json::json!("abc"));
    }
}

/// True when `''` is meaningless for `col` and must be bound as NULL: a nullable date/time,
/// numeric or boolean column. MySQL strict mode rejects `''` there (1292 / 1366 / 1265).
/// Text columns, where `''` is a real value, and NOT NULL columns are left alone.
pub fn empty_binds_null(col: &crate::model::Column) -> bool {
    let td = col.type_data.trim().to_ascii_lowercase();
    let temporal = td.starts_with("date") || td.starts_with("time") || td.contains("timestamp");
    let numeric = ["int", "float", "double", "decimal", "numeric", "money", "real"].iter().any(|t| td.contains(t));
    col.nullable && (temporal || numeric || is_bool_type(&td))
}

/// MySQL DATE/DATETIME/TIMESTAMP reject RFC 3339 text such as `2026-11-17T07:00:00Z` (error 1292),
/// which is exactly what the engine itself returns for those columns on read. A client that reads a
/// record and sends a value back must not fail, so on MySQL temporal columns the RFC 3339 form
/// (`T` separator, optional fraction, `Z`/`+00:00`) is rewritten to `YYYY-MM-DD HH:MM:SS`
/// (`YYYY-MM-DD` for DATE). Anything else is returned unchanged.
pub fn mysql_temporal_text(s: &str, type_data: &str, is_mysql: bool) -> String {
    let td = type_data.trim().to_ascii_lowercase();
    let temporal = td.starts_with("date") || td.starts_with("time") || td.contains("timestamp");
    if !is_mysql || !temporal {
        return s.to_string();
    }
    let b = s.as_bytes();
    let digits = |r: std::ops::Range<usize>| r.clone().all(|i| b.get(i).is_some_and(|c| c.is_ascii_digit()));
    if b.len() < 16 || !(digits(0..4) && b[4] == b'-' && digits(5..7) && b[7] == b'-' && digits(8..10)
        && (b[10] == b'T' || b[10] == b't') && digits(11..13) && b[13] == b':' && digits(14..16)) {
        return s.to_string();
    }
    let mut rest = &s[16..];
    let mut secs = "00";
    if rest.len() >= 3 && rest.as_bytes()[0] == b':' && rest[1..3].bytes().all(|c| c.is_ascii_digit()) {
        secs = &rest[1..3];
        rest = &rest[3..];
    }
    if let Some(r) = rest.strip_prefix('.') {
        rest = r.trim_start_matches(|c: char| c.is_ascii_digit());
    }
    if !(rest.is_empty() || rest == "Z" || rest == "z" || rest == "+00:00" || rest == "+0000" || rest == "-00:00") {
        return s.to_string(); // other offsets: leave as is rather than silently shifting the time
    }
    if td.starts_with("date") && !td.starts_with("datetime") {
        return s[0..10].to_string();
    }
    format!("{} {}:{}", &s[0..10], &s[11..16], secs)
}

#[cfg(test)]
mod empty_binds_null_tests {
    use super::empty_binds_null;
    use crate::model::Column;

    fn col(type_data: &str, nullable: bool) -> Column {
        Column { type_data: type_data.to_string(), nullable, ..Default::default() }
    }

    #[test]
    fn only_nullable_non_text_columns() {
        for t in ["date", "DATETIME(6)", "timestamp", "time", "decimal(15,4)", "int", "double", "tinyint(1)", "boolean"] {
            assert!(empty_binds_null(&col(t, true)), "{t}");
            assert!(!empty_binds_null(&col(t, false)), "NOT NULL {t}");
        }
        for t in ["varchar(20)", "text", "char(1)", "json"] {
            assert!(!empty_binds_null(&col(t, true)), "{t}");
        }
    }
}

#[cfg(test)]
mod mysql_temporal_text_tests {
    use super::mysql_temporal_text as f;
    #[test]
    fn rewrites_rfc3339_for_mysql_temporal_columns() {
        assert_eq!(f("2026-11-17T07:00:00Z", "datetime", true), "2026-11-17 07:00:00");
        assert_eq!(f("2026-11-17T07:00:00.123Z", "DATETIME", true), "2026-11-17 07:00:00");
        assert_eq!(f("2026-11-17T07:00", "datetime", true), "2026-11-17 07:00:00");
        assert_eq!(f("2026-11-17T07:00:00+00:00", "timestamp", true), "2026-11-17 07:00:00");
        assert_eq!(f("2026-11-17T00:00:00Z", "date", true), "2026-11-17");
    }
    #[test]
    fn leaves_everything_else() {
        assert_eq!(f("2026-11-17 07:00:00", "datetime", true), "2026-11-17 07:00:00");
        assert_eq!(f("2026-11-17T07:00:00Z", "varchar(30)", true), "2026-11-17T07:00:00Z");
        assert_eq!(f("2026-11-17T07:00:00Z", "datetime", false), "2026-11-17T07:00:00Z");
        assert_eq!(f("2026-11-17T07:00:00+07:00", "datetime", true), "2026-11-17T07:00:00+07:00");
        assert_eq!(f("", "datetime", true), "");
    }
}

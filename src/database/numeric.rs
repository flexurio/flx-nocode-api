//! Shared numeric -> JSON conversions for the SQL row decoders.

use serde_json::Value;

/// DECIMAL/NUMERIC -> JSON number: integral values within i64 stay integers, others
/// become a JSON number that reads back as the same decimal (`98.79`). One with more digits
/// than a double holds (about 15) becomes its exact text instead of a rounded number.
pub(crate) fn decimal_to_json(d: rust_decimal::Decimal) -> Value {
    use rust_decimal::prelude::ToPrimitive;
    let n = d.normalize();
    if n.scale() == 0
        && let Some(i) = n.to_i64()
    {
        return Value::Number(i.into());
    }
    // Parse the decimal text rather than `to_f64()`: correctly rounded, so the
    // shortest JSON repr is the stored value itself.
    let text = n.to_string();
    text.parse::<f64>()
        .ok()
        .filter(|_| fits_f64(&text))
        .and_then(serde_json::Number::from_f64)
        .map(Value::Number)
        .unwrap_or(Value::String(text))
}

/// Can an f64 hold `raw` without changing its value? DECIMAL text beyond 15 digits may not fit
/// and is then sent to the database as text, which every supported server converts exactly.
pub(crate) fn fits_f64(raw: &str) -> bool {
    let Ok(exact) = raw.trim().parse::<rust_decimal::Decimal>() else { return true };
    raw.trim().parse::<f64>().is_ok_and(|f| f.to_string().parse::<rust_decimal::Decimal>().is_ok_and(|d| d == exact))
}

/// Text of a numeric column as a bound parameter: `Null` when empty, `None` when it is not a
/// number (or not a whole one for `int`).
pub(crate) fn number_param(raw: &str, int: bool) -> Option<super::state::DbParam> {
    use super::state::DbParam;
    use rust_decimal::prelude::ToPrimitive;
    let raw = raw.trim();
    if raw.is_empty() {
        return Some(DbParam::Null);
    }
    if int {
        let whole = || raw.parse::<rust_decimal::Decimal>().ok().filter(|d| d.fract().is_zero())?.to_i64();
        return raw.parse::<i64>().ok().or_else(whole).map(DbParam::I64);
    }
    let f = raw.parse::<f64>().ok().filter(|f| f.is_finite())?;
    Some(if fits_f64(raw) { DbParam::F64(f) } else { DbParam::Str(raw.to_string()) })
}

/// REAL (f32) -> JSON number without widening noise (`0.1f32` -> `0.1`, not
/// `0.10000000149011612`).
#[allow(dead_code)] // only the postgres/mssql decoders use it
pub(crate) fn f32_to_json(v: f32) -> Value {
    v.to_string()
        .parse::<f64>()
        .ok()
        .and_then(serde_json::Number::from_f64)
        .map(Value::Number)
        .unwrap_or(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::{decimal_to_json, f32_to_json};
    use rust_decimal::Decimal;
    use serde_json::json;
    use std::str::FromStr;

    #[test]
    fn decimal_becomes_number() {
        assert_eq!(decimal_to_json(Decimal::from_str("1234.5678").unwrap()), json!(1234.5678));
        assert_eq!(decimal_to_json(Decimal::from_str("98.7900").unwrap()), json!(98.79));
        assert_eq!(decimal_to_json(Decimal::from_str("1.0000").unwrap()), json!(1));
        assert_eq!(decimal_to_json(Decimal::from_str("0").unwrap()), json!(0));
        assert_eq!(decimal_to_json(Decimal::from_str("-3.5").unwrap()), json!(-3.5));
        assert_eq!(decimal_to_json(Decimal::from_str("12345678901234567.89").unwrap()), json!("12345678901234567.89"));
    }

    #[test]
    fn long_decimals_stay_text() {
        for s in ["12.5", "0.1", "99999999.99", "1e3", "abc", "1234567890123.45"] {
            assert!(super::fits_f64(s), "{s}");
        }
        assert!(!super::fits_f64("12345678901234567.89"));
        use crate::database::state::DbParam;
        assert!(matches!(super::number_param("12345678901234567.89", false), Some(DbParam::Str(_))));
        assert!(matches!(super::number_param("3.0", true), Some(DbParam::I64(3))));
        assert!(matches!(super::number_param(" ", true), Some(DbParam::Null)));
        assert!(super::number_param("2.5", true).is_none() && super::number_param("abc", false).is_none());
    }

    /// Every DECIMAL(10,2) boundary and awkward binary fraction serializes back
    /// to exactly the stored text.
    #[test]
    fn decimal_10_2_serializes_exactly() {
        for s in ["0.01", "0.1", "0.3", "1.15", "19.99", "1.01", "33.33", "-0.07",
                  "99999999.99", "-99999999.99", "12345678.9", "4.35", "8.07"] {
            let v = decimal_to_json(Decimal::from_str(s).unwrap());
            assert_eq!(serde_json::to_string(&v).unwrap(), s, "value {s}");
        }
        // Trailing zeros are not significant in a JSON number.
        let v = decimal_to_json(Decimal::from_str("12.50").unwrap());
        assert_eq!(serde_json::to_string(&v).unwrap(), "12.5");
    }

    #[test]
    fn f32_keeps_its_short_form() {
        assert_eq!(serde_json::to_string(&f32_to_json(0.1)).unwrap(), "0.1");
        assert_eq!(serde_json::to_string(&f32_to_json(98.79)).unwrap(), "98.79");
    }
}

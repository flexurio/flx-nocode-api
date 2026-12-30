//! Shared numeric -> JSON conversions for the SQL row decoders.

use serde_json::Value;

/// DECIMAL/NUMERIC -> JSON number: integral values within i64 stay integers, others
/// become the f64 nearest to the decimal text (so `98.79` serializes as `98.79`,
/// exact up to 15 significant digits). A value f64 cannot represent finitely falls
/// back to its exact string.
pub(crate) fn decimal_to_json(d: rust_decimal::Decimal) -> Value {
    use rust_decimal::prelude::ToPrimitive;
    let n = d.normalize();
    if n.scale() == 0 {
        if let Some(i) = n.to_i64() {
            return Value::Number(i.into());
        }
    }
    // Parse the decimal text rather than `to_f64()`: correctly rounded, so the
    // shortest JSON repr is the stored value itself.
    n.to_string()
        .parse::<f64>()
        .ok()
        .and_then(serde_json::Number::from_f64)
        .map(Value::Number)
        .unwrap_or_else(|| Value::String(d.to_string()))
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

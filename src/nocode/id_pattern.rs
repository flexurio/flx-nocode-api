//! Brace syntax of `columns[].function`: `DRAF-{YYYY}-{0000ID}`.
//!
//! A pattern containing a `{000ID}` counter token is read as free text with embedded
//! tokens, so any separator works. Patterns without one keep the original
//! "split on `/`" behaviour (`INV/%Y/000ID`) and are not handled here.

use chrono::{DateTime, Utc};
use serde_json::Value;

const ROMAN_MONTHS: [&str; 12] = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"];

#[derive(Debug, Clone, PartialEq)]
enum Part {
    Literal(String),
    /// chrono format of a date token.
    Date(&'static str),
    RomanMonth,
    /// Dotted path of `{request.<path>}`.
    Request(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct IdPattern {
    before: Vec<Part>,
    after: Vec<Part>,
    width: usize,
}

/// A pattern with everything but the running number filled in.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedId {
    pub prefix: String,
    pub suffix: String,
    width: usize,
}

/// Width of a counter token body (`0000ID` -> 4, `ID` -> 1); `None` for anything else.
fn counter_width(token: &str) -> Option<usize> {
    let digits = token.strip_suffix("ID").or_else(|| token.strip_suffix("id"))?;
    digits.chars().all(|c| c.is_ascii_digit()).then(|| digits.len().max(1))
}

fn date_format(token: &str) -> Option<&'static str> {
    match token {
        "YYYY" | "yyyy" => Some("%Y"),
        "YY" | "yy" => Some("%y"),
        "MM" | "mm" => Some("%m"),
        "DD" | "dd" => Some("%d"),
        _ => None,
    }
}

/// Bodies of all closed `{…}` tokens in `pattern`.
fn brace_tokens(pattern: &str) -> impl Iterator<Item = &str> {
    pattern.split('{').skip(1).filter_map(|s| s.split_once('}').map(|(token, _)| token))
}

/// Split literal text on the `%Y` / `%m` / `%d` / `%mROMAWI` tokens of the `/` syntax.
fn push_text(parts: &mut Vec<Part>, mut text: &str) {
    let tokens = [
        ("%mROMAWI", Part::RomanMonth),
        ("%Y", Part::Date("%Y")),
        ("%m", Part::Date("%m")),
        ("%d", Part::Date("%d")),
    ];
    let mut literal = String::new();
    while let Some(c) = text.chars().next() {
        if let Some((token, part)) = tokens.iter().find(|(token, _)| text.starts_with(token)) {
            if !literal.is_empty() {
                parts.push(Part::Literal(std::mem::take(&mut literal)));
            }
            parts.push(part.clone());
            text = &text[token.len()..];
        } else {
            literal.push(c);
            text = &text[c.len_utf8()..];
        }
    }
    if !literal.is_empty() {
        parts.push(Part::Literal(literal));
    }
}

impl IdPattern {
    /// `Ok(None)` when `pattern` has no `{000ID}` token, i.e. uses the `/` syntax.
    pub fn parse(pattern: &str) -> Result<Option<Self>, String> {
        if !brace_tokens(pattern).any(|t| counter_width(t).is_some()) {
            return Ok(None);
        }
        let mut before = Vec::new();
        let mut counter: Option<(usize, Vec<Part>)> = None;
        let mut rest = pattern;
        loop {
            let parts = counter.as_mut().map_or(&mut before, |(_, after)| after);
            let Some((text, tail)) = rest.split_once('{') else {
                push_text(parts, rest);
                break;
            };
            push_text(parts, text);
            let (token, tail) = tail
                .split_once('}')
                .ok_or_else(|| format!("function '{}' has an unclosed '{{'", pattern))?;
            if let Some(width) = counter_width(token) {
                if counter.is_some() {
                    return Err(format!("function '{}' has more than one {{…ID}} counter", pattern));
                }
                counter = Some((width, Vec::new()));
            } else if let Some(format) = date_format(token) {
                parts.push(Part::Date(format));
            } else if let Some(path) = token.strip_prefix("request.").filter(|p| !p.is_empty()) {
                parts.push(Part::Request(path.to_string()));
            } else {
                return Err(format!(
                    "function '{}' has unknown token '{{{}}}' (supported: {{YYYY}}, {{YY}}, {{MM}}, {{DD}}, {{request.field}}, {{0000ID}})",
                    pattern, token
                ));
            }
            rest = tail;
        }
        Ok(counter.map(|(width, after)| Self { before, after, width }))
    }

    /// Top-level body fields read by `{request.…}` tokens.
    pub fn request_fields(&self) -> impl Iterator<Item = &str> {
        self.before.iter().chain(&self.after).filter_map(|p| match p {
            Part::Request(path) => path.split('.').next(),
            _ => None,
        })
    }

    /// Fill in the date (UTC, like `%Y`) and request tokens. A missing or empty request value
    /// is an error: it would silently produce a malformed document number.
    pub fn resolve(&self, body: &Value, now: DateTime<Utc>) -> Result<ResolvedId, String> {
        let render = |parts: &[Part]| -> Result<String, String> {
            let mut out = String::new();
            for part in parts {
                match part {
                    Part::Literal(s) => out.push_str(s),
                    Part::Date(format) => out.push_str(&now.format(format).to_string()),
                    Part::RomanMonth => out.push_str(ROMAN_MONTHS[chrono::Datelike::month0(&now) as usize]),
                    Part::Request(path) => {
                        let value = match crate::database::state::get_by_path_value(body, path) {
                            Some(Value::String(s)) => s.trim().to_string(),
                            Some(v @ (Value::Number(_) | Value::Bool(_))) => v.to_string(),
                            _ => String::new(),
                        };
                        if value.is_empty() {
                            return Err(format!("Field '{}' is required to generate the id", path));
                        }
                        out.push_str(&value);
                    }
                }
            }
            Ok(out)
        };
        Ok(ResolvedId { prefix: render(&self.before)?, suffix: render(&self.after)?, width: self.width })
    }
}

impl ResolvedId {
    pub fn format(&self, number: i64) -> String {
        format!("{}{:0width$}{}", self.prefix, number, self.suffix, width = self.width)
    }

    /// Text that identifies the counter: the id without its number, so a date token
    /// resets the numbering wherever it stands.
    pub fn scope(&self) -> String {
        if self.suffix.is_empty() {
            self.prefix.clone()
        } else {
            format!("{}{{ID}}{}", self.prefix, self.suffix)
        }
    }

    /// Running number of an existing `id` of this scope.
    pub fn number_of(&self, id: &str) -> Option<i64> {
        let end = id.len().checked_sub(self.suffix.len())?;
        let (head, tail) = (id.get(..self.prefix.len())?, id.get(end..)?);
        // Ids compare case-insensitively on MySQL/MSSQL.
        if !head.eq_ignore_ascii_case(&self.prefix) || !tail.eq_ignore_ascii_case(&self.suffix) {
            return None;
        }
        let digits = id.get(self.prefix.len()..end)?;
        digits.chars().all(|c| c.is_ascii_digit()).then(|| digits.parse().ok())?
    }
}

/// Segments of a `/`-syntax pattern that do not mean what they appear to:
/// `(segment, what the engine does with it)`.
pub fn misread_segments(pattern: &str) -> Vec<(&str, &'static str)> {
    pattern
        .split('/')
        .filter_map(|segment| {
            if segment.contains("ID") {
                let digits = segment.replace("ID", "");
                (!digits.chars().all(|c| c.is_ascii_digit()))
                    .then_some((segment, "contains 'ID', so the whole segment is read as the running number and its text is lost"))
            } else if brace_tokens(segment).any(|t| date_format(t).is_some()) {
                Some((segment, "has a brace date token, which is only resolved together with a {0000ID} counter"))
            } else {
                None
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;

    fn resolve(pattern: &str, body: Value) -> Result<ResolvedId, String> {
        let now = Utc.with_ymd_and_hms(2026, 8, 5, 0, 0, 0).unwrap();
        IdPattern::parse(pattern)?.expect("brace pattern").resolve(&body, now)
    }

    #[test]
    fn any_separator_works() {
        let id = |p: &str, n| resolve(p, json!({ "shift": "J", "site": { "code": 7 } })).unwrap().format(n);
        assert_eq!(id("DRAF-{YYYY}-{0000ID}", 142), "DRAF-2026-0142");
        assert_eq!(id("NC-{request.shift}-{YYYY}-{0000ID}", 52), "NC-J-2026-0052");
        assert_eq!(id("FP-{YY}-{0000ID}", 8), "FP-26-0008");
        assert_eq!(id("{request.site.code}.{MM}{DD}.{ID}", 12), "7.0805.12");
        assert_eq!(id("DRAF-%Y/%mROMAWI-{000ID}", 1), "DRAF-2026/VIII-001");
        assert_eq!(id("PAID-{YYYY}-{000ID}-é", 12345), "PAID-2026-12345-é");
    }

    #[test]
    fn slash_patterns_are_left_to_the_original_syntax() {
        for p in ["INV/%Y/000ID", "DRAF-%Y-0000ID", "{request.branch_id}/%Y/000ID", "{request.partnerID}/000ID", ""] {
            assert_eq!(IdPattern::parse(p), Ok(None), "{p}");
        }
    }

    #[test]
    fn invalid_patterns_and_missing_values_are_errors() {
        assert!(IdPattern::parse("A-{000ID}-{000ID}").unwrap_err().contains("more than one"));
        assert!(IdPattern::parse("A-{YEAR}-{000ID}").unwrap_err().contains("'{YEAR}'"));
        assert!(IdPattern::parse("A-{000ID}-{YYYY").unwrap_err().contains("unclosed"));
        for body in [json!({}), json!({ "code": null }), json!({ "code": " " })] {
            assert!(resolve("{request.code}-{000ID}", body).unwrap_err().contains("'code'"));
        }
        // A request value is never expanded as a pattern.
        assert_eq!(resolve("{request.code}-{0ID}", json!({ "code": "{YYYY}%Y" })).unwrap().format(1), "{YYYY}%Y-1");
    }

    #[test]
    fn scope_and_number_of_existing_ids() {
        let r = resolve("DRAF-{YYYY}-{0000ID}", json!({})).unwrap();
        assert_eq!(r.scope(), "DRAF-2026-");
        assert_eq!(r.number_of("DRAF-2026-0142"), Some(142));
        assert_eq!(r.number_of("draf-2026-10000"), Some(10000));
        for other in ["DRAF-2026-", "DRAF-2026-X-0001", "DRAF-2025-0001", "DRAF", "é"] {
            assert_eq!(r.number_of(other), None, "{other}");
        }
        let r = resolve("{000ID}/CC/{YYYY}", json!({})).unwrap();
        assert_eq!(r.scope(), "{ID}/CC/2026");
        assert_eq!(r.number_of("009/CC/2026"), Some(9));
        assert_eq!(r.number_of("/CC/2026"), None);
        assert_eq!(r.number_of("CC/2026"), None);
    }

    #[test]
    fn misread_segments_of_the_slash_syntax() {
        assert!(misread_segments("{request.code}/%Y/%m/000ID").is_empty());
        assert_eq!(misread_segments("DRAF-%Y-0000ID")[0].0, "DRAF-%Y-0000ID");
        assert_eq!(misread_segments("PAID/%Y/000ID")[0].0, "PAID");
        assert_eq!(misread_segments("INV/{YYYY}/000ID")[0].0, "{YYYY}");
    }
}

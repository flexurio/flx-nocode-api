//! E-mails and webhooks that `action_triggers` and `schedules` send. Both are rows of `flx_outbox`:
//! they leave exactly when the transaction that asked for them commits.

use serde::{Deserialize, Serialize};

use crate::nocode::email_queue::EmailJob;

/// `"a@x"`, `"a@x, b@x"` or `["a@x", "b@x"]`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum OneOrMany {
    One(String),
    Many(Vec<String>),
}

impl Default for OneOrMany {
    fn default() -> Self {
        OneOrMany::Many(Vec::new())
    }
}

impl OneOrMany {
    pub fn as_slice(&self) -> &[String] {
        match self {
            OneOrMany::One(s) => std::slice::from_ref(s),
            OneOrMany::Many(v) => v,
        }
    }
}

/// Keys of an action of type `email`. Every text may contain tokens.
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
pub struct EmailDef {
    #[serde(default)]
    pub to: OneOrMany,
    #[serde(default)]
    pub cc: OneOrMany,
    #[serde(default)]
    pub subject: String,
    /// Plain-text body.
    #[serde(default)]
    pub text: String,
    /// HTML body; token values are escaped.
    #[serde(default)]
    pub html: String,
    /// `email/<name>.html` in `LOC_CONFIG`.
    #[serde(default)]
    pub template: String,
}

fn escape_html(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

/// Length of the brace block at the start of `text`, braces included.
fn block_len(text: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (i, c) in text.char_indices() {
        match c {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i + 1);
                }
            }
            _ => {}
        }
    }
    None
}

/// Is `{inner}` a style rule rather than a token?
fn is_css(inner: &str) -> bool {
    let head = inner.split(':').next().unwrap_or("");
    if head.starts_with("now") || matches!(head, "date" | "calc" | "math" | "eval" | "if" | "case" | "seq" | "sequence") {
        return false;
    }
    inner.trim().is_empty() || inner.contains([':', ';', '\n']) || inner.starts_with(char::is_whitespace)
}

/// Replace every `{token}` with `write(resolve("{token}"))`.
fn expand(template: &str, html: bool, resolve: &dyn Fn(&str) -> String, write: &dyn Fn(&str) -> String) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        out.push_str(&rest[..start]);
        rest = &rest[start..];
        match block_len(rest) {
            Some(len) if !(html && is_css(&rest[1..len - 1])) => {
                out.push_str(&write(&resolve(&rest[..len])));
                rest = &rest[len..];
            }
            _ => {
                out.push('{');
                rest = &rest[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

fn template_file(name: &str) -> Result<String, String> {
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-')) {
        return Err(format!("template '{}' may only contain letters, digits, _ and -", name));
    }
    let dir = std::env::var("LOC_CONFIG").unwrap_or_else(|_| "config".into());
    let path = std::path::Path::new(&dir).join("email").join(format!("{}.html", name));
    std::fs::read_to_string(&path).map_err(|e| format!("template '{}': email/{}.html: {}", name, name, e))
}

impl EmailDef {
    /// The message with every token filled in; `None` when nobody would receive it.
    pub fn render(&self, resolve: &dyn Fn(&str) -> String) -> Result<Option<EmailJob>, String> {
        let plain = |t: &str| expand(t, false, resolve, &str::to_string);
        let people = |list: &OneOrMany| -> Vec<String> {
            let mut out: Vec<String> = Vec::new();
            for entry in list.as_slice() {
                for address in plain(entry).split([',', ';']).map(str::trim).filter(|a| !a.is_empty()) {
                    if !out.iter().any(|a| a.eq_ignore_ascii_case(address)) {
                        out.push(address.to_string());
                    }
                }
            }
            out
        };
        let to = people(&self.to);
        if to.is_empty() {
            return Ok(None);
        }
        let subject = plain(&self.subject).split_whitespace().collect::<Vec<_>>().join(" ");
        let html = match self.template.trim() {
            "" => self.html.clone(),
            name => template_file(name)?,
        };
        let body = if html.is_empty() { plain(&self.text) } else { expand(&html, true, resolve, &escape_html) };
        let mut job = EmailJob::new(to, people(&self.cc), subject, body);
        job.is_html = !html.is_empty();
        Ok(Some(job))
    }

    pub fn lint(&self) -> Vec<String> {
        let mut out = Vec::new();
        if self.to.as_slice().iter().all(|a| a.trim().is_empty()) {
            out.push("requires 'to'".to_string());
        }
        if self.subject.trim().is_empty() {
            out.push("requires 'subject'".to_string());
        }
        if [&self.text, &self.html, &self.template].iter().filter(|s| !s.trim().is_empty()).count() != 1 {
            out.push("requires one of 'text', 'html' and 'template'".to_string());
        }
        if !self.template.trim().is_empty()
            && let Err(e) = template_file(self.template.trim())
        {
            out.push(e);
        }
        out
    }
}

/// `url` with its tokens filled in. They may only appear behind the host, and are percent-encoded:
/// a record cannot choose who receives the message.
pub fn webhook_url(url: &str, resolve: &dyn Fn(&str) -> String) -> Result<String, String> {
    let url = url.trim();
    let host = url.split_once("://").filter(|(scheme, _)| matches!(*scheme, "http" | "https")).map(|(_, rest)| rest.split(['/', '?', '#']).next().unwrap_or(""));
    match host {
        Some(h) if !h.is_empty() && !h.contains(['{', '}']) => Ok(expand(url, false, resolve, &|v| urlencoding::encode(v).into_owned())),
        _ => Err(format!("url '{}' must start with http:// or https:// and a fixed host", url)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolve(token: &str) -> String {
        match token {
            "{parent.mail}" => "a@x.id; b@x.id",
            "{parent.name}" => "<b>Budi & Co</b>",
            "{parent.note}" => "one\r\nBcc: all@x.id",
            "{if: a > 1 ? 'x;y' : 'z'}" => "x;y",
            _ => "",
        }
        .to_string()
    }

    #[test]
    fn mail_is_filled_in_and_escaped() {
        let def = EmailDef {
            to: OneOrMany::Many(vec!["{parent.mail}".into(), "A@x.id".into()]),
            subject: "Order {parent.note}".into(),
            html: "<style>p{color:red} .a { margin: 0 }</style><p>{parent.name} {if: a > 1 ? 'x;y' : 'z'}</p>".into(),
            ..Default::default()
        };
        assert!(def.lint().is_empty());
        let job = def.render(&resolve).unwrap().unwrap();
        assert_eq!(job.to, ["a@x.id", "b@x.id"]);
        assert_eq!(job.subject, "Order one Bcc: all@x.id");
        assert!(job.is_html);
        assert_eq!(job.content_email, "<style>p{color:red} .a { margin: 0 }</style><p>&lt;b&gt;Budi &amp; Co&lt;/b&gt; x;y</p>");
        let nobody = EmailDef { to: OneOrMany::One("{parent.none}".into()), ..def };
        assert!(nobody.render(&resolve).unwrap().is_none());
        assert!(!EmailDef { template: "../secret".into(), ..Default::default() }.lint().is_empty());
    }

    #[test]
    fn a_record_cannot_move_a_webhook() {
        assert_eq!(webhook_url("https://x.id/o/{parent.name}?a=1", &resolve).unwrap(), "https://x.id/o/%3Cb%3EBudi%20%26%20Co%3C%2Fb%3E?a=1");
        for bad in ["https://{parent.name}/x", "ftp://x.id/", "x.id", "https:///x"] {
            assert!(webhook_url(bad, &resolve).is_err(), "{bad}");
        }
    }
}

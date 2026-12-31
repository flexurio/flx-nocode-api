//! The expression language of the configuration: conditions, validations, computed columns and
//! `{calc:}` / `{if:}` templates. Numbers are exact decimals; there is no access to SQL, files or
//! the network.
//!
//! ```text
//! status == 'APPROVED' and total > 1000000
//! round(qty * price * (1 - discount / 100), 2)
//! sum(items, qty * price)          count(items, qty <= 0) == 0
//! if(date_diff(due_date, today(), 'day') < 0, 'LATE', 'OK')
//! ```
//!
//! `null` spreads through arithmetic, equals only `null` and is never smaller or larger than
//! anything. Aggregates skip it.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, RwLock};

use chrono::{DateTime, Datelike, Duration, Months, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::{Decimal, MathematicalOps, RoundingStrategy};
use serde_json::{Map, Value};

/// Where names in an expression get their value from.
pub trait Scope {
    /// Value of a dotted name, `None` when it means nothing here.
    fn get(&self, name: &str) -> Option<Value>;
    /// `has_role('name')` of the caller.
    fn has_role(&self, _role: &str) -> bool {
        false
    }
}

impl<F: Fn(&str) -> Option<Value>> Scope for F {
    fn get(&self, name: &str) -> Option<Value> {
        self(name)
    }
}

/// One record and the caller. A column without a value is `null`.
pub struct RecordScope<'a> {
    pub record: &'a Map<String, Value>,
    /// Stored record before the change (`old.<column>`).
    pub old: Option<&'a Map<String, Value>>,
    pub claims: Option<&'a crate::auth::Claims>,
}

impl Scope for RecordScope<'_> {
    fn get(&self, name: &str) -> Option<Value> {
        if let Some(key) = name.strip_prefix("user.") {
            return Some(user_value(self.claims, key));
        }
        if let Some(key) = name.strip_prefix("old.") {
            return Some(self.old.and_then(|o| lookup(o, key)).unwrap_or(Value::Null));
        }
        Some(lookup(self.record, name.strip_prefix("record.").unwrap_or(name)).unwrap_or(Value::Null))
    }

    fn has_role(&self, role: &str) -> bool {
        self.claims.is_some_and(|c| c.has_role(role))
    }
}

/// `{user.<key>}` as JSON.
pub fn user_value(claims: Option<&crate::auth::Claims>, key: &str) -> Value {
    use crate::database::state::{DbParam, resolve_user_placeholder_param};
    match resolve_user_placeholder_param(key, claims) {
        Ok(DbParam::I64(i)) => Value::from(i),
        Ok(DbParam::F64(f)) => Value::from(f),
        Ok(DbParam::Bool(b)) => Value::from(b),
        Ok(DbParam::Str(s)) => Value::from(s),
        Ok(DbParam::Null) | Err(_) => Value::Null,
    }
}

/// Value at a dotted path. Through a list it collects the values of all rows.
pub fn lookup(root: &Map<String, Value>, path: &str) -> Option<Value> {
    let (first, rest) = path.split_once('.').map_or((path, None), |(a, b)| (a, Some(b)));
    let value = root.get(first)?;
    let Some(rest) = rest else { return Some(value.clone()) };
    match value {
        Value::Object(map) => lookup(map, rest),
        Value::Array(rows) => {
            Some(Value::Array(rows.iter().filter_map(Value::as_object).filter_map(|r| lookup(r, rest)).collect()))
        }
        _ => None,
    }
}

// ── Syntax tree ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

#[derive(Debug, Clone, PartialEq)]
enum Node {
    Lit(V),
    Name(String),
    Not(Box<Node>),
    Neg(Box<Node>),
    Bin(Op, Box<Node>, Box<Node>),
    In(Box<Node>, Vec<Node>),
    If(Box<Node>, Box<Node>, Box<Node>),
    Call(String, Vec<Node>),
}

/// Runtime value.
#[derive(Debug, Clone, PartialEq)]
pub enum V {
    Null,
    Bool(bool),
    Num(Decimal),
    Str(String),
    List(Vec<Value>),
}

impl V {
    pub fn from_json(v: &Value) -> V {
        match v {
            Value::Null => V::Null,
            Value::Bool(b) => V::Bool(*b),
            Value::Number(n) => parse_decimal(&n.to_string()).map_or(V::Null, V::Num),
            Value::String(s) => V::Str(s.clone()),
            Value::Array(a) => V::List(a.clone()),
            Value::Object(_) => V::Str(v.to_string()),
        }
    }

    pub fn into_json(self) -> Value {
        match self {
            V::Null => Value::Null,
            V::Bool(b) => Value::Bool(b),
            V::Num(d) => decimal_json(d),
            V::Str(s) => Value::String(s),
            V::List(l) => Value::Array(l),
        }
    }

    pub fn truthy(&self) -> bool {
        match self {
            V::Null => false,
            V::Bool(b) => *b,
            V::Num(n) => !n.is_zero(),
            V::Str(s) => !matches!(s.trim().to_ascii_lowercase().as_str(), "" | "0" | "false"),
            V::List(l) => !l.is_empty(),
        }
    }

    /// Number, also from numeric text: some drivers return DECIMAL as text.
    fn number(&self) -> Option<Decimal> {
        match self {
            V::Num(n) => Some(*n),
            V::Bool(b) => Some(Decimal::from(u8::from(*b))),
            V::Str(s) => parse_decimal(s.trim()),
            V::Null | V::List(_) => None,
        }
    }

    fn text(&self) -> String {
        match self {
            V::Null => String::new(),
            V::Bool(b) => b.to_string(),
            V::Num(n) => n.normalize().to_string(),
            V::Str(s) => s.clone(),
            V::List(l) => Value::Array(l.clone()).to_string(),
        }
    }
}

fn parse_decimal(s: &str) -> Option<Decimal> {
    Decimal::from_str_exact(s).ok().or_else(|| s.parse().ok()).or_else(|| Decimal::from_scientific(s).ok())
}

/// JSON number when it keeps every digit, otherwise the exact text.
pub fn decimal_json(d: Decimal) -> Value {
    let v = crate::database::numeric::decimal_to_json(d);
    match &v {
        Value::Number(n) if parse_decimal(&n.to_string()) != Some(d) => Value::String(d.normalize().to_string()),
        _ => v,
    }
}

// ── Parser ────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Num(Decimal),
    Str(String),
    Name(String),
    Sym(&'static str),
}

const SYMBOLS: [&str; 22] = [
    "&&", "||", "==", "!=", "<>", ">=", "<=", ">", "<", "=", "!", "+", "-", "*", "/", "%", "(", ")", ",", "?", ":", "{",
];

fn tokenize(src: &str) -> Result<Vec<Tok>, String> {
    let chars: Vec<char> = src.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
        } else if c.is_ascii_digit() || (c == '.' && chars.get(i + 1).is_some_and(char::is_ascii_digit)) {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                i += 1;
            }
            let text: String = chars[start..i].iter().collect();
            out.push(Tok::Num(parse_decimal(&text).ok_or_else(|| format!("Invalid number '{}'", text))?));
        } else if c == '\'' || c == '"' {
            // A doubled quote stands for itself, as in SQL.
            let mut text = String::new();
            i += 1;
            loop {
                match chars.get(i) {
                    None => return Err(format!("Missing closing {} in '{}'", c, src)),
                    Some(q) if *q == c && chars.get(i + 1) == Some(&c) => {
                        text.push(c);
                        i += 2;
                    }
                    Some(q) if *q == c => {
                        i += 1;
                        break;
                    }
                    Some(other) => {
                        text.push(*other);
                        i += 1;
                    }
                }
            }
            out.push(Tok::Str(text));
        } else if c == '{' {
            // `{parent.qty}` is the name parent.qty.
            let end = chars[i..].iter().position(|c| *c == '}').ok_or_else(|| format!("Missing '}}' in '{}'", src))? + i;
            let name: String = chars[i + 1..end].iter().collect::<String>().trim().to_string();
            if name.is_empty() || name.contains('{') {
                return Err(format!("Invalid reference '{{{}}}'", name));
            }
            out.push(Tok::Name(name));
            i = end + 1;
        } else if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '.') {
                i += 1;
            }
            // `user.has_role:qa-manager`
            if chars[start..i].iter().collect::<String>() == "user.has_role" && chars.get(i) == Some(&':') {
                i += 1;
                while i < chars.len() && (chars[i].is_alphanumeric() || matches!(chars[i], '_' | '-')) {
                    i += 1;
                }
            }
            out.push(Tok::Name(chars[start..i].iter().collect()));
        } else {
            let sym = SYMBOLS
                .iter()
                .find(|s| s.chars().enumerate().all(|(k, sc)| chars.get(i + k) == Some(&sc)))
                .ok_or_else(|| format!("Unexpected character '{}' in '{}'", c, src))?;
            out.push(Tok::Sym(sym));
            i += sym.len();
        }
    }
    Ok(out)
}

/// Deepest nesting of parentheses and calls.
const MAX_DEPTH: usize = 64;

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
    depth: usize,
}

impl Parser {
    fn sym(&mut self, s: &str) -> bool {
        let hit = matches!(self.toks.get(self.pos), Some(Tok::Sym(t)) if *t == s);
        self.pos += usize::from(hit);
        hit
    }

    fn word(&mut self, w: &str) -> bool {
        let hit = matches!(self.toks.get(self.pos), Some(Tok::Name(n)) if n.eq_ignore_ascii_case(w));
        self.pos += usize::from(hit);
        hit
    }

    fn expect(&mut self, s: &str) -> Result<(), String> {
        if self.sym(s) { Ok(()) } else { Err(format!("Expected '{}'{}", s, self.found())) }
    }

    fn found(&self) -> String {
        match self.toks.get(self.pos) {
            None => " at the end".to_string(),
            Some(Tok::Num(n)) => format!(" before {}", n),
            Some(Tok::Str(s)) => format!(" before '{}'", s),
            Some(Tok::Name(s)) => format!(" before {}", s),
            Some(Tok::Sym(s)) => format!(" before '{}'", s),
        }
    }

    /// `condition ? a : b`, right-associative.
    fn ternary(&mut self) -> Result<Node, String> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err("Expression is nested too deeply".to_string());
        }
        let cond = self.or()?;
        let node = if self.sym("?") {
            let yes = self.ternary()?;
            self.expect(":")?;
            Node::If(Box::new(cond), Box::new(yes), Box::new(self.ternary()?))
        } else {
            cond
        };
        self.depth -= 1;
        Ok(node)
    }

    fn or(&mut self) -> Result<Node, String> {
        let mut left = self.and()?;
        while self.sym("||") || self.word("or") {
            left = Node::Bin(Op::Or, Box::new(left), Box::new(self.and()?));
        }
        Ok(left)
    }

    fn and(&mut self) -> Result<Node, String> {
        let mut left = self.not()?;
        while self.sym("&&") || self.word("and") {
            left = Node::Bin(Op::And, Box::new(left), Box::new(self.not()?));
        }
        Ok(left)
    }

    fn not(&mut self) -> Result<Node, String> {
        let mut negations = 0;
        while self.sym("!") || self.word("not") {
            negations += 1;
        }
        let node = self.comparison()?;
        Ok(if negations % 2 == 1 { Node::Not(Box::new(node)) } else { node })
    }

    fn comparison(&mut self) -> Result<Node, String> {
        let left = self.sum()?;
        const OPS: [(&str, Op); 8] = [
            ("==", Op::Eq),
            ("=", Op::Eq),
            ("!=", Op::Ne),
            ("<>", Op::Ne),
            (">=", Op::Ge),
            ("<=", Op::Le),
            (">", Op::Gt),
            ("<", Op::Lt),
        ];
        for (s, op) in OPS {
            if self.sym(s) {
                return Ok(Node::Bin(op, Box::new(left), Box::new(self.sum()?)));
            }
        }
        if self.word("is") {
            let negate = self.word("not");
            if !self.word("null") {
                return Err(format!("Expected 'null' after 'is'{}", self.found()));
            }
            let op = if negate { Op::Ne } else { Op::Eq };
            return Ok(Node::Bin(op, Box::new(left), Box::new(Node::Lit(V::Null))));
        }
        let start = self.pos;
        let negate = self.word("not");
        if self.word("in") {
            self.expect("(")?;
            let node = Node::In(Box::new(left), self.args()?);
            return Ok(if negate { Node::Not(Box::new(node)) } else { node });
        }
        self.pos = start;
        Ok(left)
    }

    fn sum(&mut self) -> Result<Node, String> {
        let mut left = self.product()?;
        loop {
            let op = if self.sym("+") {
                Op::Add
            } else if self.sym("-") {
                Op::Sub
            } else {
                return Ok(left);
            };
            left = Node::Bin(op, Box::new(left), Box::new(self.product()?));
        }
    }

    fn product(&mut self) -> Result<Node, String> {
        let mut left = self.unary()?;
        loop {
            let op = if self.sym("*") {
                Op::Mul
            } else if self.sym("/") {
                Op::Div
            } else if self.sym("%") {
                Op::Rem
            } else {
                return Ok(left);
            };
            left = Node::Bin(op, Box::new(left), Box::new(self.unary()?));
        }
    }

    fn unary(&mut self) -> Result<Node, String> {
        let mut negate = false;
        loop {
            if self.sym("-") {
                negate = !negate;
            } else if !self.sym("+") {
                break;
            }
        }
        let node = self.primary()?;
        Ok(if negate { Node::Neg(Box::new(node)) } else { node })
    }

    /// Arguments up to and including the closing parenthesis.
    fn args(&mut self) -> Result<Vec<Node>, String> {
        let mut args = Vec::new();
        if self.sym(")") {
            return Ok(args);
        }
        loop {
            args.push(self.ternary()?);
            if self.sym(")") {
                return Ok(args);
            }
            self.expect(",")?;
        }
    }

    fn primary(&mut self) -> Result<Node, String> {
        let Some(tok) = self.toks.get(self.pos).cloned() else {
            return Err("Unexpected end of expression".to_string());
        };
        self.pos += 1;
        match tok {
            Tok::Num(n) => Ok(Node::Lit(V::Num(n))),
            Tok::Str(s) => Ok(Node::Lit(V::Str(s))),
            Tok::Sym("(") => {
                let inner = self.ternary()?;
                self.expect(")")?;
                Ok(inner)
            }
            Tok::Name(name) => {
                if self.sym("(") {
                    let args = self.args()?;
                    let name = name.to_ascii_lowercase();
                    check_call(&name, args.len())?;
                    return Ok(if name == "if" {
                        let mut a = args.into_iter().map(Box::new);
                        match (a.next(), a.next(), a.next()) {
                            (Some(c), Some(y), n) => {
                                Node::If(c, y, n.unwrap_or_else(|| Box::new(Node::Lit(V::Null))))
                            }
                            _ => return Err("if() takes a condition and one or two values".to_string()),
                        }
                    } else {
                        Node::Call(name, args)
                    });
                }
                Ok(match name.to_ascii_lowercase().as_str() {
                    "true" => Node::Lit(V::Bool(true)),
                    "false" => Node::Lit(V::Bool(false)),
                    "null" => Node::Lit(V::Null),
                    _ => Node::Name(name),
                })
            }
            Tok::Sym(_) => {
                self.pos -= 1;
                Err(format!("Expected a value{}", self.found()))
            }
        }
    }
}

/// Name, fewest and most arguments of every function.
const FUNCTIONS: [(&str, usize, usize); 37] = [
    ("if", 2, 3),
    ("coalesce", 1, 32),
    ("round", 1, 2),
    ("floor", 1, 1),
    ("ceil", 1, 1),
    ("abs", 1, 1),
    ("power", 2, 2),
    ("min", 1, 32),
    ("max", 1, 32),
    ("sum", 1, 2),
    ("avg", 1, 2),
    ("count", 1, 2),
    ("any", 2, 2),
    ("all", 2, 2),
    ("len", 1, 1),
    ("upper", 1, 1),
    ("lower", 1, 1),
    ("trim", 1, 1),
    ("concat", 1, 32),
    ("substr", 2, 3),
    ("replace", 3, 3),
    ("contains", 2, 2),
    ("starts_with", 2, 2),
    ("ends_with", 2, 2),
    ("matches", 2, 2),
    ("pad_left", 3, 3),
    ("number", 1, 1),
    ("text", 1, 1),
    ("today", 0, 0),
    ("now", 0, 0),
    ("date", 1, 1),
    ("year", 1, 1),
    ("month", 1, 1),
    ("day", 1, 1),
    ("date_add", 3, 3),
    ("date_diff", 3, 3),
    ("has_role", 1, 1),
];

fn check_call(name: &str, args: usize) -> Result<(), String> {
    match FUNCTIONS.iter().find(|(n, _, _)| *n == name) {
        None => Err(format!("Unknown function '{}'", name)),
        Some((_, min, max)) if (*min..=*max).contains(&args) => Ok(()),
        Some((_, min, max)) if min == max => Err(format!("{}() takes {} argument(s)", name, min)),
        Some((_, min, max)) => Err(format!("{}() takes {} to {} arguments", name, min, max)),
    }
}

/// A parsed expression.
#[derive(Debug, Clone, PartialEq)]
pub struct Expr(Node);

impl Expr {
    /// Parse, or reuse an earlier parse of the same text.
    pub fn parse(src: &str) -> Result<Arc<Expr>, String> {
        static CACHE: LazyLock<RwLock<HashMap<String, Arc<Expr>>>> = LazyLock::new(Default::default);
        if let Some(e) = CACHE.read().unwrap_or_else(|e| e.into_inner()).get(src) {
            return Ok(e.clone());
        }
        let mut p = Parser { toks: tokenize(src)?, pos: 0, depth: 0 };
        if p.toks.is_empty() {
            return Err("Empty expression".to_string());
        }
        let node = p.ternary()?;
        if p.pos < p.toks.len() {
            return Err(format!("Unexpected text{}", p.found()));
        }
        let expr = Arc::new(Expr(node));
        let mut cache = CACHE.write().unwrap_or_else(|e| e.into_inner());
        if cache.len() >= 4096 {
            cache.clear();
        }
        cache.insert(src.to_string(), expr.clone());
        Ok(expr)
    }

    pub fn eval(&self, scope: &dyn Scope) -> Result<V, String> {
        eval(&self.0, scope)
    }

    /// Names read by the expression, for the config lint: `(name, list)` where `list` is the
    /// list whose rows the name belongs to (`qty` in `sum(items, qty)`).
    pub fn names(&self) -> Vec<(String, Option<String>)> {
        fn walk(n: &Node, list: Option<&str>, out: &mut Vec<(String, Option<String>)>) {
            match n {
                Node::Lit(_) => {}
                Node::Name(name) => out.push((name.clone(), list.map(str::to_string))),
                Node::Not(a) | Node::Neg(a) => walk(a, list, out),
                Node::Bin(_, a, b) => {
                    walk(a, list, out);
                    walk(b, list, out);
                }
                Node::In(a, items) => {
                    walk(a, list, out);
                    items.iter().for_each(|i| walk(i, list, out));
                }
                Node::If(a, b, c) => [a, b, c].into_iter().for_each(|n| walk(n, list, out)),
                Node::Call(name, args) => match (per_row(name, args.len()), &args[..]) {
                    (true, [Node::Name(rows), row_expr]) => {
                        out.push((rows.clone(), list.map(str::to_string)));
                        walk(row_expr, Some(rows), out);
                    }
                    _ => args.iter().for_each(|a| walk(a, list, out)),
                },
            }
        }
        let mut out = Vec::new();
        walk(&self.0, None, &mut out);
        out
    }
}

/// Evaluate `src` to a value.
pub fn eval_value(src: &str, scope: &dyn Scope) -> Result<Value, String> {
    Ok(Expr::parse(src)?.eval(scope)?.into_json())
}

/// Evaluate `src` as a condition.
pub fn eval_bool(src: &str, scope: &dyn Scope) -> Result<bool, String> {
    Ok(Expr::parse(src)?.eval(scope)?.truthy())
}

/// Evaluate `src` as a number; anything else, also `null`, is an error.
pub fn eval_number(src: &str, scope: &dyn Scope) -> Result<Decimal, String> {
    let v = Expr::parse(src)?.eval(scope)?;
    v.number().ok_or_else(|| format!("'{}' is not a number", src))
}

// ── Evaluation ────────────────────────────────────────────────────────────────

/// Does the second argument of this call run once per row of the first?
fn per_row(name: &str, args: usize) -> bool {
    args == 2 && matches!(name, "sum" | "avg" | "count" | "any" | "all")
}

/// Names of one row first, then of the document around it.
struct RowScope<'a> {
    row: &'a Map<String, Value>,
    outer: &'a dyn Scope,
}

impl Scope for RowScope<'_> {
    fn get(&self, name: &str) -> Option<Value> {
        lookup(self.row, name).or_else(|| self.outer.get(name))
    }

    fn has_role(&self, role: &str) -> bool {
        self.outer.has_role(role)
    }
}

fn eval(node: &Node, scope: &dyn Scope) -> Result<V, String> {
    Ok(match node {
        Node::Lit(v) => v.clone(),
        Node::Name(name) => V::from_json(&scope.get(name).ok_or_else(|| format!("Unknown name '{}'", name))?),
        Node::Not(a) => V::Bool(!eval(a, scope)?.truthy()),
        Node::Neg(a) => match eval(a, scope)? {
            V::Null => V::Null,
            v => V::Num(-number(&v)?),
        },
        Node::If(c, y, n) => eval(if eval(c, scope)?.truthy() { y } else { n }, scope)?,
        Node::Bin(Op::Or, a, b) => V::Bool(eval(a, scope)?.truthy() || eval(b, scope)?.truthy()),
        Node::Bin(Op::And, a, b) => V::Bool(eval(a, scope)?.truthy() && eval(b, scope)?.truthy()),
        Node::Bin(op, a, b) => binary(*op, eval(a, scope)?, eval(b, scope)?)?,
        Node::In(a, items) => {
            let v = eval(a, scope)?;
            for item in items {
                let hit = match eval(item, scope)? {
                    V::List(l) => l.iter().any(|i| equal(&v, &V::from_json(i))),
                    other => equal(&v, &other),
                };
                if hit {
                    return Ok(V::Bool(true));
                }
            }
            V::Bool(false)
        }
        Node::Call(name, args) if per_row(name, args.len()) => {
            let rows = match eval(&args[0], scope)? {
                V::Null => Vec::new(),
                V::List(rows) => rows,
                _ => return Err(format!("{}() needs a list as first argument", name)),
            };
            let mut values = Vec::with_capacity(rows.len());
            for row in &rows {
                let Some(row) = row.as_object() else {
                    return Err(format!("{}() needs a list of records", name));
                };
                values.push(eval(&args[1], &RowScope { row, outer: scope })?);
            }
            match name.as_str() {
                "any" => V::Bool(values.iter().any(V::truthy)),
                "all" => V::Bool(values.iter().all(V::truthy)),
                "count" => V::Num(Decimal::from(values.iter().filter(|v| v.truthy()).count())),
                _ => aggregate(name, &values)?,
            }
        }
        Node::Call(name, args) => {
            let args = args.iter().map(|a| eval(a, scope)).collect::<Result<Vec<_>, _>>()?;
            call(name, args, scope)?
        }
    })
}

fn number(v: &V) -> Result<Decimal, String> {
    v.number().ok_or_else(|| format!("'{}' is not a number", v.text()))
}

fn binary(op: Op, a: V, b: V) -> Result<V, String> {
    let order = |want: fn(Ordering) -> bool| V::Bool(compare(&a, &b).is_some_and(want));
    Ok(match op {
        Op::Eq => V::Bool(equal(&a, &b)),
        Op::Ne => V::Bool(!equal(&a, &b)),
        Op::Lt => order(Ordering::is_lt),
        Op::Le => order(Ordering::is_le),
        Op::Gt => order(Ordering::is_gt),
        Op::Ge => order(Ordering::is_ge),
        _ if a == V::Null || b == V::Null => V::Null,
        _ => {
            let (x, y) = (number(&a)?, number(&b)?);
            if y.is_zero() && matches!(op, Op::Div | Op::Rem) {
                return Err("Division by zero".to_string());
            }
            let r = match op {
                Op::Add => x.checked_add(y),
                Op::Sub => x.checked_sub(y),
                Op::Mul => x.checked_mul(y),
                Op::Div => x.checked_div(y),
                _ => x.checked_rem(y),
            };
            V::Num(r.ok_or("Number out of range")?)
        }
    })
}

fn equal(a: &V, b: &V) -> bool {
    match (a, b) {
        (V::Null, V::Null) => true,
        (V::Null, _) | (_, V::Null) => false,
        (V::Str(x), V::Str(y)) => {
            x == y || matches!((parse_date(x), parse_date(y)), (Some(x), Some(y)) if x == y)
        }
        // 'true' / 'false' as text, otherwise 0 / 1 as SQL drivers return booleans.
        (V::Bool(b), V::Str(s)) | (V::Str(s), V::Bool(b)) if s.eq_ignore_ascii_case(&b.to_string()) => true,
        (V::List(x), V::List(y)) => x == y,
        _ => matches!((a.number(), b.number()), (Some(x), Some(y)) if x == y),
    }
}

fn compare(a: &V, b: &V) -> Option<Ordering> {
    if let (Some(x), Some(y)) = (a.number(), b.number()) {
        return Some(x.cmp(&y));
    }
    match (a, b) {
        (V::Str(x), V::Str(y)) => Some(match (parse_date(x), parse_date(y)) {
            (Some(x), Some(y)) => x.cmp(&y),
            _ => x.cmp(y),
        }),
        _ => None,
    }
}

fn aggregate(name: &str, values: &[V]) -> Result<V, String> {
    let mut total = Decimal::ZERO;
    let mut n = 0u32;
    for v in values.iter().filter(|v| !matches!(v, V::Null)) {
        total = total.checked_add(number(v)?).ok_or("Number out of range")?;
        n += 1;
    }
    Ok(match name {
        "avg" if n == 0 => V::Null,
        "avg" => V::Num(total / Decimal::from(n)),
        _ => V::Num(total),
    })
}

/// `YYYY-MM-DD` or an ISO / SQL timestamp; a time zone is converted to UTC.
pub fn parse_date(s: &str) -> Option<NaiveDateTime> {
    let s = s.trim();
    if s.len() < 10 || !s.as_bytes()[..4].iter().all(u8::is_ascii_digit) || !matches!(s.as_bytes()[4], b'-' | b'/') {
        return None;
    }
    if s.len() == 10 {
        return NaiveDate::parse_from_str(&s.replace('/', "-"), "%Y-%m-%d").ok().map(|d| d.and_time(NaiveTime::MIN));
    }
    if let Ok(d) = DateTime::parse_from_rfc3339(s) {
        return Some(d.naive_utc());
    }
    ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M"]
        .iter()
        .find_map(|f| NaiveDateTime::parse_from_str(s, f).ok())
        .or_else(|| DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z").ok().map(|d| d.naive_utc()))
}

fn date_arg(v: &V) -> Result<Option<NaiveDateTime>, String> {
    match v {
        V::Null => Ok(None),
        V::Str(s) if s.trim().is_empty() => Ok(None),
        other => parse_date(&other.text()).map(Some).ok_or_else(|| format!("'{}' is not a date", other.text())),
    }
}

/// A date without time stays one.
fn date_text(d: NaiveDateTime, with_time: bool) -> V {
    V::Str(d.format(if with_time { "%Y-%m-%d %H:%M:%S" } else { "%Y-%m-%d" }).to_string())
}

fn call(name: &str, mut args: Vec<V>, scope: &dyn Scope) -> Result<V, String> {
    // One list argument stands for its elements.
    if matches!(name, "min" | "max" | "sum" | "avg" | "count" | "coalesce")
        && let [V::List(items)] = &args[..]
    {
        args = items.iter().map(V::from_json).collect();
    }
    let whole = |v: &V| -> Result<i64, String> {
        number(v)?.trunc().to_i64().ok_or_else(|| format!("'{}' is out of range", v.text()))
    };
    let text = |i: usize| args[i].text();
    Ok(match name {
        "coalesce" => args.into_iter().find(|v| !matches!(v, V::Null)).unwrap_or(V::Null),
        "min" | "max" => {
            let mut best: Option<V> = None;
            for v in args.into_iter().filter(|v| !matches!(v, V::Null)) {
                let better = best.as_ref().is_none_or(|b| {
                    compare(&v, b).is_some_and(|o| if name == "min" { o.is_lt() } else { o.is_gt() })
                });
                if better {
                    best = Some(v);
                }
            }
            best.unwrap_or(V::Null)
        }
        "sum" | "avg" => aggregate(name, &args)?,
        "count" => V::Num(Decimal::from(args.iter().filter(|v| !matches!(v, V::Null)).count())),
        "has_role" => V::Bool(scope.has_role(text(0).trim())),
        "today" => V::Str(crate::clock::business_now().format("%Y-%m-%d").to_string()),
        "now" => V::Str(chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string()),
        "concat" => V::Str(args.iter().map(V::text).collect()),
        "text" if args[0] != V::Null => V::Str(text(0)),
        "number" => match &args[0] {
            V::Str(s) if s.trim().is_empty() => V::Null,
            V::Null => V::Null,
            v => V::Num(number(v)?),
        },
        "contains" => match &args[0] {
            V::List(items) => V::Bool(items.iter().any(|i| equal(&V::from_json(i), &args[1]))),
            _ => V::Bool(text(0).contains(&text(1))),
        },
        "len" => match &args[0] {
            V::List(items) => V::Num(items.len().into()),
            v => V::Num(v.text().chars().count().into()),
        },
        // Everything below is null when its input is.
        _ if args[0] == V::Null => V::Null,
        "round" => {
            let digits = args.get(1).map(whole).transpose()?.unwrap_or(0).clamp(-20, 20);
            let n = number(&args[0])?;
            let away = RoundingStrategy::MidpointAwayFromZero;
            V::Num(if digits >= 0 {
                n.round_dp_with_strategy(digits as u32, away)
            } else {
                let unit = Decimal::TEN.powi(-digits);
                (n / unit).round_dp_with_strategy(0, away) * unit
            })
        }
        "floor" => V::Num(number(&args[0])?.floor()),
        "ceil" => V::Num(number(&args[0])?.ceil()),
        "abs" => V::Num(number(&args[0])?.abs()),
        "power" => {
            let r = number(&args[0])?.checked_powd(number(&args[1])?);
            V::Num(r.ok_or("Number out of range")?)
        }
        "upper" => V::Str(text(0).to_uppercase()),
        "lower" => V::Str(text(0).to_lowercase()),
        "trim" => V::Str(text(0).trim().to_string()),
        "substr" => {
            // 1-based, as in SQL.
            let skip = (whole(&args[1])? - 1).max(0) as usize;
            let take = args.get(2).map(whole).transpose()?.map_or(usize::MAX, |n| n.max(0) as usize);
            V::Str(text(0).chars().skip(skip).take(take).collect())
        }
        "replace" => V::Str(text(0).replace(&text(1), &text(2))),
        "starts_with" => V::Bool(text(0).starts_with(&text(1))),
        "ends_with" => V::Bool(text(0).ends_with(&text(1))),
        "matches" => {
            let re = regex::Regex::new(&text(1)).map_err(|e| format!("Invalid pattern '{}': {}", text(1), e))?;
            V::Bool(re.is_match(&text(0)))
        }
        "pad_left" => {
            let (s, width) = (text(0), whole(&args[1])?.clamp(0, 1000) as usize);
            let fill = text(2).chars().next().unwrap_or(' ');
            let missing = width.saturating_sub(s.chars().count());
            V::Str(std::iter::repeat_n(fill, missing).collect::<String>() + &s)
        }
        "date" => date_arg(&args[0])?.map_or(V::Null, |d| date_text(d, false)),
        "year" => date_arg(&args[0])?.map_or(V::Null, |d| V::Num(d.year().into())),
        "month" => date_arg(&args[0])?.map_or(V::Null, |d| V::Num(d.month().into())),
        "day" => date_arg(&args[0])?.map_or(V::Null, |d| V::Num(d.day().into())),
        "date_add" => {
            let (Some(d), false) = (date_arg(&args[0])?, args[1] == V::Null) else { return Ok(V::Null) };
            let n = whole(&args[1])?;
            let months = |n: i64| {
                let m = Months::new(u32::try_from(n.abs()).ok()?);
                if n < 0 { d.checked_sub_months(m) } else { d.checked_add_months(m) }
            };
            let unit = text(2);
            let mut with_time = text(0).trim().len() > 10;
            let moved = match unit.trim_end_matches('s') {
                "day" => Duration::try_days(n).and_then(|x| d.checked_add_signed(x)),
                "week" => Duration::try_weeks(n).and_then(|x| d.checked_add_signed(x)),
                "month" => months(n),
                "year" => n.checked_mul(12).and_then(months),
                "hour" | "minute" => {
                    with_time = true;
                    let x = if unit.starts_with("hour") { Duration::try_hours(n) } else { Duration::try_minutes(n) };
                    x.and_then(|x| d.checked_add_signed(x))
                }
                _ => return Err(format!("Unknown unit '{}'", unit)),
            };
            date_text(moved.ok_or("Date out of range")?, with_time)
        }
        "date_diff" => {
            let (Some(a), Some(b)) = (date_arg(&args[0])?, date_arg(&args[1])?) else { return Ok(V::Null) };
            let months = |a: NaiveDateTime, b: NaiveDateTime| -> i64 {
                let full = i64::from(a.year() - b.year()) * 12 + i64::from(a.month()) - i64::from(b.month());
                let rest = |d: NaiveDateTime| (d.day(), d.num_seconds_from_midnight());
                // Only completed months count.
                match full.signum() {
                    1 if rest(a) < rest(b) => full - 1,
                    -1 if rest(a) > rest(b) => full + 1,
                    _ => full,
                }
            };
            let unit = text(2);
            V::Num(Decimal::from(match unit.trim_end_matches('s') {
                // Calendar days: yesterday evening is one day ago this morning.
                "day" => (a.date() - b.date()).num_days(),
                "week" => (a.date() - b.date()).num_days() / 7,
                "month" => months(a, b),
                "year" => months(a, b) / 12,
                "hour" => (a - b).num_hours(),
                "minute" => (a - b).num_minutes(),
                _ => return Err(format!("Unknown unit '{}'", unit)),
            }))
        }
        _ => V::Null,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn doc() -> Map<String, Value> {
        json!({
            "status": "APPROVED", "total": 1500000, "qty": 3, "price": "0.1", "note": null, "active": 1, "code": "007",
            "due": "2026-03-01", "at": "2026-01-31T23:30:00",
            "items": [{ "qty": 2, "price": 10.5 }, { "qty": 1, "price": 0.1 }, { "qty": 4, "price": null }]
        })
        .as_object()
        .cloned()
        .unwrap()
    }

    fn ev(src: &str) -> Value {
        let d = doc();
        eval_value(src, &RecordScope { record: &d, old: None, claims: None }).unwrap_or_else(|e| json!(format!("ERR {e}")))
    }

    #[test]
    fn arithmetic_is_exact() {
        for (src, want) in [
            ("0.1 + 0.2", json!(0.3)),
            ("price * qty", json!(0.3)),
            ("10 + 20 * 3 - -5", json!(75)),
            ("(1 + 2) * 3 % 4", json!(1)),
            ("round(2.5)", json!(3)),
            ("round(-2.345, 2)", json!(-2.35)),
            ("round(1250, -2)", json!(1300)),
            ("10 / 4", json!(2.5)),
            ("12345678901234567.89 + 0.01", json!("12345678901234567.9")),
            ("note + 1", json!(null)),
            ("power(2, 10)", json!(1024)),
            ("max(1, qty, 2)", json!(3)),
        ] {
            assert_eq!(ev(src), want, "{src}");
        }
        assert!(ev("1 / 0").as_str().unwrap().contains("Division by zero"));
        assert!(ev("status * 2").as_str().unwrap().contains("not a number"));
    }

    #[test]
    fn logic_and_comparison() {
        for (src, want) in [
            ("status == 'APPROVED' and total > 1000000", true),
            ("status = 'DRAFT' or not (qty >= 3)", false),
            ("status in ('DRAFT', 'APPROVED')", true),
            ("status not in ('DRAFT')", true),
            ("note is null && note == null", true),
            ("note > 0 || note <= 0", false),
            ("status is not null", true),
            ("active == true", true),
            ("code == '7'", false),
            ("code == 7", true),
            ("due > at", true),
            ("at < '2026-02-01'", true),
            ("'2026-01-01' == '2026-01-01T00:00:00Z'", true),
            // The right side is not evaluated once the left decides.
            ("false and 1 / 0 > 1", false),
            ("{status} == 'APPROVED'", true),
            ("matches(status, '^APP') and contains(status, 'ROV')", true),
        ] {
            assert_eq!(ev(src), json!(want), "{src}");
        }
        assert_eq!(ev("total > 10 ? 'big' : 'small'"), json!("big"));
        assert_eq!(ev("if(qty > 5, 'a', if(qty > 2, 'b', 'c'))"), json!("b"));
        assert_eq!(ev("'it''s'"), json!("it's"));
    }

    #[test]
    fn lists() {
        assert_eq!(ev("sum(items, qty * price)"), json!(21.1));
        assert_eq!(ev("sum(items.qty)"), json!(7));
        assert_eq!(ev("count(items)"), json!(3));
        assert_eq!(ev("count(items, price is null)"), json!(1));
        assert_eq!(ev("avg(items.price)"), json!(5.3));
        assert_eq!(ev("max(items.qty)"), json!(4));
        assert_eq!(ev("all(items, qty > 0) and any(items, qty > 3)"), json!(true));
        // Row names first, then the document's.
        assert_eq!(ev("count(items, status == 'APPROVED')"), json!(3));
        assert_eq!(ev("sum(missing, qty)"), json!(0));
    }

    #[test]
    fn dates_and_text() {
        for (src, want) in [
            ("date_add(due, -1, 'day')", json!("2026-02-28")),
            ("date_add('2026-01-31', 1, 'month')", json!("2026-02-28")),
            ("date_add(at, 1, 'hour')", json!("2026-02-01 00:30:00")),
            ("date_diff(due, at, 'days')", json!(29)),
            ("date_diff('2026-03-30', '2026-01-31', 'month')", json!(1)),
            ("date_diff('2026-01-31', '2026-03-30', 'month')", json!(-1)),
            ("year(due) * 100 + month(due)", json!(202603)),
            ("date_diff(note, due, 'day')", json!(null)),
            ("concat(upper('po'), '-', pad_left(qty, 4, '0'))", json!("PO-0003")),
            ("substr('ABCDE', 2, 3)", json!("BCD")),
            ("len(trim('  ab '))", json!(2)),
            ("coalesce(note, 'none')", json!("none")),
        ] {
            assert_eq!(ev(src), want, "{src}");
        }
    }

    #[test]
    fn mistakes_are_reported() {
        for (src, part) in [
            ("", "Empty"),
            ("1 +", "end of expression"),
            ("qty 3", "Unexpected text"),
            ("nope(1)", "Unknown function 'nope'"),
            ("round()", "takes 1 to 2"),
            ("(1", "Expected ')'"),
            ("'abc", "Missing closing"),
            ("a # b", "Unexpected character"),
        ] {
            let e = Expr::parse(src).unwrap_err();
            assert!(e.contains(part), "{src}: {e}");
        }
        assert!(Expr::parse(&"(".repeat(100_000)).is_err());
        assert!(Expr::parse(&format!("{}1", "-".repeat(100_000))).is_ok());
    }

    #[test]
    fn names_know_their_list() {
        let names = Expr::parse("sum(items, qty * price) > limit and status == 'X'").unwrap().names();
        let want: Vec<(String, Option<String>)> = [
            ("items", None),
            ("qty", Some("items")),
            ("price", Some("items")),
            ("limit", None),
            ("status", None),
        ]
        .map(|(n, l)| (n.to_string(), l.map(str::to_string)))
        .into();
        assert_eq!(names, want);
    }
}

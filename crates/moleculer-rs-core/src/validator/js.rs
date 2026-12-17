// JS semantics fastest-validator relies on: truthiness, Number(), String(), ==, ===, trim.

use serde_json::{Map, Value};

pub(super) fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0 && !f.is_nan()),
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

/// `if (schema.key)`.
pub(super) fn flag(spec: &Map<String, Value>, key: &str) -> bool {
    spec.get(key).is_some_and(truthy)
}

/// `schema.key === true`.
pub(super) fn is_true(spec: &Map<String, Value>, key: &str) -> bool {
    spec.get(key) == Some(&Value::Bool(true))
}

/// `schema.key === false`.
pub(super) fn is_false(spec: &Map<String, Value>, key: &str) -> bool {
    spec.get(key) == Some(&Value::Bool(false))
}

/// A numeric option (`schema.min != null`), with its original value for `expected`.
pub(super) fn num_opt(spec: &Map<String, Value>, key: &str) -> Option<(f64, Value)> {
    let v = spec.get(key).filter(|v| !v.is_null())?;
    Some((to_number(v), v.clone()))
}

fn is_ws(c: char) -> bool {
    c == '\u{FEFF}' || (c.is_whitespace() && c != '\u{85}')
}

pub(super) fn is_js_space(c: char) -> bool {
    is_ws(c)
}

pub(super) fn trim(s: &str, left: bool, right: bool) -> &str {
    let s = if left { s.trim_start_matches(is_ws) } else { s };
    if right { s.trim_end_matches(is_ws) } else { s }
}

/// `value.length` (UTF-16 code units).
pub(super) fn len16(s: &str) -> usize {
    if s.is_ascii() {
        s.len()
    } else {
        s.encode_utf16().count()
    }
}

pub(super) fn num_str(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if f == 0.0 {
        return "0".into();
    }
    let a = f.abs();
    if !(1e-6..1e21).contains(&a) {
        let s = format!("{f:e}");
        return if a >= 1.0 {
            s.replacen('e', "e+", 1)
        } else {
            s
        };
    }
    format!("{f}")
}

/// `String(value)` for a non-null value; null and undefined are empty, as in `Array.join`.
pub(super) fn to_string(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => num_str(n.as_f64().unwrap_or(f64::NAN)),
        Value::String(s) => s.clone(),
        Value::Array(a) => a.iter().map(to_string).collect::<Vec<_>>().join(","),
        Value::Object(_) => "[object Object]".into(),
    }
}

/// `Number(string)`.
pub(super) fn number_of(s: &str) -> f64 {
    let t = trim(s, true, true);
    if t.is_empty() {
        return 0.0;
    }
    match t {
        "Infinity" | "+Infinity" => return f64::INFINITY,
        "-Infinity" => return f64::NEG_INFINITY,
        _ => {}
    }
    for (prefix, radix) in [("0x", 16), ("0b", 2), ("0o", 8)] {
        let rest = t
            .strip_prefix(prefix)
            .or(t.strip_prefix(&prefix.to_uppercase()));
        if let Some(rest) = rest {
            return u64::from_str_radix(rest, radix).map_or(f64::NAN, |n| n as f64);
        }
    }
    let plain = t
        .bytes()
        .all(|b| b.is_ascii_digit() || b".+-eE".contains(&b));
    if !plain {
        return f64::NAN;
    }
    t.parse().unwrap_or(f64::NAN)
}

/// `Number(value)`.
pub(super) fn to_number(v: &Value) -> f64 {
    match v {
        Value::Null => 0.0,
        Value::Bool(b) => f64::from(u8::from(*b)),
        Value::Number(n) => n.as_f64().unwrap_or(f64::NAN),
        Value::String(s) => number_of(s),
        Value::Array(_) => number_of(&to_string(v)),
        Value::Object(_) => f64::NAN,
    }
}

/// `a === b` for JSON values (arrays and objects are never the same reference).
pub(super) fn strict_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::String(x), Value::String(y)) => x == y,
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        _ => false,
    }
}

/// `a == b`, with `b` possibly `undefined`.
pub(super) fn loose_eq(a: &Value, b: Option<&Value>) -> bool {
    let Some(b) = b else { return a.is_null() };
    match (a, b) {
        (Value::Null, other) | (other, Value::Null) => other.is_null(),
        (Value::Array(_) | Value::Object(_), Value::Array(_) | Value::Object(_)) => false,
        (Value::Array(_) | Value::Object(_), _) => loose_eq(&Value::String(to_string(a)), Some(b)),
        (_, Value::Array(_) | Value::Object(_)) => loose_eq(a, Some(&Value::String(to_string(b)))),
        (Value::String(x), Value::String(y)) => x == y,
        _ => to_number(a) == to_number(b),
    }
}

/// What a JS string literal made of `text` evaluates to. fastest-validator builds some
/// `expected` values (and the `contains` check) by pasting text between quotes into code,
/// so backslashes in it are read as escapes: `\d` becomes `d`.
pub(super) fn unescape(text: &str) -> String {
    if !text.contains('\\') {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        let Some(e) = chars.next() else { break };
        let mut hex = |n: usize| {
            let digits: String = chars.by_ref().take(n).collect();
            u32::from_str_radix(&digits, 16)
                .ok()
                .and_then(char::from_u32)
        };
        match e {
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            'b' => out.push('\u{8}'),
            'f' => out.push('\u{c}'),
            'v' => out.push('\u{b}'),
            '0' => out.push('\0'),
            '\n' => {}
            'x' => out.extend(hex(2)),
            'u' => out.extend(hex(4)),
            other => out.push(other),
        }
    }
    out
}

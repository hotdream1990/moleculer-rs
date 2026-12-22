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
/// fastest-validator pastes the option into generated code, so a string like "5" acts as the
/// number 5 and an `expected` of 5, and text that is not a number literal fails to compile.
pub(super) fn num_opt(
    spec: &Map<String, Value>,
    key: &str,
) -> Result<Option<(f64, Value)>, String> {
    let Some(v) = spec.get(key).filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    literal_number(v)
        .map(Some)
        .map_err(|()| format!("Invalid '{key}' option: {v}"))
}

/// A value pasted into JS code where a number is expected.
pub(super) fn literal_number(v: &Value) -> Result<(f64, Value), ()> {
    match v {
        Value::Number(n) => Ok((n.as_f64().unwrap_or(f64::NAN), v.clone())),
        Value::Bool(_) => Ok((to_number(v), v.clone())),
        Value::String(_) | Value::Array(_) => {
            let text = to_string(v);
            let n = number_of(&text);
            if trim(&text, true, true).is_empty() || n.is_nan() {
                return Err(());
            }
            let shown = if n.is_finite() && n.fract() == 0.0 && n.abs() < 9e15 {
                Value::from(n as i64)
            } else {
                serde_json::Number::from_f64(n).map_or(Value::Null, Value::Number)
            };
            Ok((n, shown))
        }
        _ => Err(()),
    }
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

/// `String(value)`: null is "null" (nested in an array it is empty).
pub(super) fn string_of(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        _ => to_string(v),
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
            // `from_str_radix` takes a sign, `Number` does not: "0x+1" is NaN.
            if rest.starts_with('+') {
                return f64::NAN;
            }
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
/// so backslashes in it are read as escapes (`\d` becomes `d`), and text that cannot sit
/// in a string literal makes the schema fail to compile.
pub(super) fn unescape(text: &str) -> Result<String, String> {
    if !text.contains(['\\', '"', '\n', '\r']) {
        return Ok(text.to_owned());
    }
    let bad = || format!("Invalid or unexpected token in '{text}'");
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' | '\n' | '\r' => return Err(bad()),
            '\\' => {}
            _ => {
                out.push(c);
                continue;
            }
        }
        let e = chars.next().ok_or_else(bad)?;
        match e {
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            'b' => out.push('\u{8}'),
            'f' => out.push('\u{c}'),
            'v' => out.push('\u{b}'),
            '\n' | '\u{2028}' | '\u{2029}' => {}
            '\r' => {
                chars.next_if_eq(&'\n');
            }
            'x' => out.push(hex_escape(&mut chars, 2).ok_or_else(bad)?),
            'u' if chars.peek() == Some(&'{') => {
                chars.next();
                let digits: String = chars.by_ref().take_while(|c| *c != '}').collect();
                let code = u32::from_str_radix(&digits, 16).map_err(|_| bad())?;
                out.push(char::from_u32(code).ok_or_else(bad)?);
            }
            'u' => {
                let c = hex_escape(&mut chars, 4).ok_or_else(bad)?;
                out.push(c);
            }
            '0'..='7' => {
                // Legacy octal escape: up to three digits when the first is 0-3, else two.
                let max = if e <= '3' { 2 } else { 1 };
                let mut code = e as u32 - '0' as u32;
                for _ in 0..max {
                    match chars.next_if(|c| ('0'..='7').contains(c)) {
                        Some(d) => code = code * 8 + (d as u32 - '0' as u32),
                        None => break,
                    }
                }
                out.push(char::from_u32(code).ok_or_else(bad)?);
            }
            other => out.push(other),
        }
    }
    Ok(out)
}

/// `n` hex digits as one character; a lone surrogate (not a Rust `char`) is U+FFFD, and a
/// pair of escaped surrogates is one character.
fn hex_escape(chars: &mut std::iter::Peekable<std::str::Chars>, n: usize) -> Option<char> {
    let take = |chars: &mut std::iter::Peekable<std::str::Chars>| {
        let mut code = 0;
        for _ in 0..n {
            code = code * 16 + chars.next()?.to_digit(16)?;
        }
        Some(code)
    };
    let code = take(chars)?;
    if n == 4 && (0xD800..0xDC00).contains(&code) {
        let mut ahead = chars.clone();
        if ahead.next() == Some('\\')
            && ahead.next() == Some('u')
            && let Some(low) = take(&mut ahead).filter(|l| (0xDC00..0xE000).contains(l))
        {
            *chars = ahead;
            return char::from_u32(0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00));
        }
    }
    Some(char::from_u32(code).unwrap_or('\u{FFFD}'))
}

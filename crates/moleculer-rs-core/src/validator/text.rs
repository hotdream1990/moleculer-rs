// The string rule.

use std::borrow::Cow;

use serde_json::{Map, Value, json};

use super::regex::Regex;
use super::{Path, Rule, fail, js};

type Num = Option<(f64, Value)>;

#[derive(Default)]
pub(super) struct Str {
    convert: bool,
    trim: bool,
    trim_left: bool,
    trim_right: bool,
    pad_start: Option<f64>,
    pad_end: Option<f64>,
    pad_char: String,
    lowercase: bool,
    uppercase: bool,
    locale_lowercase: bool,
    locale_uppercase: bool,
    /// `Some(false)`: `empty: false`; `Some(true)`: `empty: true`.
    empty: Option<bool>,
    min: Num,
    max: Num,
    length: Num,
    pattern: Option<Regex>,
    contains: Option<String>,
    enumv: Option<Vec<Value>>,
    numeric: bool,
    alpha: bool,
    alphanum: bool,
    alphadash: bool,
    hex: bool,
    single_line: bool,
    base64: bool,
}

impl Str {
    pub(super) fn new(spec: &Map<String, Value>) -> Self {
        let pad = |k| js::flag(spec, k).then(|| js::to_number(&spec[k]));
        let pattern = spec.get("pattern").and_then(Value::as_str).and_then(|p| {
            let flags = spec
                .get("patternFlags")
                .map(js::to_string)
                .unwrap_or_default();
            Regex::new(p, &flags)
        });
        let empty = match spec.get("empty") {
            Some(Value::Bool(b)) => Some(*b),
            _ => None,
        };
        Self {
            convert: js::is_true(spec, "convert"),
            trim: js::flag(spec, "trim"),
            trim_left: js::flag(spec, "trimLeft"),
            trim_right: js::flag(spec, "trimRight"),
            pad_start: pad("padStart"),
            pad_end: pad("padEnd"),
            pad_char: spec
                .get("padChar")
                .filter(|v| !v.is_null())
                .map_or_else(|| " ".into(), js::to_string),
            lowercase: js::flag(spec, "lowercase"),
            uppercase: js::flag(spec, "uppercase"),
            locale_lowercase: js::flag(spec, "localeLowercase"),
            locale_uppercase: js::flag(spec, "localeUppercase"),
            empty,
            min: js::num_opt(spec, "min"),
            max: js::num_opt(spec, "max"),
            length: js::num_opt(spec, "length"),
            pattern,
            contains: spec
                .get("contains")
                .filter(|v| !v.is_null())
                .map(|v| js::unescape(&js::to_string(v))),
            enumv: spec.get("enum").and_then(Value::as_array).cloned(),
            numeric: js::is_true(spec, "numeric"),
            alpha: js::is_true(spec, "alpha"),
            alphanum: js::is_true(spec, "alphanum"),
            alphadash: js::is_true(spec, "alphadash"),
            hex: js::is_true(spec, "hex"),
            single_line: js::is_true(spec, "singleLine"),
            base64: js::is_true(spec, "base64"),
        }
    }

    fn sanitize<'a>(&self, orig: &str) -> Cow<'a, str> {
        let mut s = orig.to_owned();
        if self.trim {
            s = js::trim(&s, true, true).to_owned();
        }
        if self.trim_left {
            s = js::trim(&s, true, false).to_owned();
        }
        if self.trim_right {
            s = js::trim(&s, false, true).to_owned();
        }
        if let Some(n) = self.pad_start {
            s = pad(&s, n, &self.pad_char, true);
        }
        if let Some(n) = self.pad_end {
            s = pad(&s, n, &self.pad_char, false);
        }
        if self.lowercase || self.locale_lowercase {
            s = s.to_lowercase();
        }
        if self.uppercase || self.locale_uppercase {
            s = s.to_uppercase();
        }
        Cow::Owned(s)
    }

    pub(super) fn run(&self, rule: &Rule, value: &mut Value, path: &Path, errors: &mut Vec<Value>) {
        if self.convert && !value.is_string() {
            *value = Value::String(js::to_string(value));
        }
        let Value::String(orig) = &*value else {
            return fail(rule, errors, "string", path, None, Some(value.clone()));
        };
        let cur = if self.has_sanitizers() {
            self.sanitize(orig)
        } else {
            Cow::Borrowed(orig.as_str())
        };
        self.checks(rule, orig, &cur, path, errors);
        if let Cow::Owned(s) = cur {
            *value = Value::String(s);
        }
    }

    fn has_sanitizers(&self) -> bool {
        self.trim
            || self.trim_left
            || self.trim_right
            || self.pad_start.is_some()
            || self.pad_end.is_some()
            || self.lowercase
            || self.uppercase
            || self.locale_lowercase
            || self.locale_uppercase
    }

    fn checks(&self, rule: &Rule, orig: &str, s: &str, path: &Path, errors: &mut Vec<Value>) {
        let len = js::len16(s);
        let origin = || Some(json!(orig));
        let mut err = |kind: &str, expected: Option<Value>, actual: Option<Value>| {
            fail(rule, errors, kind, path, expected, actual)
        };
        match self.empty {
            Some(false) if len == 0 => err("stringEmpty", None, Some(json!(s))),
            Some(true) if len == 0 => return,
            _ => {}
        }
        let n = len as f64;
        let bounds = [
            (
                &self.min,
                "stringMin",
                self.min.as_ref().is_some_and(|m| n < m.0),
            ),
            (
                &self.max,
                "stringMax",
                self.max.as_ref().is_some_and(|m| n > m.0),
            ),
            (
                &self.length,
                "stringLength",
                self.length.as_ref().is_some_and(|m| n != m.0),
            ),
        ];
        for (limit, kind, bad) in bounds {
            if let (true, Some((_, expected))) = (bad, limit) {
                err(kind, Some(expected.clone()), Some(json!(len)));
            }
        }
        if let Some(re) = &self.pattern
            && !re.is_match(s)
        {
            err(
                "stringPattern",
                Some(json!(js::unescape(&re.literal.replace('"', "\\\"")))),
                origin(),
            );
        }
        if let Some(text) = &self.contains
            && !s.contains(text.as_str())
        {
            err("stringContains", Some(json!(text)), origin());
        }
        if let Some(list) = &self.enumv
            && !list.iter().any(|v| v.as_str() == Some(s))
        {
            let joined = list
                .iter()
                .map(js::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            err("stringEnum", Some(json!(js::unescape(&joined))), origin());
        }
        let class = |ok: fn(u8) -> bool| !s.is_empty() && s.bytes().all(ok);
        let failed = [
            (self.numeric && !numeric(s), "stringNumeric"),
            (
                self.alpha && !class(|b| b.is_ascii_alphabetic()),
                "stringAlpha",
            ),
            (
                self.alphanum && !class(|b| b.is_ascii_alphanumeric()),
                "stringAlphanum",
            ),
            (
                self.alphadash && !class(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
                "stringAlphadash",
            ),
            (
                self.hex && !(s.len().is_multiple_of(2) && class(|b| b.is_ascii_hexdigit())),
                "stringHex",
            ),
        ];
        for (bad, kind) in failed {
            if bad {
                err(kind, None, origin());
            }
        }
        if self.single_line && s.contains('\n') {
            err("stringSingleLine", None, None);
        }
        if self.base64 && !base64_ok(s) {
            err("stringBase64", None, origin());
        }
    }
}

/// `padStart` / `padEnd` over UTF-16 length.
fn pad(s: &str, target: f64, fill: &str, start: bool) -> String {
    let have = js::len16(s);
    if target.is_nan() || target <= have as f64 || fill.is_empty() {
        return s.to_owned();
    }
    let need = (target as usize).saturating_sub(have);
    let padding = take_units(fill, need);
    if start {
        padding + s
    } else {
        s.to_owned() + &padding
    }
}

fn take_units(fill: &str, units: usize) -> String {
    let (mut out, mut used) = (String::new(), 0);
    for c in fill.chars().cycle() {
        used += c.len_utf16();
        if used > units {
            break;
        }
        out.push(c);
    }
    out
}

// /^-?[0-9]\d*(\.\d+)?$/
fn numeric(s: &str) -> bool {
    let s = s.strip_prefix('-').unwrap_or(s);
    let (int, frac) = s.split_once('.').map_or((s, None), |(a, b)| (a, Some(b)));
    let digits = |t: &str| t.bytes().all(|b| b.is_ascii_digit());
    !int.is_empty() && digits(int) && frac.is_none_or(|f| !f.is_empty() && digits(f))
}

// /^(?:[A-Za-z0-9+\\/]{4})*(?:[A-Za-z0-9+\\/]{2}==|[A-Za-z0-9+/]{3}=)?$/
fn base64_ok(s: &str) -> bool {
    let b = s.as_bytes();
    let std = |c: u8| c.is_ascii_alphanumeric() || c == b'+' || c == b'/';
    let loose = |c: u8| std(c) || c == b'\\';
    if !b.len().is_multiple_of(4) {
        return false;
    }
    let Some(split) = b.len().checked_sub(4) else {
        return true;
    };
    let (head, tail) = b.split_at(split);
    head.iter().all(|&c| loose(c))
        && (tail.iter().all(|&c| loose(c))
            || (tail[2..] == *b"==" && tail[..2].iter().all(|&c| loose(c)))
            || (tail[3] == b'=' && tail[..3].iter().all(|&c| std(c))))
}

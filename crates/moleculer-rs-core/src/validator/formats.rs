// Format rules: email, url, uuid.

use serde_json::{Map, Value, json};

use super::compile::Compiled;
use super::regex::Regex;
use super::{Path, Rule, fail, js};

type Num = Option<(f64, Value)>;

pub(super) struct Email {
    empty: bool,
    normalize: bool,
    min: Num,
    max: Num,
    precise: Option<Regex>,
}

const PRECISE: &str = r#"^(([^<>()[\]\\.,;:\s@"]+(\.[^<>()[\]\\.,;:\s@"]+)*)|(".+"))@((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))$"#;

impl Email {
    pub(super) fn new(spec: &Map<String, Value>) -> Compiled<Self> {
        let precise = spec.get("mode") == Some(&json!("precise"));
        Ok(Self {
            empty: js::flag(spec, "empty"),
            normalize: js::flag(spec, "normalize"),
            min: js::num_opt(spec, "min")?,
            max: js::num_opt(spec, "max")?,
            precise: precise.then(|| Regex::new(PRECISE, "")).transpose()?,
        })
    }

    pub(super) fn run(&self, rule: &Rule, value: &mut Value, path: &Path, errors: &mut Vec<Value>) {
        let Value::String(s) = &*value else {
            return fail(rule, errors, "string", path, None, Some(value.clone()));
        };
        if s.is_empty() {
            if !self.empty {
                fail(rule, errors, "emailEmpty", path, None, Some(json!(s)));
            }
            return;
        }
        let s = if self.normalize {
            js::trim(s, true, true).to_lowercase()
        } else {
            s.clone()
        };
        let len = js::len16(&s) as f64;
        let mut err = |kind: &str, expected: Option<Value>, actual: Value| {
            fail(rule, errors, kind, path, expected, Some(actual))
        };
        if let Some((m, expected)) = &self.min
            && len < *m
        {
            err("emailMin", Some(expected.clone()), json!(len));
        }
        if let Some((m, expected)) = &self.max
            && len > *m
        {
            err("emailMax", Some(expected.clone()), json!(len));
        }
        let ok = match &self.precise {
            Some(re) => re.is_match(&s),
            None => basic_email(&s),
        };
        if !ok {
            err("email", None, json!(s));
        }
        *value = Value::String(s);
    }
}

// /^\S+@\S+\.\S+$/
fn basic_email(s: &str) -> bool {
    if s.chars().any(js::is_js_space) {
        return false;
    }
    let Some(at) = s
        .char_indices()
        .skip(1)
        .find(|(_, c)| *c == '@')
        .map(|(i, _)| i)
    else {
        return false;
    };
    let b = s.as_bytes();
    (at + 2..b.len().saturating_sub(1)).any(|j| b[j] == b'.')
}

pub(super) fn url(rule: &Rule, empty: bool, value: &Value, path: &Path, errors: &mut Vec<Value>) {
    let Value::String(s) = value else {
        return fail(rule, errors, "string", path, None, Some(value.clone()));
    };
    if s.is_empty() {
        if !empty {
            fail(rule, errors, "urlEmpty", path, None, Some(json!(s)));
        }
        return;
    }
    // /^https?:\/\/\S+/
    let rest = s
        .strip_prefix("https://")
        .or_else(|| s.strip_prefix("http://"));
    if !rest
        .and_then(|r| r.chars().next())
        .is_some_and(|c| !js::is_js_space(c))
    {
        fail(rule, errors, "url", path, None, Some(json!(s)));
    }
}

pub(super) struct Uuid {
    /// The version the UUID must have, as `expected` shows it.
    version: Option<(f64, Value)>,
}

impl Uuid {
    pub(super) fn new(spec: &Map<String, Value>) -> Compiled<Self> {
        // `parseInt(schema.version) < 9` decides, then the value is pasted into code.
        let wanted = spec
            .get("version")
            .filter(|v| parse_int(v).is_some_and(|n| n < 9.0));
        let version = match wanted {
            Some(v) => {
                Some(js::literal_number(v).map_err(|()| format!("Invalid 'version' option: {v}"))?)
            }
            None => None,
        };
        Ok(Self { version })
    }

    pub(super) fn run(&self, rule: &Rule, value: &Value, path: &Path, errors: &mut Vec<Value>) {
        let Value::String(s) = value else {
            return fail(rule, errors, "string", path, None, Some(value.clone()));
        };
        let actual = || Some(value.clone());
        let Some(version) = parse_uuid(s) else {
            return fail(rule, errors, "uuid", path, None, actual());
        };
        if let Some((want, shown)) = &self.version
            && *want != f64::from(version)
        {
            let got = Some(json!(version));
            return fail(rule, errors, "uuidVersion", path, Some(shown.clone()), got);
        }
        let variant = s.as_bytes()[19].to_ascii_lowercase();
        if matches!(version, 3 | 4 | 5 | 7 | 8) && !matches!(variant, b'8' | b'9' | b'a' | b'b') {
            fail(rule, errors, "uuid", path, None, actual());
        }
    }
}

/// The version digit of a UUID in the shape fastest-validator accepts.
fn parse_uuid(s: &str) -> Option<u8> {
    let b = s.as_bytes();
    if b.len() != 36 || !(8..24).step_by(5).all(|i| b[i] == b'-') {
        return None;
    }
    let groups = [(0, 8), (9, 13), (14, 18), (19, 23), (24, 36)];
    let hex = |r: &(usize, usize)| b[r.0..r.1].iter().all(u8::is_ascii_hexdigit);
    if !groups.iter().all(hex) {
        return None;
    }
    let nil = b.iter().all(|&c| c == b'0' || c == b'-');
    match b[14] {
        c @ b'1'..=b'8' => Some(c - b'0'),
        b'0' if nil => Some(0),
        _ => None,
    }
}

fn parse_int(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64().map(f64::trunc),
        Value::String(s) => {
            let t = js::trim(s, true, true);
            let end = t
                .char_indices()
                .find(|(i, c)| !(c.is_ascii_digit() || (*i == 0 && "+-".contains(*c))));
            t[..end.map_or(t.len(), |(i, _)| i)].parse().ok()
        }
        _ => None,
    }
}

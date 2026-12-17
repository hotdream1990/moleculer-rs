// Scalar rules: number, boolean, date, enum, equal.

use serde_json::{Map, Value, json};

use super::{Path, Rule, date, fail, js};

type Limit = Option<(f64, Value)>;

pub(super) struct Num {
    convert: bool,
    min: Limit,
    max: Limit,
    equal: Limit,
    not_equal: Limit,
    integer: bool,
    positive: bool,
    negative: bool,
}

impl Num {
    pub(super) fn new(spec: &Map<String, Value>) -> Self {
        Self {
            convert: js::is_true(spec, "convert"),
            min: js::num_opt(spec, "min"),
            max: js::num_opt(spec, "max"),
            equal: js::num_opt(spec, "equal"),
            not_equal: js::num_opt(spec, "notEqual"),
            integer: js::is_true(spec, "integer"),
            positive: js::is_true(spec, "positive"),
            negative: js::is_true(spec, "negative"),
        }
    }

    pub(super) fn run(&self, rule: &Rule, value: &mut Value, path: &Path, errors: &mut Vec<Value>) {
        let orig = (!value.is_number()).then(|| value.clone());
        let n = match value {
            Value::Number(n) => n.as_f64().unwrap_or(f64::NAN),
            _ if self.convert => js::to_number(value),
            _ => f64::NAN,
        };
        if !n.is_finite() {
            return fail(rule, errors, "number", path, None, orig);
        }
        if orig.is_some() {
            *value = whole_or_float(n);
        }
        let mut err = |kind: &str, expected: Option<&Limit>| {
            let expected = expected.and_then(|l| l.as_ref()).map(|l| l.1.clone());
            let actual = orig.clone().unwrap_or_else(|| value.clone());
            fail(rule, errors, kind, path, expected, Some(actual))
        };
        let tests = [
            (
                "numberMin",
                Some(&self.min),
                self.min.as_ref().is_some_and(|m| n < m.0),
            ),
            (
                "numberMax",
                Some(&self.max),
                self.max.as_ref().is_some_and(|m| n > m.0),
            ),
            (
                "numberEqual",
                Some(&self.equal),
                self.equal.as_ref().is_some_and(|m| n != m.0),
            ),
            (
                "numberNotEqual",
                Some(&self.not_equal),
                self.not_equal.as_ref().is_some_and(|m| n == m.0),
            ),
            ("numberInteger", None, self.integer && n.fract() != 0.0),
            ("numberPositive", None, self.positive && n <= 0.0),
            ("numberNegative", None, self.negative && n >= 0.0),
        ];
        for (kind, limit, bad) in tests {
            if bad {
                err(kind, limit);
            }
        }
    }
}

fn whole_or_float(n: f64) -> Value {
    if n.fract() == 0.0 && n.abs() < 9e15 {
        json!(n as i64)
    } else {
        json!(n)
    }
}

pub(super) fn boolean(
    rule: &Rule,
    convert: bool,
    value: &mut Value,
    path: &Path,
    errors: &mut Vec<Value>,
) {
    if convert && !value.is_boolean() {
        let truth = match &*value {
            Value::Number(n) if n.as_f64() == Some(1.0) => Some(true),
            Value::Number(n) if n.as_f64() == Some(0.0) => Some(false),
            Value::String(s) => match s.as_str() {
                "true" | "1" | "on" => Some(true),
                "false" | "0" | "off" => Some(false),
                _ => None,
            },
            _ => None,
        };
        if let Some(b) = truth {
            *value = Value::Bool(b);
        }
    }
    if !value.is_boolean() {
        fail(rule, errors, "boolean", path, None, Some(value.clone()));
    }
}

/// Only `convert: true` can make a JSON value a Date: the value becomes its ISO string.
pub(super) fn date(
    rule: &Rule,
    convert: bool,
    value: &mut Value,
    path: &Path,
    errors: &mut Vec<Value>,
) {
    match convert.then(|| date::to_millis(value)).flatten() {
        Some(ms) => *value = Value::String(date::iso_string(ms)),
        None => fail(rule, errors, "date", path, None, Some(value.clone())),
    }
}

pub(super) struct EnumRule {
    values: Vec<Value>,
    expected: Option<Value>,
}

impl EnumRule {
    pub(super) fn new(spec: &Map<String, Value>) -> Self {
        let values = spec.get("values").and_then(Value::as_array).cloned();
        let joined = |v: &Vec<Value>| {
            json!(js::unescape(
                &v.iter().map(js::to_string).collect::<Vec<_>>().join(", ")
            ))
        };
        Self {
            expected: values.as_ref().map(joined),
            values: values.unwrap_or_default(),
        }
    }

    pub(super) fn run(&self, rule: &Rule, value: &Value, path: &Path, errors: &mut Vec<Value>) {
        if !self.values.iter().any(|v| js::strict_eq(v, value)) {
            let expected = self.expected.clone();
            fail(
                rule,
                errors,
                "enumValue",
                path,
                expected,
                Some(value.clone()),
            );
        }
    }
}

pub(super) struct Equal {
    value: Option<Value>,
    field: Option<String>,
    strict: bool,
}

impl Equal {
    pub(super) fn new(spec: &Map<String, Value>) -> Self {
        Self {
            value: spec.get("value").cloned(),
            field: spec
                .get("field")
                .filter(|v| js::truthy(v))
                .map(js::to_string),
            strict: js::flag(spec, "strict"),
        }
    }

    pub(super) fn run(
        &self,
        rule: &Rule,
        value: &Value,
        path: &Path,
        parent: Option<&Map<String, Value>>,
        errors: &mut Vec<Value>,
    ) {
        let (other, kind, expected) = match &self.field {
            Some(f) => (parent.and_then(|p| p.get(f)), "equalField", Some(json!(f))),
            None => (self.value.as_ref(), "equalValue", self.value.clone()),
        };
        let same = match (self.strict, other) {
            (true, other) => other.is_some_and(|o| js::strict_eq(value, o)),
            (false, other) => js::loose_eq(value, other),
        };
        if !same {
            fail(rule, errors, kind, path, expected, Some(value.clone()));
        }
    }
}

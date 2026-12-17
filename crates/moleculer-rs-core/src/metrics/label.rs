// Ported from moleculerjs/moleculer src/metrics/types/base.js (hashingLabels): typed label values

use std::{borrow::Cow, fmt};

use serde_json::Value;

/// A label value typed as in Moleculer: a string, a number, a boolean or `null`. Strings are
/// quoted in the series key and numbers are not, so `level: 1` and `level: "1"` are two series.
#[derive(Debug, Clone, PartialEq)]
pub enum LabelValue<'a> {
    /// A string.
    Text(Cow<'a, str>),
    /// A number.
    Number(f64),
    /// A boolean.
    Bool(bool),
    /// `null`, e.g. the caller of a request that has none.
    Null,
}

impl LabelValue<'_> {
    /// The same value without borrowing.
    pub fn into_owned(self) -> LabelValue<'static> {
        match self {
            Self::Text(s) => LabelValue::Text(Cow::Owned(s.into_owned())),
            Self::Number(n) => LabelValue::Number(n),
            Self::Bool(b) => LabelValue::Bool(b),
            Self::Null => LabelValue::Null,
        }
    }

    /// As JSON: a number without a fraction is an integer, like `JSON.stringify` prints it.
    pub fn to_json(&self) -> Value {
        match self {
            Self::Text(s) => Value::String(s.to_string()),
            Self::Number(n) => number_json(*n),
            Self::Bool(b) => Value::Bool(*b),
            Self::Null => Value::Null,
        }
    }

    /// Adds the part of the series key: `"text"`, `12`, `true`, or nothing for `null`.
    pub(super) fn hash_into(&self, key: &mut String) {
        use std::fmt::Write;
        let _ = match self {
            Self::Text(s) => write!(key, "\"{s}\""),
            Self::Number(n) => write!(key, "{n}"),
            Self::Bool(b) => write!(key, "{b}"),
            Self::Null => Ok(()),
        };
    }
}

/// `n` as JSON, an integer when it has no fraction.
pub(super) fn number_json(n: f64) -> Value {
    if n.fract() == 0.0 && n.abs() < 9e15 {
        Value::from(n as i64)
    } else {
        Value::from(n)
    }
}

/// As JS prints it in a template string; `null` is `null`.
impl fmt::Display for LabelValue<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(s) => f.write_str(s),
            Self::Number(n) => write!(f, "{n}"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Null => f.write_str("null"),
        }
    }
}

impl<'a> From<&'a str> for LabelValue<'a> {
    fn from(value: &'a str) -> Self {
        Self::Text(Cow::Borrowed(value))
    }
}

impl From<String> for LabelValue<'_> {
    fn from(value: String) -> Self {
        Self::Text(Cow::Owned(value))
    }
}

impl From<f64> for LabelValue<'_> {
    fn from(value: f64) -> Self {
        Self::Number(value)
    }
}

impl From<i64> for LabelValue<'_> {
    fn from(value: i64) -> Self {
        Self::Number(value as f64)
    }
}

impl From<u32> for LabelValue<'_> {
    fn from(value: u32) -> Self {
        Self::Number(f64::from(value))
    }
}

impl From<bool> for LabelValue<'_> {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl<'a, T: Into<LabelValue<'a>>> From<Option<T>> for LabelValue<'a> {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

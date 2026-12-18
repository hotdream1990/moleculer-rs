// Error messages of fastest-validator (lib/messages.js) and the error builder.

use serde_json::{Map, Value, json};

use super::js;
use super::{Path, Rule};

/// Message types that the `record` rule patches for its key rule (" field " -> " key ").
pub(super) const STRING_KINDS: [&str; 15] = [
    "string",
    "stringEmpty",
    "stringMin",
    "stringMax",
    "stringLength",
    "stringPattern",
    "stringContains",
    "stringEnum",
    "stringNumeric",
    "stringAlpha",
    "stringAlphanum",
    "stringAlphadash",
    "stringHex",
    "stringSingleLine",
    "stringBase64",
];

pub(super) fn template(kind: &str) -> &'static str {
    match kind {
        "required" => "The '{field}' field is required.",
        "string" => "The '{field}' field must be a string.",
        "stringEmpty" | "emailEmpty" | "urlEmpty" => "The '{field}' field must not be empty.",
        "stringMin" | "emailMin" => {
            "The '{field}' field length must be greater than or equal to {expected} characters long."
        }
        "stringMax" | "emailMax" => {
            "The '{field}' field length must be less than or equal to {expected} characters long."
        }
        "stringLength" => "The '{field}' field length must be {expected} characters long.",
        "stringPattern" => "The '{field}' field fails to match the required pattern.",
        "stringContains" => "The '{field}' field must contain the '{expected}' text.",
        "stringEnum" => "The '{field}' field does not match any of the allowed values.",
        "stringNumeric" => "The '{field}' field must be a numeric string.",
        "stringAlpha" => "The '{field}' field must be an alphabetic string.",
        "stringAlphanum" => "The '{field}' field must be an alphanumeric string.",
        "stringAlphadash" => "The '{field}' field must be an alphadash string.",
        "stringHex" => "The '{field}' field must be a hex string.",
        "stringSingleLine" => "The '{field}' field must be a single line string.",
        "stringBase64" => "The '{field}' field must be a base64 string.",
        "number" => "The '{field}' field must be a number.",
        "numberMin" => "The '{field}' field must be greater than or equal to {expected}.",
        "numberMax" => "The '{field}' field must be less than or equal to {expected}.",
        "numberEqual" => "The '{field}' field must be equal to {expected}.",
        "numberNotEqual" => "The '{field}' field can't be equal to {expected}.",
        "numberInteger" => "The '{field}' field must be an integer.",
        "numberPositive" => "The '{field}' field must be a positive number.",
        "numberNegative" => "The '{field}' field must be a negative number.",
        "array" | "tuple" => "The '{field}' field must be an array.",
        "arrayEmpty" | "tupleEmpty" => "The '{field}' field must not be an empty array.",
        "arrayMin" => "The '{field}' field must contain at least {expected} items.",
        "arrayMax" => "The '{field}' field must contain less than or equal to {expected} items.",
        "arrayLength" | "tupleLength" => "The '{field}' field must contain {expected} items.",
        "arrayContains" => "The '{field}' field must contain the '{expected}' item.",
        "arrayUnique" => {
            "The '{actual}' value in '{field}' field does not unique the '{expected}' values."
        }
        "arrayEnum" => {
            "The '{actual}' value in '{field}' field does not match any of the '{expected}' values."
        }
        "boolean" => "The '{field}' field must be a boolean.",
        "currency" => "The '{field}' must be a valid currency format",
        "date" => "The '{field}' field must be a Date.",
        "dateMin" => "The '{field}' field must be greater than or equal to {expected}.",
        "dateMax" => "The '{field}' field must be less than or equal to {expected}.",
        "enumValue" => {
            "The '{field}' field value '{expected}' does not match any of the allowed values."
        }
        "equalValue" => "The '{field}' field value must be equal to '{expected}'.",
        "equalField" => "The '{field}' field value must be equal to '{expected}' field value.",
        "forbidden" => "The '{field}' field is forbidden.",
        "function" => "The '{field}' field must be a function.",
        "email" => "The '{field}' field must be a valid e-mail.",
        "luhn" => "The '{field}' field must be a valid checksum luhn.",
        "mac" => "The '{field}' field must be a valid MAC address.",
        "object" | "record" => "The '{field}' must be an Object.",
        "objectStrict" => "The object '{field}' contains forbidden keys: '{actual}'.",
        "objectMinProps" => "The object '{field}' must contain at least {expected} properties.",
        "objectMaxProps" => "The object '{field}' must contain {expected} properties at most.",
        "url" => "The '{field}' field must be a valid URL.",
        "uuid" => "The '{field}' field must be a valid UUID.",
        "uuidVersion" => "The '{field}' field must be a valid UUID version provided.",
        "classInstanceOf" => "The '{field}' field must be an instance of the '{expected}' class.",
        "objectID" => "The '{field}' field must be an valid ObjectID",
        _ => "undefined",
    }
}

/// `String.prototype.replace(/token/g, repl)`: `$$`, `$&`, `` $` `` and `$'` are special.
pub(super) fn replace_all(s: &str, token: &str, repl: &str) -> String {
    if !repl.contains('$') || !s.contains(token) {
        return s.replace(token, repl);
    }
    let (mut out, mut last) = (String::new(), 0);
    for (at, _) in s.match_indices(token) {
        out.push_str(&s[last..at]);
        let end = at + token.len();
        let mut chars = repl.chars().peekable();
        while let Some(c) = chars.next() {
            let special = (c == '$').then(|| chars.peek().copied()).flatten();
            match special {
                Some('$') => out.push('$'),
                Some('&') => out.push_str(token),
                Some('`') => out.push_str(&s[..at]),
                Some('\'') => out.push_str(&s[end..]),
                _ => {
                    out.push(c);
                    continue;
                }
            }
            chars.next();
        }
        last = end;
    }
    out.push_str(&s[last..]);
    out
}

/// Fills `{field}`, `{expected}` and `{actual}` in one pass over the template, so a value that
/// holds a token, or `$`, goes in as it is and is never scanned again. fastest-validator chains
/// three `replace` calls: a caller then makes the message grow quadratically with its input
/// (`unique` items that read `{actual}k` turned 46 KB into 63 MB).
fn fill(template: &str, field: &str, expected: &str, actual: &str) -> String {
    let cap = template.len() + field.len() + expected.len() + actual.len();
    let (mut out, mut rest) = (String::with_capacity(cap), template);
    while let Some(at) = rest.find('{') {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let (value, token) = [
            (field, "{field}"),
            (expected, "{expected}"),
            (actual, "{actual}"),
        ]
        .into_iter()
        .find(|(_, token)| rest.starts_with(token))
        .unwrap_or(("{", "{"));
        out.push_str(value);
        rest = &rest[token.len()..];
    }
    out.push_str(rest);
    out
}

/// Most errors one validation returns. A value with many bad items would otherwise build one
/// error, with a copy of the item, per item; the first ones are kept and the rest dropped.
/// Behaviour change: Moleculer JS returns every error.
pub(super) const MAX_ERRORS: usize = 100;

/// Whether `errors` holds all it may: loops stop and `fail` ignores what comes after.
pub(super) fn full(errors: &[Value]) -> bool {
    errors.len() >= MAX_ERRORS
}

/// Pushes one error item: `type`, `message`, `field`, `expected`, `actual`, `label`.
/// `None` is `undefined` (key omitted); `Some(Null)` keeps an explicit null.
pub(super) fn fail(
    rule: &Rule,
    errors: &mut Vec<Value>,
    kind: &str,
    path: &Path,
    expected: Option<Value>,
    actual: Option<Value>,
) {
    if !full(errors) {
        errors.push(error_of(rule, kind, path, expected, actual));
    }
}

pub(super) fn error_of(
    rule: &Rule,
    kind: &str,
    path: &Path,
    expected: Option<Value>,
    actual: Option<Value>,
) -> Value {
    let custom = rule.messages.as_ref().and_then(|m| m.get(kind));
    let template = custom.map_or_else(|| template(kind), String::as_str);
    let field = path.render();
    let text = |v: &Option<Value>| v.as_ref().map(js::to_string).unwrap_or_default();
    let message = fill(
        template,
        path.label.unwrap_or(&field),
        &text(&expected),
        &text(&actual),
    );
    let mut e = Map::new();
    e.insert("type".into(), json!(kind));
    e.insert("message".into(), json!(message));
    if !path.is_root() {
        e.insert("field".into(), json!(field));
    }
    if let Some(expected) = expected {
        e.insert("expected".into(), expected);
    }
    if let Some(actual) = actual {
        e.insert("actual".into(), actual);
    }
    if let Some(label) = path.label {
        e.insert("label".into(), json!(label));
    }
    Value::Object(e)
}

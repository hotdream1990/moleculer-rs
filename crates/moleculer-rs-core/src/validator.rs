// Ported from moleculerjs/moleculer src/validators/base.js, with the common rules of
// fastest-validator (any, string, number, boolean, object, array, email, enum, equal,
// forbidden, uuid, url, multi, record, tuple, mac, luhn, currency, objectID). Unknown rule types are accepted as `any`.

use std::sync::Arc;

use serde_json::{Map, Value, json};

mod rules;

use crate::{ActionDef, ActionHandler, Context, Error, EventDef, EventHandler, Result};

/// One compiled rule.
#[derive(Default)]
struct Rule {
    kind: String,
    optional: bool,
    convert: bool,
    default: Option<Value>,
    spec: Map<String, Value>,
    props: Option<Vec<(String, Rule)>>,
    strict: Option<Value>,
    items: Option<Box<Rule>>,
    multi: Vec<Rule>,
    key: Option<Box<Rule>>,
    value: Option<Box<Rule>>,
}

/// Checks `ctx.params` against the action's `params` schema before the handler runs.
pub(crate) fn wrap(handler: ActionHandler, def: &ActionDef) -> ActionHandler {
    let Some(check) = Check::new(def.params.as_ref(), "action", &def.name) else {
        return handler;
    };
    Arc::new(move |mut ctx| match check.run(&mut ctx) {
        Ok(()) => handler(ctx),
        Err(err) => Box::pin(async move { Err(err) }),
    })
}

/// Checks an event's payload against its `params` schema, as Moleculer does for events.
pub(crate) fn wrap_event(handler: EventHandler, def: &EventDef) -> EventHandler {
    let Some(check) = Check::new(def.params.as_ref(), "event", &def.name) else {
        return handler;
    };
    Arc::new(move |mut ctx| match check.run(&mut ctx) {
        Ok(()) => handler(ctx),
        Err(err) => Box::pin(async move { Err(err) }),
    })
}

/// A compiled `params` schema, with the action or event name for its errors.
struct Check {
    rule: Rule,
    field: &'static str,
    name: Arc<str>,
}

impl Check {
    fn new(schema: Option<&Value>, field: &'static str, name: &Arc<str>) -> Option<Arc<Self>> {
        let Some(Value::Object(schema)) = schema else {
            return None;
        };
        let rule = Rule {
            kind: "object".into(),
            strict: schema.get("$$strict").cloned(),
            props: Some(props(schema)),
            ..Rule::default()
        };
        let name = name.clone();
        Some(Arc::new(Self { rule, field, name }))
    }

    fn run(&self, ctx: &mut Context) -> Result<()> {
        if ctx.params.is_null() {
            ctx.params = Value::Object(Map::new());
        }
        let mut errors = Vec::new();
        check(&self.rule, &mut ctx.params, "", &mut errors);
        if errors.is_empty() {
            return Ok(());
        }
        for e in &mut errors {
            e["nodeID"] = json!(ctx.node_id);
            e[self.field] = json!(self.name);
        }
        let errors = Some(Value::Array(errors));
        Err(Error::validation("Parameters validation error!", errors))
    }
}

fn props(schema: &Map<String, Value>) -> Vec<(String, Rule)> {
    let fields = schema.iter().filter(|(k, _)| !k.starts_with("$$"));
    fields.map(|(k, v)| (k.clone(), compile(v))).collect()
}

fn compile(schema: &Value) -> Rule {
    match schema {
        Value::String(short) => {
            let mut parts = short.split('|');
            let mut spec = Map::new();
            let kind = parts.next().unwrap_or("any").to_string();
            for part in parts {
                let (key, val) = part.split_once(':').unwrap_or((part, "true"));
                let val = serde_json::from_str(val).unwrap_or_else(|_| json!(val));
                spec.insert(key.into(), val);
            }
            compile(&Value::Object(spec).tap(|v| v["type"] = json!(kind)))
        }
        Value::Array(list) => Rule {
            kind: "multi".into(),
            multi: list.iter().map(compile).collect(),
            ..Rule::default()
        },
        Value::Object(spec) => {
            let kind: String = spec
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("any")
                .into();
            let sub = |k: &str, d: &str| {
                (kind == "record").then(|| Box::new(compile(spec.get(k).unwrap_or(&json!(d)))))
            };
            let (key, value) = (sub("key", "string"), sub("value", "any"));
            Rule {
                kind,
                optional: spec.get("optional") == Some(&json!(true)),
                convert: spec.get("convert") == Some(&json!(true)),
                default: spec.get("default").cloned(),
                props: spec.get("props").and_then(Value::as_object).map(props),
                strict: spec.get("strict").cloned(),
                items: spec.get("items").map(|i| Box::new(compile(i))),
                multi: Vec::new(),
                key,
                value,
                spec: spec.clone(),
            }
        }
        _ => Rule::default(),
    }
}

trait Tap: Sized {
    fn tap(self, f: impl FnOnce(&mut Self)) -> Self;
}

impl Tap for Value {
    fn tap(mut self, f: impl FnOnce(&mut Self)) -> Self {
        f(&mut self);
        self
    }
}

fn check(rule: &Rule, value: &mut Value, field: &str, errors: &mut Vec<Value>) {
    if value.is_null() {
        if let Some(default) = &rule.default {
            *value = default.clone();
        } else if rule.kind == "forbidden" || rule.optional {
            return;
        } else {
            return fail(errors, "required", field, None, None);
        }
    }
    let num = |key: &str| rule.spec.get(key).and_then(Value::as_f64);
    let flag = |key: &str| rule.spec.get(key) == Some(&json!(true));
    let actual = Some(value.clone());
    match rule.kind.as_str() {
        "string" | "email" | "uuid" | "url" => {
            if rule.convert && !value.is_string() {
                *value = json!(value.to_string().trim_matches('"'));
            }
            let Some(s) = value.as_str() else {
                return fail(errors, &rule.kind, field, None, actual);
            };
            let len = s.chars().count() as f64;
            let bad = |ok: bool| !ok;
            if rule.kind == "string" {
                if rule.spec.get("empty") == Some(&json!(false)) && s.is_empty() {
                    return fail(errors, "stringEmpty", field, None, actual);
                }
                for (key, kind, ok) in [
                    ("min", "stringMin", num("min").is_none_or(|m| len >= m)),
                    ("max", "stringMax", num("max").is_none_or(|m| len <= m)),
                    (
                        "length",
                        "stringLength",
                        num("length").is_none_or(|m| len == m),
                    ),
                ] {
                    if bad(ok) {
                        fail(
                            errors,
                            kind,
                            field,
                            rule.spec.get(key).cloned(),
                            actual.clone(),
                        );
                    }
                }
            } else if !valid_format(&rule.kind, s) {
                fail(errors, &rule.kind, field, None, actual);
            }
        }
        "number" => {
            if rule.convert && !value.is_number() {
                let parsed = value.as_str().and_then(|s| s.trim().parse::<f64>().ok());
                if let Some(n) = parsed.or(value.as_bool().map(f64::from)) {
                    *value = json!(n);
                }
            }
            let Some(n) = value.as_f64() else {
                return fail(errors, "number", field, None, actual);
            };
            let checks = [
                ("min", "numberMin", num("min").is_none_or(|m| n >= m)),
                ("max", "numberMax", num("max").is_none_or(|m| n <= m)),
                ("equal", "numberEqual", num("equal").is_none_or(|m| n == m)),
                (
                    "integer",
                    "numberInteger",
                    !flag("integer") || n.fract() == 0.0,
                ),
                ("positive", "numberPositive", !flag("positive") || n > 0.0),
                ("negative", "numberNegative", !flag("negative") || n < 0.0),
            ];
            for (key, kind, ok) in checks {
                if !ok {
                    let expected = rule.spec.get(key).filter(|v| !v.is_boolean()).cloned();
                    fail(errors, kind, field, expected, actual.clone());
                }
            }
        }
        "boolean" => {
            if rule.convert {
                match value.as_str().or(value
                    .as_i64()
                    .map(|n| if n == 0 { "false" } else { "true" }))
                {
                    Some("true" | "1" | "on") => *value = json!(true),
                    Some("false" | "0" | "off") => *value = json!(false),
                    _ => {}
                }
            }
            if !value.is_boolean() {
                fail(errors, "boolean", field, None, actual);
            }
        }
        "object" => {
            let Some(obj) = value.as_object_mut() else {
                return fail(errors, "object", field, None, actual);
            };
            let Some(props) = &rule.props else { return };
            for (key, sub) in props {
                let path = if field.is_empty() {
                    key.clone()
                } else {
                    format!("{field}.{key}")
                };
                let mut v = obj.remove(key).unwrap_or(Value::Null);
                check(sub, &mut v, &path, errors);
                if !v.is_null() {
                    obj.insert(key.clone(), v);
                }
            }
            let extra: Vec<String> = obj
                .keys()
                .filter(|k| !props.iter().any(|(p, _)| p == *k))
                .cloned()
                .collect();
            match rule.strict.as_ref() {
                Some(Value::String(s)) if s == "remove" => {
                    extra.iter().for_each(|k| drop(obj.remove(k)))
                }
                Some(Value::Bool(true)) if !extra.is_empty() => fail(
                    errors,
                    "objectStrict",
                    field,
                    Some(json!(
                        props
                            .iter()
                            .map(|(p, _)| p.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    )),
                    Some(json!(extra.join(", "))),
                ),
                _ => {}
            }
        }
        "array" => {
            let Some(list) = value.as_array_mut() else {
                return fail(errors, "array", field, None, actual);
            };
            let len = list.len() as f64;
            if rule.spec.get("empty") == Some(&json!(false)) && list.is_empty() {
                fail(errors, "arrayEmpty", field, None, actual.clone());
            }
            for (key, kind, ok) in [
                ("min", "arrayMin", num("min").is_none_or(|m| len >= m)),
                ("max", "arrayMax", num("max").is_none_or(|m| len <= m)),
                (
                    "length",
                    "arrayLength",
                    num("length").is_none_or(|m| len == m),
                ),
            ] {
                if !ok {
                    fail(
                        errors,
                        kind,
                        field,
                        rule.spec.get(key).cloned(),
                        actual.clone(),
                    );
                }
            }
            if let Some(items) = &rule.items {
                for (i, item) in list.iter_mut().enumerate() {
                    check(items, item, &format!("{field}[{i}]"), errors);
                }
            }
        }
        "enum" => {
            let values = rule.spec.get("values").and_then(Value::as_array);
            if !values.is_some_and(|v| v.contains(value)) {
                let expected =
                    values.map(|v| json!(v.iter().map(js_string).collect::<Vec<_>>().join(", ")));
                fail(errors, "enumValue", field, expected, actual);
            }
        }
        "equal" => {
            let expected = rule.spec.get("value").cloned().unwrap_or(Value::Null);
            if *value != expected {
                fail(errors, "equalValue", field, Some(expected), actual);
            }
        }
        "forbidden" => fail(errors, "forbidden", field, None, actual),
        "multi" => {
            let mut first = Vec::new();
            for (i, sub) in rule.multi.iter().enumerate() {
                let (mut v, mut errs) = (value.clone(), Vec::new());
                check(sub, &mut v, field, &mut errs);
                if errs.is_empty() {
                    return *value = v;
                }
                if i == 0 {
                    first = errs;
                }
            }
            errors.extend(first);
        }
        "record" | "tuple" | "mac" | "luhn" | "currency" | "objectID" => {
            rules::run(rule, value, field, errors, actual)
        }
        _ => {}
    }
}

fn valid_format(kind: &str, s: &str) -> bool {
    match kind {
        "email" => s.split_once('@').is_some_and(|(user, host)| {
            !user.is_empty()
                && host.contains('.')
                && !host.starts_with('.')
                && !host.ends_with('.')
                && !s.contains(char::is_whitespace)
        }),
        "uuid" => uuid::Uuid::try_parse(s).is_ok(),
        "url" => {
            (s.starts_with("http://") || s.starts_with("https://"))
                && s.len() > 8
                && !s.contains(char::is_whitespace)
        }
        _ => true,
    }
}

fn js_string(v: &Value) -> String {
    v.as_str().map_or_else(|| v.to_string(), str::to_owned)
}

fn fail(
    errors: &mut Vec<Value>,
    kind: &str,
    field: &str,
    expected: Option<Value>,
    actual: Option<Value>,
) {
    let template = match kind {
        "required" => "The '{field}' field is required.",
        "string" => "The '{field}' field must be a string.",
        "stringEmpty" => "The '{field}' field must not be empty.",
        "stringMin" => {
            "The '{field}' field length must be greater than or equal to {expected} characters long."
        }
        "stringMax" => {
            "The '{field}' field length must be less than or equal to {expected} characters long."
        }
        "stringLength" => "The '{field}' field length must be {expected} characters long.",
        "number" => "The '{field}' field must be a number.",
        "numberMin" => "The '{field}' field must be greater than or equal to {expected}.",
        "numberMax" => "The '{field}' field must be less than or equal to {expected}.",
        "numberEqual" => "The '{field}' field must be equal to {expected}.",
        "numberInteger" => "The '{field}' field must be an integer.",
        "numberPositive" => "The '{field}' field must be a positive number.",
        "numberNegative" => "The '{field}' field must be a negative number.",
        "boolean" => "The '{field}' field must be a boolean.",
        "object" => "The '{field}' must be an Object.",
        "objectStrict" => "The object '{field}' contains forbidden keys: '{actual}'.",
        "array" => "The '{field}' field must be an array.",
        "arrayEmpty" => "The '{field}' field must not be an empty array.",
        "arrayMin" => "The '{field}' field must contain at least {expected} items.",
        "arrayMax" => "The '{field}' field must contain less than or equal to {expected} items.",
        "arrayLength" => "The '{field}' field must contain {expected} items.",
        "email" => "The '{field}' field must be a valid e-mail.",
        "enumValue" => {
            "The '{field}' field value '{expected}' does not match any of the allowed values."
        }
        "equalValue" => "The '{field}' field value must be equal to '{expected}'.",
        "forbidden" => "The '{field}' field is forbidden.",
        "uuid" => "The '{field}' field must be a valid UUID.",
        "record" => "The '{field}' must be an Object.",
        "tuple" => "The '{field}' field must be an array.",
        "tupleEmpty" => "The '{field}' field must not be an empty array.",
        "tupleLength" => "The '{field}' field must contain {expected} items.",
        "mac" => "The '{field}' field must be a valid MAC address.",
        "luhn" => "The '{field}' field must be a valid checksum luhn.",
        "currency" => "The '{field}' must be a valid currency format",
        "objectID" => "The '{field}' field must be an valid ObjectID",
        _ => "The '{field}' field must be a valid URL.",
    };
    let text = |v: &Option<Value>| v.as_ref().map(js_string).unwrap_or_default();
    let message = template
        .replace("{field}", field)
        .replace("{expected}", &text(&expected))
        .replace("{actual}", &text(&actual));
    let mut e = json!({ "type": kind, "message": message, "field": field });
    if let Some(expected) = expected {
        e["expected"] = expected;
    }
    if let Some(actual) = actual {
        e["actual"] = actual;
    }
    errors.push(e);
}

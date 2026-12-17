// Schema -> compiled rules: shorthand strings, `$$type`, arrays (multi), `$$root`.

use std::collections::HashMap;

use serde_json::{Map, Value, json};

use super::messages::{STRING_KINDS, template};
use super::{Kind, Rule, composite, container, formats, js, scalar, text};

/// The rule for a whole `params` schema.
pub(super) fn root(schema: &Value) -> Rule {
    match schema {
        Value::Object(map) if !js::is_true(map, "$$root") => {
            let obj = container::Obj::root(map);
            Rule {
                kind: Kind::Obj(obj),
                ..Rule::default()
            }
        }
        _ => compile(schema),
    }
}

pub(super) fn compile(schema: &Value) -> Rule {
    match schema {
        Value::Array(list) => multi(list),
        other => from_spec(&resolve(other)),
    }
}

/// `schema.x || default` compiled as a rule.
pub(super) fn compile_or(spec: &Map<String, Value>, key: &str, default: &str) -> Rule {
    match spec.get(key).filter(|v| js::truthy(v)) {
        Some(v) => compile(v),
        None => compile(&json!(default)),
    }
}

fn multi(list: &[Value]) -> Rule {
    let subs: Vec<Rule> = list.iter().map(compile).collect();
    let optional = !subs.is_empty() && subs.iter().all(|r| r.optional);
    let nullable = !subs.is_empty() && subs.iter().all(|r| r.nullable);
    Rule {
        kind: Kind::Multi(subs),
        optional,
        nullable,
        ..Rule::default()
    }
}

/// `resolveType` for a string or an object: the full spec map of the rule.
fn resolve(schema: &Value) -> Map<String, Value> {
    let mut spec = match schema {
        Value::String(short) => shorthand(short),
        Value::Object(map) => map.clone(),
        _ => Map::new(),
    };
    if let Some(ty) = spec.remove("$$type") {
        let mut base = resolve(&ty);
        base.insert("props".into(), Value::Object(spec));
        spec = base;
    }
    spec
}

/// `parseShortHand`: `string|min:3|optional|no-trim`, and `type[]` for arrays.
fn shorthand(text: &str) -> Map<String, Value> {
    let mut parts = text.split('|').map(str::trim);
    let ty = parts.next().unwrap_or_default();
    let mut spec = Map::new();
    match ty.strip_suffix("[]") {
        Some(item) => {
            spec.insert("type".into(), json!("array"));
            spec.insert("items".into(), json!(item));
        }
        None => {
            spec.insert("type".into(), json!(ty));
        }
    }
    for part in parts {
        let Some((key, val)) = part.split_once(':') else {
            match part.strip_prefix("no-") {
                Some(key) => spec.insert(key.into(), Value::Bool(false)),
                None => spec.insert(part.into(), Value::Bool(true)),
            };
            continue;
        };
        let val = val.trim();
        let value = match val {
            "true" => json!(true),
            "false" => json!(false),
            _ => match js::number_of(val) {
                n if n.is_nan() || n.is_infinite() => json!(val),
                n => json!(n),
            },
        };
        spec.insert(key.trim().into(), integral(value));
    }
    spec
}

/// Writes whole numbers as integers, as JS prints them.
fn integral(v: Value) -> Value {
    match v.as_f64() {
        Some(n) if n.fract() == 0.0 && n.abs() < 9e15 && v.is_f64() => json!(n as i64),
        _ => v,
    }
}

fn from_spec(spec: &Map<String, Value>) -> Rule {
    let ty = spec.get("type").and_then(Value::as_str).unwrap_or("any");
    let kind = match ty {
        "string" => Kind::Str(text::Str::new(spec)),
        "email" => Kind::Email(formats::Email::new(spec)),
        "url" => Kind::Url {
            empty: js::flag(spec, "empty"),
        },
        "uuid" => Kind::Uuid(formats::Uuid::new(spec)),
        "mac" => Kind::Mac,
        "luhn" => Kind::Luhn,
        "currency" => Kind::Currency(spec.clone()),
        "objectID" => Kind::ObjectId,
        "number" => Kind::Num(scalar::Num::new(spec)),
        "boolean" => Kind::Bool {
            convert: js::is_true(spec, "convert"),
        },
        "date" => Kind::Date {
            convert: js::is_true(spec, "convert"),
        },
        "enum" => Kind::Enum(scalar::EnumRule::new(spec)),
        "equal" => Kind::Equal(scalar::Equal::new(spec)),
        "forbidden" => Kind::Forbidden {
            remove: js::flag(spec, "remove"),
        },
        "object" => Kind::Obj(container::Obj::new(spec)),
        "array" => Kind::Arr(container::Arr::new(spec)),
        "tuple" => Kind::Tuple(composite::Tuple::new(spec)),
        "record" => Kind::Record(composite::Record::new(spec)),
        "multi" => {
            let rules = spec.get("rules").and_then(Value::as_array);
            Kind::Multi(rules.map_or_else(Vec::new, |l| l.iter().map(compile).collect()))
        }
        _ => Kind::Any,
    };
    Rule {
        kind,
        optional: js::is_true(spec, "optional"),
        nullable: js::is_true(spec, "nullable"),
        default: spec.get("default").filter(|v| !v.is_null()).cloned(),
        messages: spec.get("messages").and_then(Value::as_object).map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), js::to_string(v)))
                .collect()
        }),
    }
}

/// `patchKeyRuleMessages`: the key rule of a `record` says "key" where strings say "field".
pub(super) fn patch_key_messages(rule: &mut Rule) {
    let custom = rule.messages.take().unwrap_or_default();
    let mut all: HashMap<String, String> = STRING_KINDS
        .iter()
        .map(|k| ((*k).to_owned(), template(k).to_owned()))
        .collect();
    all.extend(custom);
    let patched = all
        .into_iter()
        .map(|(k, v)| match k.starts_with("string") {
            true => (k, v.replacen(" field ", " key ", 1)),
            false => (k, v),
        })
        .collect();
    rule.messages = Some(patched);
}

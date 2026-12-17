// Container rules: object and array.

use std::collections::HashSet;

use serde_json::{Map, Value, json};

use super::compile::compile;
use super::{Path, Rule, check, check_at, fail, js};

type Limit = Option<(f64, Value)>;

#[derive(Clone, Copy, PartialEq)]
enum Strict {
    Off,
    Remove,
    Error,
}

fn strict_of(v: Option<&Value>) -> Strict {
    match v {
        Some(Value::String(s)) if s == "remove" => Strict::Remove,
        Some(v) if js::truthy(v) => Strict::Error,
        _ => Strict::Off,
    }
}

pub(super) struct Obj {
    props: Option<Vec<(String, Rule)>>,
    /// `Object.keys(schema)`: what `strict` lets through.
    allowed: Vec<String>,
    strict: Strict,
    min_props: Limit,
    max_props: Limit,
}

fn compile_props(map: &Map<String, Value>) -> Vec<(String, Rule)> {
    let fields = map.iter().filter(|(k, _)| !k.starts_with("$$"));
    fields.map(|(k, v)| (k.clone(), compile(v))).collect()
}

impl Obj {
    /// The root schema `{ a: "string", $$strict: true }`.
    pub(super) fn root(map: &Map<String, Value>) -> Self {
        Self {
            props: Some(compile_props(map)),
            allowed: map
                .keys()
                .filter(|k| !k.starts_with("$$"))
                .cloned()
                .collect(),
            strict: strict_of(map.get("$$strict")),
            min_props: None,
            max_props: None,
        }
    }

    pub(super) fn new(spec: &Map<String, Value>) -> Self {
        let props = ["properties", "props"]
            .iter()
            .filter_map(|k| spec.get(*k))
            .find(|v| js::truthy(v))
            .and_then(Value::as_object);
        Self {
            props: props.map(compile_props),
            allowed: props
                .map(|p| p.keys().cloned().collect())
                .unwrap_or_default(),
            strict: strict_of(spec.get("strict")),
            min_props: js::num_opt(spec, "minProps"),
            max_props: js::num_opt(spec, "maxProps"),
        }
    }

    pub(super) fn run(&self, rule: &Rule, value: &mut Value, path: &Path, errors: &mut Vec<Value>) {
        let Value::Object(obj) = value else {
            return fail(rule, errors, "object", path, None, Some(value.clone()));
        };
        if let Some(props) = &self.props {
            for (key, sub) in props {
                let mut slot = obj.get_mut(key.as_str()).map(std::mem::take);
                let existed = slot.is_some();
                check(sub, &mut slot, &path.prop(key), Some(&*obj), errors);
                match (slot, existed) {
                    (Some(v), true) => obj.get_mut(key.as_str()).map(|s| *s = v).unwrap_or(()),
                    (Some(v), false) => drop(obj.insert(key.clone(), v)),
                    (None, true) => drop(obj.remove(key.as_str())),
                    (None, false) => {}
                }
            }
            self.strictness(rule, obj, path, errors);
        }
        let count = obj.len();
        let n = count as f64;
        let limits = [
            (
                "objectMinProps",
                &self.min_props,
                self.min_props.as_ref().is_some_and(|m| n < m.0),
            ),
            (
                "objectMaxProps",
                &self.max_props,
                self.max_props.as_ref().is_some_and(|m| n > m.0),
            ),
        ];
        for (kind, limit, bad) in limits {
            if let (true, Some((_, expected))) = (bad, limit) {
                fail(
                    rule,
                    errors,
                    kind,
                    path,
                    Some(expected.clone()),
                    Some(json!(count)),
                );
            }
        }
    }

    fn strictness(
        &self,
        rule: &Rule,
        obj: &mut Map<String, Value>,
        path: &Path,
        errors: &mut Vec<Value>,
    ) {
        if self.strict == Strict::Off {
            return;
        }
        let invalid: Vec<String> = obj
            .keys()
            .filter(|k| !self.allowed.contains(k))
            .cloned()
            .collect();
        if invalid.is_empty() {
            return;
        }
        if self.strict == Strict::Remove {
            if errors.is_empty() {
                invalid.iter().for_each(|k| drop(obj.remove(k)));
            }
            return;
        }
        let (expected, actual) = (js::unescape(&self.allowed.join(", ")), invalid.join(", "));
        fail(
            rule,
            errors,
            "objectStrict",
            path,
            Some(json!(expected)),
            Some(json!(actual)),
        );
    }
}

pub(super) struct Arr {
    convert: bool,
    empty_false: bool,
    min: Limit,
    max: Limit,
    length: Limit,
    contains: Option<Value>,
    unique: bool,
    enumv: Option<Vec<Value>>,
    items: Option<Box<Rule>>,
}

/// Set keys for `new Set(array)`: primitives by value, objects never equal.
#[derive(Clone, Copy, Hash, PartialEq, Eq)]
enum Key<'a> {
    Null,
    Bool(bool),
    Num(u64),
    Str(&'a str),
}

fn key_of(v: &Value) -> Option<Key<'_>> {
    Some(match v {
        Value::Null => Key::Null,
        Value::Bool(b) => Key::Bool(*b),
        Value::Number(n) => Key::Num((n.as_f64()? + 0.0).to_bits()),
        Value::String(s) => Key::Str(s),
        _ => return None,
    })
}

fn duplicates(list: &[Value]) -> Vec<Value> {
    let (mut seen, mut dup, mut out) = (HashSet::new(), HashSet::new(), Vec::new());
    for item in list {
        let Some(key) = key_of(item) else { continue };
        if !seen.insert(key) && dup.insert(key) {
            out.push(item.clone());
        }
    }
    out
}

impl Arr {
    pub(super) fn new(spec: &Map<String, Value>) -> Self {
        Self {
            convert: js::is_true(spec, "convert"),
            empty_false: js::is_false(spec, "empty"),
            min: js::num_opt(spec, "min"),
            max: js::num_opt(spec, "max"),
            length: js::num_opt(spec, "length"),
            contains: spec.get("contains").filter(|v| !v.is_null()).cloned(),
            unique: js::is_true(spec, "unique"),
            enumv: spec.get("enum").and_then(Value::as_array).cloned(),
            items: spec
                .get("items")
                .filter(|v| !v.is_null())
                .map(|i| Box::new(compile(i))),
        }
    }

    pub(super) fn run(
        &self,
        rule: &Rule,
        value: &mut Value,
        path: &Path,
        parent: Option<&Map<String, Value>>,
        errors: &mut Vec<Value>,
    ) {
        if self.convert && !value.is_array() {
            *value = Value::Array(vec![std::mem::take(value)]);
        }
        let Value::Array(list) = value else {
            return fail(rule, errors, "array", path, None, Some(value.clone()));
        };
        let len = list.len();
        let mut err = |kind: &str, expected: Option<Value>, actual: Value| {
            fail(rule, errors, kind, path, expected, Some(actual))
        };
        if self.empty_false && len == 0 {
            err("arrayEmpty", None, json!([]));
        }
        let n = len as f64;
        let bounds = [
            (
                "arrayMin",
                &self.min,
                self.min.as_ref().is_some_and(|m| n < m.0),
            ),
            (
                "arrayMax",
                &self.max,
                self.max.as_ref().is_some_and(|m| n > m.0),
            ),
            (
                "arrayLength",
                &self.length,
                self.length.as_ref().is_some_and(|m| n != m.0),
            ),
        ];
        for (kind, limit, bad) in bounds {
            if let (true, Some((_, expected))) = (bad, limit) {
                err(kind, Some(expected.clone()), json!(len));
            }
        }
        if let Some(c) = &self.contains
            && !list.iter().any(|v| js::strict_eq(v, c))
        {
            err("arrayContains", Some(c.clone()), Value::Array(list.clone()));
        }
        if self.unique {
            let dups = duplicates(list);
            if !dups.is_empty() {
                err(
                    "arrayUnique",
                    Some(Value::Array(dups)),
                    Value::Array(list.clone()),
                );
            }
        }
        if let Some(allowed) = &self.enumv {
            let joined = allowed
                .iter()
                .map(js::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            for item in list
                .iter()
                .filter(|i| !allowed.iter().any(|a| js::strict_eq(a, i)))
            {
                err(
                    "arrayEnum",
                    Some(json!(js::unescape(&joined))),
                    item.clone(),
                );
            }
        }
        if let Some(items) = &self.items {
            for (i, item) in list.iter_mut().enumerate() {
                let mut slot = Some(std::mem::take(item));
                check_at(items, &mut slot, &path.idx(i), path, parent, errors);
                *item = slot.unwrap_or(Value::Null);
            }
        }
    }
}

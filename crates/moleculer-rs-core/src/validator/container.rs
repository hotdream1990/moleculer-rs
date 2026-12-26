// Container rules: object and array.

use std::collections::HashSet;

use serde_json::{Map, Value, json};

use super::compile::{Compiled, compile};
use super::messages::{error_of, full};
use super::{Kind, Path, Rule, check, check_at, fail, js};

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
    /// The rules in the order they run: those that read a sibling (`equal` with a `field`)
    /// last, so they see it converted and sanitized.
    props: Option<Vec<(String, Rule)>>,
    /// The `label` of the last property in schema order.
    end_label: Option<String>,
    /// What `strict` lets through, as `expected` of the error: `Object.keys(schema).join(", ")`.
    allowed: HashSet<String>,
    allowed_text: String,
    strict: Strict,
    min_props: Limit,
    max_props: Limit,
}

/// `Object.keys` order: integer-like keys first, ascending, then the rest as `Map` has them
/// (by name, not as declared).
fn js_order<'a>(keys: impl Iterator<Item = &'a String>) -> Vec<&'a String> {
    let index = |k: &str| {
        let canonical = k == "0" || !k.starts_with('0');
        canonical
            .then(|| k.parse::<u32>().ok())
            .flatten()
            .filter(|n| *n != u32::MAX)
    };
    let (mut ints, rest): (Vec<_>, Vec<_>) = keys.partition(|k| index(k).is_some());
    ints.sort_by_key(|k| index(k));
    ints.extend(rest);
    ints
}

fn compile_props(map: &Map<String, Value>) -> Compiled<Vec<(String, Rule)>> {
    let keys = js_order(map.keys()).into_iter();
    let fields = keys.filter(|k| !k.starts_with("$$"));
    fields
        .map(|k| {
            let rule = compile(&map[k])?;
            if rule.label_not_text {
                return Err("Invalid label: str.replace is not a function".into());
            }
            Ok((k.clone(), rule))
        })
        .collect()
}

/// The properties in the order they run, and the label of the last one as declared.
fn ordered(mut props: Vec<(String, Rule)>) -> (Vec<(String, Rule)>, Option<String>) {
    let end_label = props.last().and_then(|(_, rule)| rule.label.clone());
    props.sort_by_cached_key(|(_, rule)| rule.wants_parent());
    (props, end_label)
}

/// What `strict` lets through, and as `expected` of its error when it is not `remove`.
fn allowed_of(
    props: &Map<String, Value>,
    meta: bool,
    strict: Strict,
) -> Compiled<(HashSet<String>, String)> {
    let keys = js_order(props.keys()).into_iter();
    let allowed: Vec<String> = keys
        .filter(|k| !(meta && k.starts_with("$$")))
        .cloned()
        .collect();
    let text = match strict {
        Strict::Error => js::unescape(&allowed.join(", "))?,
        _ => String::new(),
    };
    Ok((allowed.into_iter().collect(), text))
}

impl Obj {
    /// The root schema `{ a: "string", $$strict: true }`.
    pub(super) fn root(map: &Map<String, Value>) -> Compiled<Self> {
        let strict = strict_of(map.get("$$strict"));
        let (allowed, allowed_text) = allowed_of(map, true, strict)?;
        let (props, end_label) = ordered(compile_props(map)?);
        Ok(Self {
            props: Some(props),
            end_label,
            allowed,
            allowed_text,
            strict,
            min_props: None,
            max_props: None,
        })
    }

    pub(super) fn new(spec: &Map<String, Value>) -> Compiled<Self> {
        let props = ["properties", "props"]
            .iter()
            .filter_map(|k| spec.get(*k))
            .find(|v| js::truthy(v));
        // `Object.keys("abc")` has a key per character, each a rule that is not a type.
        if let Some(Value::String(text)) = props {
            let first: String = text.chars().take(1).collect();
            return Err(format!("Invalid '{first}' type in validator schema."));
        }
        let props = props.and_then(Value::as_object);
        let strict = strict_of(spec.get("strict"));
        let (allowed, allowed_text) = match props {
            Some(p) => allowed_of(p, false, strict)?,
            None => Default::default(),
        };
        let (props, end_label) = match props.map(compile_props).transpose()? {
            Some(props) => {
                let (props, end_label) = ordered(props);
                (Some(props), end_label)
            }
            None => (None, None),
        };
        Ok(Self {
            props,
            end_label,
            allowed,
            allowed_text,
            strict,
            min_props: js::num_opt(spec, "minProps")?,
            max_props: js::num_opt(spec, "maxProps")?,
        })
    }

    pub(super) fn run(&self, rule: &Rule, value: &mut Value, path: &Path, errors: &mut Vec<Value>) {
        let Value::Object(obj) = value else {
            return fail(rule, errors, "object", path, None, Some(value.clone()));
        };
        let mut removed = 0;
        if let Some(props) = &self.props {
            for (key, sub) in props {
                let mut slot = obj.get_mut(key.as_str()).map(std::mem::take);
                let existed = slot.is_some();
                let child = path.prop(key, sub.label.as_deref());
                check(sub, &mut slot, &child, Some(&*obj), errors);
                match (slot, existed) {
                    (Some(v), true) => obj.get_mut(key.as_str()).map(|s| *s = v).unwrap_or(()),
                    (Some(v), false) => drop(obj.insert(key.clone(), v)),
                    (None, true) => {
                        // `forbidden|remove` leaves the key, undefined, for `Object.keys`.
                        removed += 1;
                        obj.remove(key.as_str());
                    }
                    (None, false) => {}
                }
            }
        }
        // fastest-validator reuses the label variable of the last property for what follows.
        let end = match self.props.as_deref() {
            Some([_, ..]) => path.labelled(self.end_label.as_deref()),
            _ => *path,
        };
        let path = &end;
        if self.props.is_some() {
            self.strictness(rule, obj, path, errors);
        }
        let count = obj.len() + removed;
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
            .filter(|k| !self.allowed.contains(*k))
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
        let actual = js_order(invalid.iter())
            .into_iter()
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        let expected = Some(json!(self.allowed_text));
        fail(
            rule,
            errors,
            "objectStrict",
            path,
            expected,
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
    /// The allowed values, and their joined text as `expected`.
    enumv: Option<(Vec<Value>, String)>,
    pub(super) items: Option<Box<Rule>>,
}

pub(super) fn join(list: &[Value]) -> String {
    list.iter()
        .map(js::to_string)
        .collect::<Vec<_>>()
        .join(", ")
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
    pub(super) fn new(spec: &Map<String, Value>) -> Compiled<Self> {
        let enumv = match spec.get("enum").filter(|v| !v.is_null()) {
            None => None,
            Some(Value::Array(list)) => Some((list.clone(), js::unescape(&join(list))?)),
            Some(_) => {
                return Err("Invalid 'array' schema. The 'enum' field must be an array.".into());
            }
        };
        Ok(Self {
            convert: js::is_true(spec, "convert"),
            empty_false: js::is_false(spec, "empty"),
            min: js::num_opt(spec, "min")?,
            max: js::num_opt(spec, "max")?,
            length: js::num_opt(spec, "length")?,
            contains: spec.get("contains").filter(|v| !v.is_null()).cloned(),
            unique: js::is_true(spec, "unique"),
            enumv,
            items: spec
                .get("items")
                .filter(|v| !v.is_null())
                .map(|i| compile(i).map(Box::new))
                .transpose()?,
        })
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
        // Errors that show the array, or an array or object in it, show it as the items leave
        // it: fastest-validator keeps that value, not a copy, in the error, and renders the
        // message at the end. `late` holds the error, its `expected`, and the item if not all.
        let mut late = Vec::new();
        // A late error is only recorded while `fail` will push it: `errors[at]` must exist.
        if let Some(c) = &self.contains
            && !full(errors)
            && !list.iter().any(|v| js::strict_eq(v, c))
        {
            late.push((errors.len(), "arrayContains", Some(c.clone()), None));
            fail(rule, errors, "arrayContains", path, None, None);
        }
        if self.unique && !full(errors) {
            let dups = duplicates(list);
            if !dups.is_empty() {
                late.push((errors.len(), "arrayUnique", Some(Value::Array(dups)), None));
                fail(rule, errors, "arrayUnique", path, None, None);
            }
        }
        if let Some((allowed, joined)) = &self.enumv {
            for (at, item) in list.iter().enumerate() {
                if full(errors) {
                    break;
                }
                if allowed.iter().any(|a| js::strict_eq(a, item)) {
                    continue;
                }
                if matches!(item, Value::Array(_) | Value::Object(_)) {
                    let shown = Some((at, item.clone()));
                    late.push((errors.len(), "arrayEnum", Some(json!(joined)), shown));
                }
                fail(
                    rule,
                    errors,
                    "arrayEnum",
                    path,
                    Some(json!(joined)),
                    Some(item.clone()),
                );
            }
        }
        if let Some(items) = &self.items {
            for (i, item) in list.iter_mut().enumerate() {
                if full(errors) {
                    break;
                }
                let mut slot = Some(std::mem::take(item));
                check_at(items, &mut slot, &path.idx(i), path, parent, errors);
                *item = slot.unwrap_or(Value::Null);
            }
        }
        // An item the rule changes in place shows its changes; one it replaces, as it was.
        let in_place = self
            .items
            .as_deref()
            .is_some_and(|r| matches!(r.kind, Kind::Obj(_) | Kind::Arr(_) | Kind::Tuple(_)));
        for (at, kind, expected, item) in late {
            let actual = match item {
                None => Value::Array(list.clone()),
                Some((i, _)) if in_place => list[i].clone(),
                Some((_, original)) => original,
            };
            errors[at] = error_of(rule, kind, path, expected, Some(actual));
        }
    }
}

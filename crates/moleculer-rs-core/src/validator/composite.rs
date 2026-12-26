// Composite rules: tuple, record, multi.

use serde_json::{Map, Value, json};

use super::compile::{Compiled, compile, compile_or, patch_key_messages};
use super::messages::{MAX_ERRORS, full};
use super::{Path, Rule, check, check_at, fail, js};

pub(super) struct Tuple {
    empty_false: bool,
    pub(super) items: Option<Vec<Rule>>,
}

impl Tuple {
    pub(super) fn new(spec: &Map<String, Value>) -> Compiled<Self> {
        let items = match spec.get("items").filter(|v| !v.is_null()) {
            None => None,
            Some(Value::Array(list)) if list.is_empty() => {
                return Err(
                    "Invalid 'tuple' schema. The 'items' field must not be an empty array.".into(),
                );
            }
            Some(Value::Array(list)) => {
                Some(list.iter().map(compile).collect::<Compiled<Vec<_>>>()?)
            }
            Some(_) => {
                return Err("Invalid 'tuple' schema. The 'items' field must be an array.".into());
            }
        };
        Ok(Self {
            empty_false: js::is_false(spec, "empty"),
            items,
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
        let Value::Array(list) = value else {
            return fail(rule, errors, "tuple", path, None, Some(value.clone()));
        };
        let len = list.len();
        if self.empty_false && len == 0 {
            return fail(rule, errors, "tupleEmpty", path, None, Some(json!([])));
        }
        let Some(items) = &self.items else { return };
        if len == 0 {
            return;
        }
        if len != items.len() {
            let (expected, actual) = (json!(items.len()), json!(len));
            return fail(
                rule,
                errors,
                "tupleLength",
                path,
                Some(expected),
                Some(actual),
            );
        }
        for (i, (sub, item)) in items.iter().zip(list.iter_mut()).enumerate() {
            let mut slot = Some(std::mem::take(item));
            check_at(sub, &mut slot, &path.idx(i), path, parent, errors);
            *item = slot.unwrap_or(Value::Null);
        }
    }
}

pub(super) struct Record {
    key: Box<Rule>,
    value: Box<Rule>,
}

impl Record {
    pub(super) fn new(spec: &Map<String, Value>) -> Compiled<Self> {
        let mut key = compile_or(spec, "key", "string")?;
        patch_key_messages(&mut key);
        Ok(Self {
            key: Box::new(key),
            value: Box::new(compile_or(spec, "value", "any")?),
        })
    }

    pub(super) fn run(&self, rule: &Rule, value: &mut Value, path: &Path, errors: &mut Vec<Value>) {
        let Value::Object(obj) = value else {
            return fail(rule, errors, "record", path, None, Some(value.clone()));
        };
        // The rules of the keys and values see the record as their parent.
        let wants = self.key.wants_parent() || self.value.wants_parent();
        let parent = wants.then(|| obj.clone());
        let mut out = Map::new();
        let mut entries = std::mem::take(obj).into_iter();
        for (k, v) in entries.by_ref() {
            if full(errors) {
                // Keep the rest as it is: the call fails anyway.
                out.insert(k, v);
                break;
            }
            let child = path.key(&k);
            let mut key = Some(Value::String(k.clone()));
            check_at(&self.key, &mut key, &child, path, parent.as_ref(), errors);
            let key = key.map_or_else(|| k.clone(), |v| js::to_string(&v));
            let mut slot = Some(v);
            check_at(
                &self.value,
                &mut slot,
                &child,
                path,
                parent.as_ref(),
                errors,
            );
            if let Some(v) = slot {
                out.insert(key, v);
            }
        }
        out.extend(entries);
        *obj = out;
    }
}

/// The first sub-rule that accepts the value wins, with what it leaves in the slot (nothing,
/// for a `forbidden` that removes); otherwise every sub-rule's errors are kept.
pub(super) fn multi(
    subs: &[Rule],
    slot: &mut Option<Value>,
    path: &Path,
    parent: Option<&Map<String, Value>>,
    errors: &mut Vec<Value>,
) {
    let mut all = Vec::new();
    // The sub-rules are not given the label.
    let path = &path.labelled(None);
    for sub in subs {
        let (mut tried, mut found) = (slot.clone(), Vec::new());
        check(sub, &mut tried, path, parent, &mut found);
        if found.is_empty() {
            *slot = tried;
            return;
        }
        all.extend(found);
    }
    errors.extend(
        all.into_iter()
            .take(MAX_ERRORS.saturating_sub(errors.len())),
    );
}

// The values `qs.parse` builds and merges: JS arrays (sparse ones too) and objects, with the marks
// qs 6.17 keeps beside them. Ported from qs lib/utils.js (`merge`, `combine`, `compact`).

mod merge;

use std::collections::{BTreeMap, HashMap};

use moleculer_rs_core::{Map, Value};

pub(crate) use merge::merge;

#[derive(Clone, Debug)]
pub(crate) enum J {
    Str(String),
    Arr(Arr),
    Obj(Obj),
}

impl Default for J {
    fn default() -> Self {
        Self::Str(String::new())
    }
}

/// A JS array; a hole is an index with no entry.
#[derive(Clone, Debug, Default)]
pub(crate) struct Arr {
    pub(super) items: BTreeMap<usize, J>,
    pub(super) len: usize,
    pub(super) conflict: Option<i64>,
}

/// A JS object. `overflow` is set for an array that went past `arrayLimit` and became an object.
#[derive(Clone, Debug, Default)]
pub(crate) struct Obj {
    pub(super) order: Vec<String>,
    pub(super) map: HashMap<String, J>,
    pub(crate) overflow: Option<i64>,
    pub(super) named: bool,
    pub(super) conflict: Option<i64>,
}

impl Arr {
    pub(crate) fn dense(values: impl IntoIterator<Item = J>) -> Self {
        let mut arr = Self::default();
        values.into_iter().for_each(|v| arr.push(v));
        arr
    }

    pub(crate) fn set(&mut self, at: usize, value: J) {
        self.items.insert(at, value);
        self.len = self.len.max(at.saturating_add(1));
    }

    pub(super) fn push(&mut self, value: J) {
        self.set(self.len, value);
    }

    pub(super) fn values(self) -> Vec<J> {
        self.items.into_values().collect()
    }
}

impl Obj {
    pub(crate) fn one(key: &str, value: J) -> Self {
        let mut obj = Self::default();
        obj.set(key, value);
        obj
    }

    pub(crate) fn has(&self, key: &str) -> bool {
        self.map.contains_key(key)
    }

    /// Sets a key; an old one keeps its place.
    pub(crate) fn set(&mut self, key: &str, value: J) {
        if self.map.insert(key.to_owned(), value).is_none() {
            self.order.push(key.to_owned());
        }
    }

    pub(crate) fn get_mut(&mut self, key: &str) -> Option<&mut J> {
        self.map.get_mut(key)
    }

    /// The entries as `Object.keys` lists them: integer keys by value, then the others.
    pub(crate) fn entries(mut self) -> Vec<(String, J)> {
        let mut keys = std::mem::take(&mut self.order);
        keys.sort_by_key(|k| array_index(k).map_or((1, 0), |i| (0, i)));
        keys.into_iter()
            .filter_map(|k| self.map.remove(&k).map(|v| (k, v)))
            .collect()
    }
}

/// A key `Object.keys` puts first: a canonical index below 2^32 - 1.
fn array_index(key: &str) -> Option<u64> {
    index_key(key).filter(|&i| i < u64::from(u32::MAX))
}

/// `String(parseInt(key)) === key`: digits with no leading zero.
pub(crate) fn index_key(key: &str) -> Option<u64> {
    let digits = !key.is_empty() && key.bytes().all(|b| b.is_ascii_digit());
    (digits && (key == "0" || !key.starts_with('0')))
        .then(|| key.parse().ok())
        .flatten()
}

pub(crate) fn is_overflow(v: &J) -> bool {
    matches!(v, J::Obj(o) if o.overflow.is_some())
}

pub(super) fn is_conflict(v: &J) -> bool {
    match v {
        J::Arr(a) => a.conflict.is_some(),
        J::Obj(o) => o.conflict.is_some(),
        J::Str(_) => false,
    }
}

pub(super) fn is_object(v: &J) -> bool {
    !matches!(v, J::Str(_))
}

/// `arrayToObject`: the elements by index, holes left out.
pub(super) fn array_to_object(arr: Arr) -> Obj {
    let mut obj = Obj::default();
    arr.items
        .into_iter()
        .for_each(|(i, v)| obj.set(&i.to_string(), v));
    obj
}

pub(super) fn overflowed(arr: Arr) -> J {
    let max = arr.len as i64 - 1;
    let mut obj = array_to_object(arr);
    obj.overflow = Some(max);
    J::Obj(obj)
}

/// The elements of a value that `concat` spreads: an array's, or the value itself.
pub(super) fn spread(v: J) -> Vec<J> {
    match v {
        J::Arr(a) => a.values(),
        other => vec![other],
    }
}

/// An overflow object's entries put at `offset + index` of `target`.
fn append_overflow(mut target: Obj, offset: i64, source: Obj) -> J {
    let max = source.overflow.unwrap_or(0);
    for (key, value) in source.entries() {
        let at = key
            .parse::<i64>()
            .map_or("NaN".to_owned(), |i| offset.saturating_add(i).to_string());
        target.set(&at, value);
    }
    target.overflow = Some(offset.saturating_add(max));
    J::Obj(target)
}

/// `utils.combine`: the two values as one list, an object by index past `limit`.
pub(crate) fn combine(a: J, b: J, limit: usize) -> J {
    match (a, b) {
        (J::Obj(obj), b) if obj.overflow.is_some() => match b {
            J::Obj(source) if source.overflow.is_some() => {
                let offset = obj_max(&obj).saturating_add(1);
                append_overflow(obj, offset, source)
            }
            other => push_values(obj, spread(other)),
        },
        (a, J::Obj(source)) if source.overflow.is_some() => {
            let head = spread(a);
            let offset = head.len() as i64;
            append_overflow(array_to_object(Arr::dense(head)), offset, source)
        }
        (a, b) => list(a, b, limit),
    }
}

/// An index key as `i64`; a key too large for it is the largest one. Keys come from the URL, so
/// index arithmetic saturates instead of overflowing.
pub(crate) fn to_i64(index: u64) -> i64 {
    i64::try_from(index).unwrap_or(i64::MAX)
}

pub(super) fn obj_max(obj: &Obj) -> i64 {
    obj.overflow.unwrap_or(-1)
}

/// Values appended to an overflow object after its highest index.
fn push_values(mut obj: Obj, values: Vec<J>) -> J {
    let mut next = obj_max(&obj);
    for value in values {
        next = next.saturating_add(1);
        obj.set(&next.to_string(), value);
    }
    obj.overflow = Some(next);
    J::Obj(obj)
}

/// `[].concat(a, b)`, or an overflow object when it is longer than `limit`.
fn list(a: J, b: J, limit: usize) -> J {
    let mut result = Arr::dense(spread(a));
    spread(b).into_iter().for_each(|v| result.push(v));
    if result.len > limit {
        return overflowed(result);
    }
    J::Arr(result)
}

/// `utils.compact`, then the result as a JSON value: the holes of arrays are gone.
pub(crate) fn into_value(v: J) -> Value {
    match v {
        J::Str(s) => Value::String(s),
        J::Arr(a) => Value::Array(a.items.into_values().map(into_value).collect()),
        J::Obj(o) => Value::Object(
            o.entries()
                .into_iter()
                .map(|(k, v)| (k, into_value(v)))
                .collect::<Map<String, Value>>(),
        ),
    }
}

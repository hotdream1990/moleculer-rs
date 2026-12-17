// Ported from the `qs` parser (query strings and urlencoded bodies), keeping its defaults.

use moleculer_rs_core::{Map, Value};
use percent_encoding::percent_decode_str;

const PROTOTYPE_KEYS: [&str; 7] = [
    "__proto__",
    "constructor",
    "hasOwnProperty",
    "isPrototypeOf",
    "propertyIsEnumerable",
    "toString",
    "valueOf",
];

/// `decodeURIComponent` with `+` as space; the raw text when it is malformed, as `qs` does.
pub(crate) fn decode(s: &str) -> String {
    let s = s.replace('+', " ");
    if !s.contains('%') {
        return s;
    }
    let b = s.as_bytes();
    let valid = b.iter().enumerate().all(|(i, &c)| {
        c != b'%'
            || (b.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
                && b.get(i + 2).is_some_and(u8::is_ascii_hexdigit))
    });
    match valid.then(|| percent_decode_str(&s).decode_utf8()) {
        Some(Ok(out)) => out.into_owned(),
        _ => s,
    }
}

/// `decodeURIComponent` that fails on malformed input (route params).
pub(crate) fn decode_strict(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let ok = b.iter().enumerate().all(|(i, &c)| {
        c != b'%'
            || (b.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
                && b.get(i + 2).is_some_and(u8::is_ascii_hexdigit))
    });
    if !ok {
        return None;
    }
    percent_decode_str(s)
        .decode_utf8()
        .ok()
        .map(|c| c.into_owned())
}

/// The `qs.parse` options of the query string (moleculer-web's `qsOptions`), with `qs` defaults.
#[derive(Debug, Clone)]
pub struct QsOptions {
    /// Read `a.b=c` as `a[b]=c`. Default: false.
    pub allow_dots: bool,
    /// How deep `a[b][c]` nests; deeper brackets stay in the key. Default: 5.
    pub depth: usize,
    /// Largest array index (and number of repeated or comma separated values) that makes an
    /// array; more makes an object keyed by index. Default: 20.
    pub array_limit: usize,
    /// Split `a=b,c` into an array. Default: false.
    pub comma: bool,
    /// Most parameters read; the others are dropped. Default: 1000.
    pub parameter_limit: usize,
}

impl Default for QsOptions {
    fn default() -> Self {
        Self {
            allow_dots: false,
            depth: 5,
            array_limit: 20,
            comma: false,
            parameter_limit: 1000,
        }
    }
}

/// Query string parsing: arrays and duplicates combined, like `qs.parse`.
pub(crate) fn parse_query(input: &str, opts: &QsOptions) -> Map<String, Value> {
    parse(input, opts, false).unwrap_or_default()
}

/// Number of `&` separated parameters, for the body parser's limit.
pub(crate) fn param_count(input: &str) -> usize {
    input.matches('&').count() + 1
}

/// `qs.parse`; `strict` fails when a key goes deeper than `opts.depth`.
pub(crate) fn parse(input: &str, opts: &QsOptions, strict: bool) -> Result<Map<String, Value>, ()> {
    let cleaned = input
        .replace("%5B", "[")
        .replace("%5b", "[")
        .replace("%5D", "]")
        .replace("%5d", "]");
    let mut flat: Vec<(String, Value)> = Vec::new();
    for part in cleaned.split('&').take(opts.parameter_limit) {
        let eq = part.find('=');
        let pos = match (part.find("]="), eq) {
            (Some(b), Some(e)) if b + 1 != e && part[..b].contains('[') => Some(b + 1),
            _ => eq,
        };
        let key_raw = pos.map_or(part, |p| &part[..p]);
        let key = decode(key_raw);
        if key.is_empty() {
            continue;
        }
        let mut val = match pos.map(|p| &part[p + 1..]) {
            // The raw value is split before it is decoded, so `%2C` stays in the text.
            Some(text) if opts.comma && text.contains(',') => {
                Value::Array(text.split(',').map(|t| Value::String(decode(t))).collect())
            }
            Some(text) => Value::String(decode(text)),
            None => Value::String(String::new()),
        };
        if key_raw.len() > 1 && key_raw.ends_with("[]") {
            val = Value::Array(vec![val]);
        }
        if opts.comma {
            val = overflowed(val, opts.array_limit);
        }
        match flat.iter_mut().find(|(k, _)| *k == key) {
            Some((_, old)) => combine(old, val, opts.array_limit),
            None => flat.push((key, val)),
        }
    }
    let mut out = Value::Object(Map::new());
    for (key, val) in flat {
        let key = match opts.allow_dots {
            true => dots_to_brackets(&key),
            false => key,
        };
        let Some(chain) = segments(&key, opts.depth, strict)? else {
            continue;
        };
        merge(&mut out, build(&chain, val, opts.array_limit));
    }
    compact(&mut out);
    Ok(match out {
        Value::Object(map) => map,
        _ => Map::new(),
    })
}

/// Adds the value of a repeated key; past `limit` values the array becomes an object by index.
fn combine(old: &mut Value, val: Value, limit: usize) {
    let items = match val {
        Value::Array(a) => a,
        v => vec![v],
    };
    match old {
        Value::Array(a) => a.extend(items),
        // Only a list that went over the limit is an object here.
        Value::Object(map) => {
            for item in items {
                map.insert(map.len().to_string(), item);
            }
        }
        _ => {
            let first = std::mem::take(old);
            *old = Value::Array(std::iter::once(first).chain(items).collect());
        }
    }
    *old = overflowed(std::mem::take(old), limit);
}

/// A list longer than `limit` as an object keyed by index, as `qs` does; other values stay.
fn overflowed(val: Value, limit: usize) -> Value {
    match val {
        Value::Array(items) if items.len() > limit => Value::Object(
            items
                .into_iter()
                .enumerate()
                .map(|(i, v)| (i.to_string(), v))
                .collect(),
        ),
        v => v,
    }
}

/// `a.b.c` as `a[b][c]` outside of brackets, for `allow_dots`.
fn dots_to_brackets(key: &str) -> String {
    let chars: Vec<char> = key.chars().collect();
    let (mut out, mut depth, mut i) = (String::new(), 0, 0);
    while i < chars.len() {
        match chars[i] {
            '[' => {
                depth += 1;
                out.push('[');
            }
            ']' => {
                depth = usize::saturating_sub(depth, 1);
                out.push(']');
            }
            '.' if depth == 0 && chars.get(i + 1).is_some_and(|c| !matches!(c, '.' | '[')) => {
                let end = (i + 1..chars.len())
                    .find(|&j| matches!(chars[j], '.' | '['))
                    .unwrap_or(chars.len());
                out.push('[');
                out.extend(&chars[i + 1..end]);
                out.push(']');
                i = end;
                continue;
            }
            c => out.push(c),
        }
        i += 1;
    }
    out
}

/// Splits `a[b][c]` into `a`, `[b]`, `[c]`; `None` skips the key.
fn segments(key: &str, depth: usize, strict: bool) -> Result<Option<Vec<String>>, ()> {
    if depth == 0 {
        let bare = key
            .strip_prefix('[')
            .and_then(|k| k.strip_suffix(']'))
            .unwrap_or(key);
        return Ok((!PROTOTYPE_KEYS.contains(&bare)).then(|| vec![key.to_owned()]));
    }
    let mut out = Vec::new();
    let first = key.find('[');
    let parent = first.map_or(key, |f| &key[..f]);
    if !parent.is_empty() {
        if PROTOTYPE_KEYS.contains(&parent) {
            return Ok(None);
        }
        out.push(parent.to_owned());
    }
    let mut open = first;
    let mut collected = 0;
    while let Some(o) = open.filter(|_| collected < depth) {
        let mut level = 1;
        let mut close = None;
        for (i, c) in key[o + 1..].char_indices() {
            match c {
                '[' => level += 1,
                ']' => level -= 1,
                _ => {}
            }
            if level == 0 {
                close = Some(o + 1 + i);
                break;
            }
        }
        let Some(close) = close else {
            out.push(format!("[{}]", &key[o..]));
            return Ok(Some(out));
        };
        if PROTOTYPE_KEYS.contains(&&key[o + 1..close]) {
            return Ok(None);
        }
        out.push(key[o..=close].to_owned());
        collected += 1;
        open = key[close + 1..].find('[').map(|i| close + 1 + i);
    }
    if let Some(o) = open {
        if strict {
            return Err(());
        }
        out.push(format!("[{}]", &key[o..]));
    }
    Ok(Some(out))
}

fn build(chain: &[String], mut leaf: Value, array_limit: usize) -> Value {
    for root in chain.iter().rev() {
        leaf = if root == "[]" {
            match leaf {
                Value::Array(a) => Value::Array(a),
                // A list that went over the limit stays the object it became.
                obj @ Value::Object(_) => obj,
                v => Value::Array(vec![v]),
            }
        } else {
            let clean = root
                .strip_prefix('[')
                .and_then(|k| k.strip_suffix(']'))
                .unwrap_or(root);
            let index = clean
                .parse::<usize>()
                .ok()
                .filter(|i| i.to_string() == clean && clean != root);
            // `null` marks the holes of a sparse array (qs values are never null), so items
            // keep their index until `compact`.
            match index {
                Some(i) if i < array_limit => {
                    let mut items = vec![Value::Null; i];
                    items.push(leaf);
                    Value::Array(items)
                }
                _ => Value::Object(Map::from_iter([(clean.to_owned(), leaf)])),
            }
        };
    }
    leaf
}

/// `qs` utils.compact: drops the holes of sparse arrays, keeping index order.
fn compact(value: &mut Value) {
    match value {
        Value::Array(items) => {
            items.retain(|v| !v.is_null());
            items.iter_mut().for_each(compact);
        }
        Value::Object(map) => map.values_mut().for_each(compact),
        _ => {}
    }
}

/// `qs` utils.merge: objects merge by key, arrays by index, scalars become arrays.
fn merge(target: &mut Value, source: Value) {
    match (&mut *target, source) {
        (Value::Object(t), Value::Object(s)) => {
            for (k, v) in s {
                match t.get_mut(&k) {
                    Some(existing) => merge(existing, v),
                    None => {
                        t.insert(k, v);
                    }
                }
            }
        }
        (Value::Array(t), Value::Array(s)) => {
            // As qs: holes of the source are skipped, an index past the end is set there.
            for (i, item) in s.into_iter().enumerate().filter(|(_, v)| !v.is_null()) {
                match t.get_mut(i) {
                    Some(old) if old.is_null() => *old = item,
                    Some(old) if old.is_object() && item.is_object() => merge(old, item),
                    Some(_) => t.push(item),
                    None => {
                        t.resize(i, Value::Null);
                        t.push(item);
                    }
                }
            }
        }
        (Value::Array(t), s @ Value::Object(_)) => {
            let mut obj = Value::Object(
                t.drain(..)
                    .enumerate()
                    .filter(|(_, v)| !v.is_null())
                    .map(|(i, v)| (i.to_string(), v))
                    .collect(),
            );
            merge(&mut obj, s);
            *target = obj;
        }
        (Value::Array(t), s) => t.push(s),
        (Value::Object(t), Value::String(s)) => {
            t.insert(s, Value::Bool(true));
        }
        (t, s) => {
            let first = std::mem::take(t);
            *t = match s {
                Value::Array(mut a) => {
                    a.insert(0, first);
                    Value::Array(a)
                }
                s => Value::Array(vec![first, s]),
            };
        }
    }
}

// Ported from qs 6.17 lib/parse.js (query strings and urlencoded bodies), keeping its defaults.
// The merging of the pieces is in `qs.rs`.

use moleculer_rs_core::{Map, Value};
use percent_encoding::percent_decode_str;

use crate::qs::{Arr, J, Obj, combine, index_key, into_value, is_overflow, merge, to_i64};

/// The names of `Object.prototype`, which qs does not take as keys unless `allowPrototypes`.
const PROTOTYPE_KEYS: [&str; 12] = [
    "__proto__",
    "__defineGetter__",
    "__defineSetter__",
    "__lookupGetter__",
    "__lookupSetter__",
    "constructor",
    "hasOwnProperty",
    "isPrototypeOf",
    "propertyIsEnumerable",
    "toLocaleString",
    "toString",
    "valueOf",
];

fn well_formed(s: &str) -> bool {
    let b = s.as_bytes();
    b.iter().enumerate().all(|(i, &c)| {
        c != b'%'
            || (b.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
                && b.get(i + 2).is_some_and(u8::is_ascii_hexdigit))
    })
}

/// `decodeURIComponent` with `+` as space; the raw text when it is malformed, as `qs` does.
/// `latin1` reads each `%XX` as one character of ISO-8859-1.
pub(crate) fn decode(s: &str, latin1: bool) -> String {
    let s = s.replace('+', " ");
    if !s.contains('%') {
        return s;
    }
    if latin1 {
        return unescape(&s);
    }
    match well_formed(&s).then(|| percent_decode_str(&s).decode_utf8()) {
        Some(Ok(out)) => out.into_owned(),
        _ => s,
    }
}

/// JS `unescape` of the `%XX` escapes.
fn unescape(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut at = 0;
    while at < s.len() {
        let hex = |i: usize| b.get(i).and_then(|&c| char::from(c).to_digit(16));
        match (b[at], hex(at + 1), hex(at + 2)) {
            (b'%', Some(hi), Some(lo)) => {
                out.push(char::from((hi * 16 + lo) as u8));
                at += 3;
            }
            _ => {
                let c = s[at..].chars().next().unwrap_or_default();
                out.push(c);
                at += c.len_utf8();
            }
        }
    }
    out
}

/// `decodeURIComponent` that fails on malformed input (route params).
pub(crate) fn decode_strict(s: &str) -> Option<String> {
    if !well_formed(s) {
        return None;
    }
    percent_decode_str(s)
        .decode_utf8()
        .ok()
        .map(|c| c.into_owned())
}

/// The `qs.parse` options of the query string (moleculer-web's `qsOptions`), with `qs` defaults.
///
/// Build it with `QsOptions::default()` and the setters; the type is `#[non_exhaustive]`.
#[derive(Debug, Clone)]
#[non_exhaustive]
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

impl QsOptions {
    /// Sets whether `a.b=c` is read as `a[b]=c`. Default: false.
    #[must_use]
    pub fn allow_dots(mut self, on: bool) -> Self {
        self.allow_dots = on;
        self
    }

    /// Sets how deep `a[b][c]` nests; deeper brackets stay in the key. Default: 5.
    #[must_use]
    pub fn depth(mut self, depth: usize) -> Self {
        self.depth = depth;
        self
    }

    /// Sets the largest array index (and number of repeated or comma separated values) that
    /// makes an array; more makes an object keyed by index. Default: 20.
    #[must_use]
    pub fn array_limit(mut self, limit: usize) -> Self {
        self.array_limit = limit;
        self
    }

    /// Sets whether `a=b,c` is split into an array. Default: false.
    #[must_use]
    pub fn comma(mut self, on: bool) -> Self {
        self.comma = on;
        self
    }

    /// Sets the most parameters read; the others are dropped. Default: 1000.
    #[must_use]
    pub fn parameter_limit(mut self, limit: usize) -> Self {
        self.parameter_limit = limit;
        self
    }
}

/// What the callers of `qs.parse` set besides `QsOptions`: body-parser sets all three.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Mode {
    /// Keys such as `constructor` are read as any other.
    pub allow_prototypes: bool,
    /// A key nested deeper than `depth` fails the parse.
    pub strict_depth: bool,
    /// Read `%XX` as ISO-8859-1.
    pub latin1: bool,
}

/// Query string parsing: arrays and duplicates combined, like `qs.parse`.
pub(crate) fn parse_query(input: &str, opts: &QsOptions) -> Map<String, Value> {
    parse(input, opts, Mode::default()).unwrap_or_default()
}

/// Number of `&` separated parameters, for the body parser's limit.
pub(crate) fn param_count(input: &str) -> usize {
    input.matches('&').count() + 1
}

/// `qs.parse`; fails when `mode.strict_depth` and a key goes deeper than `opts.depth`.
pub(crate) fn parse(input: &str, opts: &QsOptions, mode: Mode) -> Result<Map<String, Value>, ()> {
    let temp = parse_values(input, opts, mode);
    let mut out = J::Obj(Obj::default());
    for (key, val) in temp.entries() {
        if flat_key(&key, opts, mode) {
            let J::Obj(root) = &mut out else { continue };
            match root.get_mut(&key) {
                Some(old) => merge(old, val, opts.array_limit),
                None => root.set(&key, val),
            }
        } else if !key.is_empty()
            && let Some(chain) = segments(&key, opts, mode)?
        {
            merge(&mut out, parse_object(&chain, val, opts), opts.array_limit);
        }
    }
    Ok(match into_value(out) {
        Value::Object(map) => map,
        _ => Map::new(),
    })
}

/// A key stored as it is at the top level, with no brackets to split.
fn flat_key(key: &str, opts: &QsOptions, mode: Mode) -> bool {
    !key.is_empty()
        && key != "__proto__"
        && !key.contains('[')
        && !(opts.allow_dots && key.contains('.'))
        && (mode.allow_prototypes || !PROTOTYPE_KEYS.contains(&key))
}

/// The `key=value` pairs, repeated keys combined.
fn parse_values(input: &str, opts: &QsOptions, mode: Mode) -> Obj {
    let cleaned = input
        .replace("%5B", "[")
        .replace("%5b", "[")
        .replace("%5D", "]")
        .replace("%5d", "]");
    let raw: Vec<&str> = input.split('&').take(opts.parameter_limit).collect();
    let mut temp = Obj::default();
    for (i, part) in cleaned.split('&').take(opts.parameter_limit).enumerate() {
        let equals = part.find('=');
        let bracket = part.find("]=");
        // `]=` ends a key that holds `=` (`a[>=]=23`); one that only came from `%5D=` does not.
        let pos = match (bracket, equals) {
            (Some(b), Some(e))
                if b + 1 != e
                    && (part[..e].contains('[')
                        || raw.get(i).is_some_and(|r| r.contains("]="))) =>
            {
                Some(b + 1)
            }
            (_, e) => e,
        };
        let key_end = pos.unwrap_or(part.len());
        let empty_brackets = key_end > 1 && part[..key_end].ends_with("[]");
        let key = decode(&part[..key_end], mode.latin1);
        let mut val = match pos {
            None => J::Str(String::new()),
            Some(p) => {
                let text = &part[p + 1..];
                match opts.comma && text.contains(',') {
                    true => J::Arr(Arr::dense(
                        text.split(',').map(|t| J::Str(decode(t, mode.latin1))),
                    )),
                    false => J::Str(decode(text, mode.latin1)),
                }
            }
        };
        if empty_brackets && matches!(val, J::Arr(_)) {
            val = J::Arr(Arr::dense([val]));
        }
        if opts.comma && matches!(&val, J::Arr(_)) {
            val = combine(J::Arr(Arr::default()), val, opts.array_limit);
        }
        match temp.get_mut(&key) {
            Some(old) => {
                let first = std::mem::take(old);
                *old = combine(first, val, opts.array_limit);
            }
            None => temp.set(&key, val),
        }
    }
    temp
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

fn strip_brackets(key: &str) -> &str {
    key.strip_prefix('[')
        .and_then(|k| k.strip_suffix(']'))
        .unwrap_or(key)
}

/// Splits `a[b][c]` into `a`, `[b]`, `[c]`; `None` skips the key.
fn segments(key: &str, opts: &QsOptions, mode: Mode) -> Result<Option<Vec<String>>, ()> {
    let key = match opts.allow_dots {
        true => dots_to_brackets(key),
        false => key.to_owned(),
    };
    let guarded = |name: &str| !mode.allow_prototypes && PROTOTYPE_KEYS.contains(&name);
    if opts.depth == 0 {
        return Ok((!guarded(strip_brackets(&key))).then(|| vec![key]));
    }
    let mut out = Vec::new();
    let first = key.find('[');
    let parent = first.map_or(key.as_str(), |f| &key[..f]);
    if !parent.is_empty() {
        if guarded(parent) {
            return Ok(None);
        }
        out.push(parent.to_owned());
    }
    let mut open = first;
    let mut collected = 0;
    while let Some(o) = open.filter(|_| collected < opts.depth) {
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
        if guarded(&key[o + 1..close]) {
            return Ok(None);
        }
        out.push(key[o..=close].to_owned());
        collected += 1;
        open = key[close + 1..].find('[').map(|i| close + 1 + i);
    }
    if let Some(o) = open {
        if mode.strict_depth {
            return Err(());
        }
        out.push(format!("[{}]", &key[o..]));
    }
    Ok(Some(out))
}

/// Builds the value of one key: `a[b][]` and `1` make `{ a: { b: ["1"] } }`.
fn parse_object(chain: &[String], val: J, opts: &QsOptions) -> J {
    let mut leaf = val;
    for root in chain.iter().rev() {
        leaf = if root == "[]" {
            match is_overflow(&leaf) {
                true => leaf,
                false => match matches!(leaf, J::Str(_)) && opts.array_limit >= 1 {
                    true => J::Arr(Arr::dense([leaf])),
                    false => combine(J::Arr(Arr::default()), leaf, opts.array_limit),
                },
            }
        } else {
            let clean = strip_brackets(root);
            let index = index_key(clean).filter(|_| clean != root);
            match index {
                Some(i) if (i as usize) < opts.array_limit => {
                    let mut arr = Arr::default();
                    arr.set(i as usize, leaf);
                    J::Arr(arr)
                }
                Some(i) => {
                    let mut obj = Obj::one(clean, leaf);
                    obj.overflow = Some(to_i64(i));
                    J::Obj(obj)
                }
                None if clean != "__proto__" => J::Obj(Obj::one(clean, leaf)),
                None => J::Obj(Obj::default()),
            }
        };
    }
    leaf
}

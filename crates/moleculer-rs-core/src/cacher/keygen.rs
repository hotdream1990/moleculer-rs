// Ported from moleculerjs/moleculer src/cachers/base.js (defaultKeygen)

use std::sync::Arc;

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::CacheOptions;
use crate::Context;

const HASH_LEN: usize = 44;

/// Custom cache key generator: gets the action name, its cache options and the call context.
#[derive(Clone)]
pub struct Keygen(Arc<KeygenFn>);

type KeygenFn = dyn Fn(&str, &CacheOptions, &Context) -> String + Send + Sync;

impl Keygen {
    /// Wraps a key generator. Its result is used as is, without prefix or hashing.
    pub fn new(
        f: impl Fn(&str, &CacheOptions, &Context) -> String + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(f))
    }

    pub(crate) fn call(&self, action: &str, opts: &CacheOptions, ctx: &Context) -> String {
        (self.0)(action, opts, ctx)
    }
}

impl std::fmt::Debug for Keygen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Keygen")
    }
}

impl PartialEq for Keygen {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Builds the cache key of a call, exactly as Moleculer does. Without `keys`, the key holds
/// the whole params: it matches JS only if their object keys are sorted, or with the
/// `preserve-order` feature.
pub(crate) fn cache_key(
    action: &str,
    opts: &CacheOptions,
    ctx: &Context,
    max_len: Option<usize>,
) -> String {
    let prefix = format!("{action}:");
    let value_of = |key: &str| match key.strip_prefix('#') {
        Some(path) => lookup(&ctx.meta.get(path.split(['.', '[']).next()?)?, path, true),
        None if key.starts_with('@') => {
            let path = &key[1..];
            // `_.get(headers, path)`: an exact key wins, else the path is walked
            ctx.header(path)
                .or_else(|| lookup(&ctx.header(path.split(['.', '[']).next()?)?, path, true))
        }
        None => lookup(&ctx.params, key, false),
    };
    let hash = |key: String| hashed(key, max_len);
    match opts.keys.as_deref() {
        None => {
            let params = if ctx.params.is_null() {
                String::new()
            } else {
                generate(Some(&ctx.params))
            };
            prefix + &hash(params)
        }
        Some([]) => action.to_string(),
        Some([key]) => prefix + &hash(generate(value_of(key).as_ref())),
        Some(keys) => {
            let joined = keys
                .iter()
                .map(|key| {
                    let val = value_of(key);
                    let part = generate(val.as_ref());
                    match val {
                        Some(Value::Object(_) | Value::Array(_)) => hash(part),
                        _ => part,
                    }
                })
                .collect::<Vec<_>>()
                .join("|");
            prefix + &hash(joined)
        }
    }
}

/// `_.get`: an exact top-level key wins, else the path is walked (`a.b[0]`).
/// With `meta`, the first path segment was already resolved by the caller.
fn lookup(root: &Value, path: &str, meta: bool) -> Option<Value> {
    if !meta && let Some(v) = root.as_object().and_then(|o| o.get(path)) {
        return Some(v.clone());
    }
    let path = path.replace('[', ".").replace(']', "");
    let mut segments = path.split('.');
    if meta {
        segments.next();
    }
    let mut cur = root;
    for seg in segments {
        cur = match cur {
            Value::Object(o) => o.get(seg)?,
            Value::Array(a) => a.get(seg.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur.clone())
}

/// `_generateKeyFromObject`; `None` is JS `undefined`.
fn generate(val: Option<&Value>) -> String {
    match val {
        None => "undefined".into(),
        Some(Value::Null) => "null".into(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(Value::Number(n)) => match n.as_f64() {
            Some(f) if n.is_f64() => js_number(f),
            _ => n.to_string(),
        },
        Some(Value::String(s)) => format!("\"{s}\""),
        Some(Value::Array(a)) => {
            let items: Vec<_> = a.iter().map(|v| generate(Some(v))).collect();
            format!("[{}]", items.join("|"))
        }
        Some(Value::Object(o)) => {
            let items: Vec<_> = o
                .iter()
                .map(|(k, v)| format!("{k}|{}", generate(Some(v))))
                .collect();
            items.join("|")
        }
    }
}

/// JS `Number.prototype.toString` for finite values.
fn js_number(f: f64) -> String {
    if f == 0.0 {
        return "0".into();
    }
    let abs = f.abs();
    if (1e-6..1e21).contains(&abs) {
        return if f.fract() == 0.0 {
            format!("{f:.0}")
        } else {
            f.to_string()
        };
    }
    let s = format!("{f:e}");
    if s.contains("e-") {
        s
    } else {
        s.replace('e', "e+")
    }
}

/// `_hashedKey`: long keys are cut and ended with a base64 SHA-256 hash.
fn hashed(key: String, max_len: Option<usize>) -> String {
    let Some(max) = max_len.filter(|m| *m >= HASH_LEN) else {
        return key;
    };
    if key.encode_utf16().count() <= max {
        return key;
    }
    let hash = STANDARD.encode(Sha256::digest(key.as_bytes()));
    let mut room = max - HASH_LEN;
    let mut out = String::new();
    for c in key.chars() {
        if c.len_utf16() > room {
            break;
        }
        room -= c.len_utf16();
        out.push(c);
    }
    out + &hash
}

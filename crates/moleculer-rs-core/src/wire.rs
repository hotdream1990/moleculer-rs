//! Decoding of payload values. MessagePack `bin` (a Node.js `Buffer`) has no JSON form, so it
//! becomes the shape `Buffer.toJSON()` gives: `{ "type": "Buffer", "data": [...] }`.

use std::{
    fmt,
    sync::{Arc, OnceLock},
};

use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, SeqAccess, Unexpected, Visitor},
};
use serde_json::{Map, Number, Value, json};

/// `Arc<str>` built straight from the input. serde's own impl goes through `String` and
/// `Box<str>`, which allocates and copies twice; this runs for every ID of every packet.
pub(crate) fn arc_str<'de, D: Deserializer<'de>>(d: D) -> Result<Arc<str>, D::Error> {
    d.deserialize_str(ArcStr)
}

/// `ver` of a packet: nodes of one cluster send the same one, so it shares one allocation
/// instead of making one per packet.
pub(crate) fn protocol_ver<'de, D: Deserializer<'de>>(d: D) -> Result<Arc<str>, D::Error> {
    d.deserialize_str(Ver)
}

struct Ver;

impl Visitor<'_> for Ver {
    type Value = Arc<str>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a string")
    }

    fn visit_str<E>(self, v: &str) -> Result<Arc<str>, E> {
        static V4: OnceLock<Arc<str>> = OnceLock::new();
        static V5: OnceLock<Arc<str>> = OnceLock::new();
        match v {
            "5" => Ok(V5.get_or_init(|| v.into()).clone()),
            "4" => Ok(V4.get_or_init(|| v.into()).clone()),
            _ => Ok(Arc::from(v)),
        }
    }

    fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Arc<str>, E> {
        let s =
            std::str::from_utf8(v).map_err(|_| E::invalid_value(Unexpected::Bytes(v), &self))?;
        self.visit_str(s)
    }
}

/// [`arc_str`] for optional fields: `null` is `None`.
pub(crate) fn opt_arc_str<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Arc<str>>, D::Error> {
    d.deserialize_option(OptArcStr)
}

struct ArcStr;

impl Visitor<'_> for ArcStr {
    type Value = Arc<str>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a string")
    }

    fn visit_str<E>(self, v: &str) -> Result<Arc<str>, E> {
        Ok(Arc::from(v))
    }

    // MessagePack may send strings as `bin`, which serde's `String` also accepts.
    fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Arc<str>, E> {
        let s =
            std::str::from_utf8(v).map_err(|_| E::invalid_value(Unexpected::Bytes(v), &self))?;
        Ok(Arc::from(s))
    }
}

struct OptArcStr;

impl<'de> Visitor<'de> for OptArcStr {
    type Value = Option<Arc<str>>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a string or null")
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        arc_str(d).map(Some)
    }
}

/// A flag a JS node may write as any value, which JS reads by truthiness (`!!payload.tracing`):
/// `null` is none.
pub(crate) fn flag<'de, D: Deserializer<'de>>(d: D) -> Result<Option<bool>, D::Error> {
    Ok(match any_value(d)? {
        Value::Null => None,
        Value::Bool(b) => Some(b),
        Value::Number(n) => Some(n.as_f64().is_some_and(|f| f != 0.0)),
        Value::String(s) => Some(!s.is_empty()),
        _ => Some(true),
    })
}

/// [`flag`] where none is `false`.
pub(crate) fn truthy<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    flag(d).map(|f| f.unwrap_or(false))
}

/// An object, or `{}` for null, whose values may hold binary data (a MsgPack `bin` in meta).
pub(crate) fn any_obj<'de, D: Deserializer<'de>>(d: D) -> Result<Map<String, Value>, D::Error> {
    match any_value(d)? {
        Value::Object(map) => Ok(map),
        _ => Ok(Map::new()),
    }
}

/// Like `Value::deserialize`, but accepts binary data.
pub(crate) fn any_value<'de, D: Deserializer<'de>>(d: D) -> Result<Value, D::Error> {
    d.deserialize_any(AnyVisitor)
}

struct Any(Value);

impl<'de> Deserialize<'de> for Any {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        any_value(d).map(Any)
    }
}

struct AnyVisitor;

/// Most items reserved up front for an array, whatever length its sender announces.
const MAX_PREALLOC: usize = 4096;

impl<'de> Visitor<'de> for AnyVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("any value")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(v.into())
    }

    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(v.into())
    }

    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(Number::from_f64(v).map_or(Value::Null, Value::Number))
    }

    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_owned()))
    }

    fn visit_string<E>(self, v: String) -> Result<Value, E> {
        Ok(Value::String(v))
    }

    fn visit_bytes<E>(self, v: &[u8]) -> Result<Value, E> {
        Ok(json!({ "type": "Buffer", "data": v }))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        any_value(d)
    }

    // MessagePack extension, read as `[tag, bytes]`: the timestamp (tag -1) is a JS `Date`, which
    // `toJSON` writes as an ISO string; other extensions have no JSON form.
    fn visit_newtype_struct<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        let Value::Array(parts) = any_value(d)? else {
            return Ok(Value::Null);
        };
        let timestamp = match parts.as_slice() {
            [tag, data] if tag.as_i64() == Some(-1) => data["data"].as_array(),
            _ => None,
        };
        let bytes: Vec<u8> = timestamp
            .map(|a| {
                a.iter()
                    .filter_map(|b| b.as_u64())
                    .map(|b| b as u8)
                    .collect()
            })
            .unwrap_or_default();
        Ok(crate::jsonext::timestamp_iso(&bytes).map_or(Value::Null, Value::String))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        // The announced length comes from the sender: do not reserve it all.
        let mut items = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(MAX_PREALLOC));
        while let Some(Any(item)) = seq.next_element()? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut out = Map::new();
        while let Some((key, Any(value))) = map.next_entry::<String, Any>()? {
            out.insert(key, value);
        }
        Ok(Value::Object(out))
    }
}

/// JS's `Number.MAX_SAFE_INTEGER`.
#[cfg(feature = "cbor")]
const SAFE_INTEGER: i64 = 9_007_199_254_740_991;

/// A CBOR value as the JSON the packets are read from. cbor-x writes integers above 32 bits
/// as floats, so integral floats become integers; bytes become `Buffer.toJSON()`, as with
/// MessagePack.
#[cfg(feature = "cbor")]
pub(crate) fn cbor_to_json(value: ciborium::Value) -> Value {
    use ciborium::Value as Cbor;
    match value {
        Cbor::Integer(i) => {
            let n = i128::from(i);
            i64::try_from(n)
                .map(Value::from)
                .or_else(|_| u64::try_from(n).map(Value::from))
                .unwrap_or(Value::Null)
        }
        // Integral floats up to here become integers, so they keep their exact value.
        Cbor::Float(f) if f.fract() == 0.0 && f.abs() <= SAFE_INTEGER as f64 => {
            Value::from(f as i64)
        }
        Cbor::Float(f) => Number::from_f64(f).map_or(Value::Null, Value::Number),
        Cbor::Bytes(bytes) => json!({ "type": "Buffer", "data": bytes }),
        Cbor::Text(text) => Value::String(text),
        Cbor::Bool(b) => Value::Bool(b),
        // A JS `Date`: epoch seconds, as `toJSON` an ISO string.
        Cbor::Tag(1, inner) => {
            let seconds = match *inner {
                Cbor::Integer(i) => Some(i128::from(i) as f64),
                Cbor::Float(f) => Some(f),
                _ => None,
            };
            let iso = seconds.and_then(|s| crate::jsonext::iso_date((s * 1000.0).round()));
            iso.map_or(Value::Null, Value::String)
        }
        Cbor::Tag(_, inner) => cbor_to_json(*inner),
        Cbor::Array(items) => Value::Array(items.into_iter().map(cbor_to_json).collect()),
        Cbor::Map(entries) => Value::Object(
            entries
                .into_iter()
                .filter_map(|(key, value)| {
                    let key = match key {
                        Cbor::Text(text) => text,
                        Cbor::Integer(i) => i128::from(i).to_string(),
                        _ => return None,
                    };
                    Some((key, cbor_to_json(value)))
                })
                .collect(),
        ),
        _ => Value::Null,
    }
}

/// Writes integers beyond 32 bits as floats, as cbor-x does: it reads 64-bit integers as
/// `BigInt`, which Moleculer cannot mix with numbers (PING times, for one). Past 2^53 - 1 a
/// float would change the value, so those stay integers and a JS node reads a `BigInt`.
#[cfg(feature = "cbor")]
pub(crate) fn cbor_for_js(value: ciborium::Value) -> ciborium::Value {
    use ciborium::Value as Cbor;
    match value {
        Cbor::Integer(i) => {
            let n = i128::from(i);
            let small = i32::try_from(n).is_ok() || u32::try_from(n).is_ok();
            match small || n.unsigned_abs() > SAFE_INTEGER as u128 {
                true => Cbor::Integer(i),
                false => Cbor::Float(n as f64),
            }
        }
        Cbor::Tag(tag, inner) => Cbor::Tag(tag, Box::new(cbor_for_js(*inner))),
        Cbor::Array(items) => Cbor::Array(items.into_iter().map(cbor_for_js).collect()),
        Cbor::Map(entries) => Cbor::Map(
            entries
                .into_iter()
                .map(|(key, value)| (key, cbor_for_js(value)))
                .collect(),
        ),
        other => other,
    }
}

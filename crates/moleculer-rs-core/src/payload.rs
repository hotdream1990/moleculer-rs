//! `params` and `data` of a packet: a JSON value, or bytes kept as bytes. A `Value` holds the
//! bytes of a `Buffer` as one number each, many times their size.

use std::fmt;

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, MapAccess, SeqAccess, Visitor},
    ser::SerializeStruct,
};
use serde_json::{Map, Value, json};

use crate::wire::{Any, AnyVisitor, MAX_PREALLOC};

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Payload {
    Json(Value),
    /// A `Buffer`.
    Bytes(Vec<u8>),
}

impl Default for Payload {
    fn default() -> Self {
        Self::Json(Value::Null)
    }
}

impl From<Value> for Payload {
    fn from(value: Value) -> Self {
        Self::Json(value)
    }
}

impl Payload {
    /// The payload as JSON: bytes in the shape `Buffer.toJSON()` gives.
    pub(crate) fn into_json(self) -> Value {
        match self {
            Self::Json(value) => value,
            Self::Bytes(data) => buffer_json(data),
        }
    }
}

/// Bytes as `Buffer.toJSON()` gives them.
fn buffer_json(data: Vec<u8>) -> Value {
    json!({ "type": "Buffer", "data": data })
}

impl Serialize for Payload {
    /// Bytes go as binary data in MessagePack and CBOR, as a `Buffer` of a JS node does.
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Json(value) => value.serialize(s),
            Self::Bytes(data) if s.is_human_readable() => {
                let mut buffer = s.serialize_struct("Buffer", 2)?;
                buffer.serialize_field("type", "Buffer")?;
                buffer.serialize_field("data", data)?;
                buffer.end()
            }
            Self::Bytes(data) => s.serialize_bytes(data),
        }
    }
}

impl<'de> Deserialize<'de> for Payload {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match Read::deserialize(d)? {
            Read::Json(value) => Self::Json(value),
            Read::Bytes(data) => Self::Bytes(data),
            Read::Octets(data) => Self::Json(data.into()),
        })
    }
}

/// A value as it is read, with bytes kept as bytes where a `Buffer` may come of them.
enum Read {
    Json(Value),
    Bytes(Vec<u8>),
    /// An array of nothing but numbers from 0 to 255.
    Octets(Vec<u8>),
}

impl<'de> Deserialize<'de> for Read {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(ReadVisitor)
    }
}

impl Read {
    fn into_json(self) -> Value {
        match self {
            Self::Json(value) => value,
            Self::Bytes(data) => buffer_json(data),
            Self::Octets(data) => data.into(),
        }
    }
}

struct ReadVisitor;

/// Methods that read what [`AnyVisitor`] reads.
macro_rules! forward {
    ($($name:ident($ty:ty);)*) => {$(
        fn $name<E: de::Error>(self, v: $ty) -> Result<Read, E> {
            AnyVisitor.$name(v).map(Read::Json)
        }
    )*};
}

impl<'de> Visitor<'de> for ReadVisitor {
    type Value = Read;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        AnyVisitor.expecting(f)
    }

    forward! {
        visit_bool(bool);
        visit_i64(i64);
        visit_u64(u64);
        visit_f64(f64);
        visit_str(&str);
        visit_string(String);
    }

    fn visit_unit<E>(self) -> Result<Read, E> {
        Ok(Read::Json(Value::Null))
    }

    fn visit_none<E>(self) -> Result<Read, E> {
        Ok(Read::Json(Value::Null))
    }

    fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Read, D::Error> {
        Read::deserialize(d)
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(self, d: D) -> Result<Read, D::Error> {
        AnyVisitor.visit_newtype_struct(d).map(Read::Json)
    }

    fn visit_bytes<E>(self, v: &[u8]) -> Result<Read, E> {
        Ok(Read::Bytes(v.to_vec()))
    }

    fn visit_byte_buf<E>(self, v: Vec<u8>) -> Result<Read, E> {
        Ok(Read::Bytes(v))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Read, A::Error> {
        let mut octets = Vec::new();
        while let Some(Any(item)) = seq.next_element()? {
            if let Some(byte) = item.as_u64().and_then(|n| u8::try_from(n).ok()) {
                octets.push(byte);
                continue;
            }
            // An array of anything else.
            let mut items: Vec<Value> = octets.into_iter().map(Value::from).collect();
            // The announced length comes from the sender: do not reserve it all.
            items.reserve(seq.size_hint().unwrap_or(0).min(MAX_PREALLOC) + 1);
            items.push(item);
            while let Some(Any(item)) = seq.next_element()? {
                items.push(item);
            }
            return Ok(Read::Json(Value::Array(items)));
        }
        Ok(Read::Octets(octets))
    }

    /// `{ "type": "Buffer", "data": [...] }`, its fields in any order, is bytes.
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Read, A::Error> {
        let (mut out, mut octets) = (Map::new(), None);
        while let Some(key) = map.next_key::<String>()? {
            let value = match key == "data" {
                false => map.next_value::<Any>()?.0,
                true => match map.next_value()? {
                    Read::Octets(data) => {
                        octets = Some(data);
                        continue;
                    }
                    other => {
                        octets = None;
                        other.into_json()
                    }
                },
            };
            out.insert(key, value);
        }
        if let Some(data) = octets {
            let buffer = out.get("type").and_then(Value::as_str) == Some("Buffer");
            if buffer && out.len() == 1 {
                return Ok(Read::Bytes(data));
            }
            out.insert("data".into(), data.into());
        }
        Ok(Read::Json(Value::Object(out)))
    }
}

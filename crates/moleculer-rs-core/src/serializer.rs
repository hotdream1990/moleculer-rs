// Ported from moleculerjs/moleculer src/serializers/json.js, msgpack.js and cbor.js

use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;

use crate::{Error, Result};

const PACKET_CAPACITY: usize = 512;
/// Nesting of arrays and maps accepted from a MessagePack packet.
#[cfg(feature = "msgpack")]
const MAX_DEPTH: usize = 128;

/// Wire format of packets. Every node of a cluster must use the same one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Serializer {
    /// JSON, the Moleculer default.
    #[default]
    Json,
    /// Moleculer's `JSONExt`: JSON with JS dates, buffers, maps, sets and big integers. They
    /// are read as plain JSON, as a JS node sends them with `Json`.
    JsonExt,
    /// MessagePack, `serializer: "MsgPack"` (or `"Notepack"`) in Moleculer.
    #[cfg(feature = "msgpack")]
    MsgPack,
    /// CBOR, `serializer: "CBOR"` in Moleculer.
    #[cfg(feature = "cbor")]
    Cbor,
}

impl Serializer {
    /// Encodes any value in this format, e.g. a cached value.
    pub fn encode<T: Serialize>(self, value: &T) -> Result<Vec<u8>> {
        match self {
            // Sized for a typical packet, so it is not grown while writing.
            Self::Json => {
                let mut out = Vec::with_capacity(PACKET_CAPACITY);
                #[cfg(all(
                    feature = "simd-json",
                    any(target_arch = "x86_64", target_arch = "aarch64")
                ))]
                sonic_rs::to_writer(&mut out, value).map_err(|e| Error::server(e.to_string()))?;
                #[cfg(not(all(
                    feature = "simd-json",
                    any(target_arch = "x86_64", target_arch = "aarch64")
                )))]
                serde_json::to_writer(&mut out, value)?;
                Ok(out)
            }
            Self::JsonExt => {
                let value = crate::jsonext::for_js(serde_json::to_value(value)?);
                let mut out = Vec::with_capacity(PACKET_CAPACITY);
                serde_json::to_writer(&mut out, &value)?;
                Ok(out)
            }
            // Named: structs become maps, as msgpack5 expects.
            #[cfg(feature = "msgpack")]
            Self::MsgPack => rmp_serde::to_vec_named(value).map_err(|err| invalid(err.to_string())),
            #[cfg(feature = "cbor")]
            Self::Cbor => {
                let value =
                    ciborium::Value::serialized(value).map_err(|e| invalid(e.to_string()))?;
                let mut out = Vec::with_capacity(PACKET_CAPACITY);
                ciborium::into_writer(&crate::wire::cbor_for_js(value), &mut out)
                    .map_err(|e| invalid(e.to_string()))?;
                Ok(out)
            }
        }
    }

    /// Decodes a value written by [`encode`](Self::encode).
    pub fn decode<T: DeserializeOwned>(self, data: &[u8]) -> Result<T> {
        let mut res = self.decode_once(data);
        // `JSON.stringify` writes a lone surrogate (a cut emoji) as an escape that a Rust
        // string cannot hold; JS reads it back, so only the surrogate is replaced.
        if res.is_err()
            && matches!(self, Self::Json | Self::JsonExt)
            && let Some(fixed) = replace_lone_surrogates(data)
        {
            res = self.decode_once(&fixed);
        }
        res.map_err(invalid)
    }

    fn decode_once<T: DeserializeOwned>(self, data: &[u8]) -> std::result::Result<T, String> {
        match self {
            #[cfg(all(
                feature = "simd-json",
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            Self::Json => sonic_rs::from_slice(data).map_err(|err| err.to_string()),
            #[cfg(not(all(
                feature = "simd-json",
                any(target_arch = "x86_64", target_arch = "aarch64")
            )))]
            Self::Json => serde_json::from_slice(data).map_err(|err| err.to_string()),
            Self::JsonExt => serde_json::from_slice(data)
                .map(crate::jsonext::to_json)
                .and_then(serde_json::from_value)
                .map_err(|err| err.to_string()),
            #[cfg(feature = "msgpack")]
            Self::MsgPack => {
                // rmp-serde allows 1024 levels, which overflows a task's stack with a few
                // KB of nested arrays; JSON (serde_json, sonic-rs) and CBOR stop earlier.
                let mut de = rmp_serde::Deserializer::from_read_ref(data);
                de.set_max_depth(MAX_DEPTH);
                T::deserialize(&mut de).map_err(|err| err.to_string())
            }
            #[cfg(feature = "cbor")]
            Self::Cbor => ciborium::from_reader(data)
                .map_err(|err| err.to_string())
                .and_then(|value| {
                    let json = crate::wire::cbor_to_json(value);
                    serde_json::from_value(json).map_err(|err| err.to_string())
                }),
        }
    }
}

/// `data` with every `\uD800`-`\uDFFF` escape that is not half of a pair written as `\ufffd`;
/// `None` when it has no such escape.
fn replace_lone_surrogates(data: &[u8]) -> Option<Vec<u8>> {
    let hex = |at: usize| {
        let digits = data.get(at..at + 6)?.strip_prefix(b"\\u")?;
        u16::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()
    };
    let (mut out, mut changed, mut i) = (Vec::with_capacity(data.len()), false, 0);
    while i < data.len() {
        let step = match (data[i], hex(i)) {
            (b'\\', Some(0xD800..=0xDBFF)) if matches!(hex(i + 6), Some(0xDC00..=0xDFFF)) => 12,
            (b'\\', Some(0xD800..=0xDFFF)) => {
                out.extend_from_slice(b"\\ufffd");
                (changed, i) = (true, i + 6);
                continue;
            }
            (b'\\', Some(_)) => 6,
            // Any other escape: its second byte may be a backslash, which is not a new escape.
            (b'\\', None) => 2,
            _ => 1,
        };
        out.extend_from_slice(&data[i..(i + step).min(data.len())]);
        i += step;
    }
    changed.then_some(out)
}

/// `InvalidPacketDataError` with the reason in `data` and in the message.
fn invalid(reason: String) -> Error {
    let mut err = Error::invalid_packet_data(Some(json!({ "error": reason })));
    err.message = format!("Invalid packet data: {reason}");
    err
}

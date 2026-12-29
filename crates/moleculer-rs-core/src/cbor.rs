//! CBOR as cbor-x writes and reads it, converted while serde walks the value, so no
//! intermediate `cbor2::Value` tree is built.
//!
//! cbor-x writes integers above 32 bits as floats and reads 64-bit integers as `BigInt`,
//! which Moleculer cannot mix with numbers (PING times, for one). Past 2^53 - 1 a float
//! would change the value, so those stay integers and a JS node reads a `BigInt`.

use std::fmt;

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor},
    ser::{self, Serializer},
};
use serde_json::{Map, Number, Value, json};

/// JS's `Number.MAX_SAFE_INTEGER`.
const SAFE_INTEGER: u64 = 9_007_199_254_740_991;
/// Most items reserved up front for an array, whatever length its sender announces.
const MAX_PREALLOC: usize = 4096;

/// Writes `value` with the integers as cbor-x writes them.
pub(crate) fn write<T: Serialize + ?Sized>(
    value: &T,
    out: &mut Vec<u8>,
) -> Result<(), cbor2::ser::Error> {
    cbor2::to_writer(&Js(value), out)
}

/// Reads a CBOR item as the JSON the packets are read from. Bytes become `Buffer.toJSON()`,
/// as with MessagePack, and a JS `Date` (tag 1) its ISO string.
pub(crate) fn read(data: &[u8]) -> Result<Value, cbor2::de::Error> {
    cbor2::from_reader::<Json, _>(data).map(|json| json.0)
}

struct Js<'a, T: ?Sized>(&'a T);

impl<T: Serialize + ?Sized> Serialize for Js<'_, T> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(ForJs(s))
    }
}

/// A serializer, or one of its compound states, with the integers rewritten.
struct ForJs<S>(S);

macro_rules! forward {
    ($($name:ident($($arg:ident: $ty:ty),*);)*) => {$(
        fn $name(self, $($arg: $ty),*) -> Result<Self::Ok, Self::Error> {
            self.0.$name($($arg),*)
        }
    )*};
}

macro_rules! wrap {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $state:ident;)*) => {$(
        fn $name(self, $($arg: $ty),*) -> Result<Self::$state, Self::Error> {
            self.0.$name($($arg),*).map(ForJs)
        }
    )*};
}

impl<S: Serializer> Serializer for ForJs<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = ForJs<S::SerializeSeq>;
    type SerializeTuple = ForJs<S::SerializeTuple>;
    type SerializeTupleStruct = ForJs<S::SerializeTupleStruct>;
    type SerializeTupleVariant = ForJs<S::SerializeTupleVariant>;
    type SerializeMap = ForJs<S::SerializeMap>;
    type SerializeStruct = ForJs<S::SerializeStruct>;
    type SerializeStructVariant = ForJs<S::SerializeStructVariant>;

    fn serialize_i64(self, v: i64) -> Result<S::Ok, S::Error> {
        let small = i32::try_from(v).is_ok() || u32::try_from(v).is_ok();
        match small || v.unsigned_abs() > SAFE_INTEGER {
            true => self.0.serialize_i64(v),
            false => self.0.serialize_f64(v as f64),
        }
    }

    fn serialize_u64(self, v: u64) -> Result<S::Ok, S::Error> {
        match u32::try_from(v).is_ok() || v > SAFE_INTEGER {
            true => self.0.serialize_u64(v),
            false => self.0.serialize_f64(v as f64),
        }
    }

    fn serialize_i128(self, v: i128) -> Result<S::Ok, S::Error> {
        match i64::try_from(v) {
            Ok(v) => self.serialize_i64(v),
            Err(_) => self.0.serialize_i128(v),
        }
    }

    fn serialize_u128(self, v: u128) -> Result<S::Ok, S::Error> {
        match u64::try_from(v) {
            Ok(v) => self.serialize_u64(v),
            Err(_) => self.0.serialize_u128(v),
        }
    }

    forward! {
        serialize_bool(v: bool);
        serialize_i8(v: i8);
        serialize_i16(v: i16);
        serialize_i32(v: i32);
        serialize_u8(v: u8);
        serialize_u16(v: u16);
        serialize_u32(v: u32);
        serialize_f32(v: f32);
        serialize_f64(v: f64);
        serialize_char(v: char);
        serialize_str(v: &str);
        serialize_bytes(v: &[u8]);
        serialize_none();
        serialize_unit();
        serialize_unit_struct(name: &'static str);
        serialize_unit_variant(name: &'static str, index: u32, variant: &'static str);
    }

    fn serialize_some<T: Serialize + ?Sized>(self, v: &T) -> Result<S::Ok, S::Error> {
        self.0.serialize_some(&Js(v))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        v: &T,
    ) -> Result<S::Ok, S::Error> {
        self.0.serialize_newtype_struct(name, &Js(v))
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        v: &T,
    ) -> Result<S::Ok, S::Error> {
        self.0
            .serialize_newtype_variant(name, index, variant, &Js(v))
    }

    wrap! {
        serialize_seq(len: Option<usize>) -> SerializeSeq;
        serialize_tuple(len: usize) -> SerializeTuple;
        serialize_tuple_struct(name: &'static str, len: usize) -> SerializeTupleStruct;
        serialize_tuple_variant(name: &'static str, index: u32, variant: &'static str, len: usize)
            -> SerializeTupleVariant;
        serialize_map(len: Option<usize>) -> SerializeMap;
        serialize_struct(name: &'static str, len: usize) -> SerializeStruct;
        serialize_struct_variant(name: &'static str, index: u32, variant: &'static str, len: usize)
            -> SerializeStructVariant;
    }

    fn is_human_readable(&self) -> bool {
        self.0.is_human_readable()
    }
}

macro_rules! compound {
    ($($state:ident::$method:ident($($key:ident)?);)*) => {$(
        impl<S: ser::$state> ser::$state for ForJs<S> {
            type Ok = S::Ok;
            type Error = S::Error;

            fn $method<T: Serialize + ?Sized>(
                &mut self,
                $($key: &'static str,)?
                v: &T,
            ) -> Result<(), S::Error> {
                self.0.$method($($key,)? &Js(v))
            }

            fn end(self) -> Result<S::Ok, S::Error> {
                self.0.end()
            }
        }
    )*};
}

compound! {
    SerializeSeq::serialize_element();
    SerializeTuple::serialize_element();
    SerializeTupleStruct::serialize_field();
    SerializeTupleVariant::serialize_field();
    SerializeStruct::serialize_field(key);
    SerializeStructVariant::serialize_field(key);
}

impl<S: ser::SerializeMap> ser::SerializeMap for ForJs<S> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), S::Error> {
        self.0.serialize_key(&Js(key))
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, v: &T) -> Result<(), S::Error> {
        self.0.serialize_value(&Js(v))
    }

    fn end(self) -> Result<S::Ok, S::Error> {
        self.0.end()
    }
}

struct Json(Value);

impl<'de> Deserialize<'de> for Json {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(JsonVisitor).map(Json)
    }
}

struct JsonVisitor;

impl<'de> Visitor<'de> for JsonVisitor {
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

    fn visit_i128<E>(self, v: i128) -> Result<Value, E> {
        Ok(i64::try_from(v)
            .map(Value::from)
            .or_else(|_| u64::try_from(v).map(Value::from))
            .unwrap_or(Value::Null))
    }

    fn visit_u128<E>(self, v: u128) -> Result<Value, E> {
        Ok(u64::try_from(v).map_or(Value::Null, Value::from))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        if v.fract() == 0.0 && v.abs() <= SAFE_INTEGER as f64 {
            return Ok(Value::from(v as i64));
        }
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
        d.deserialize_any(JsonVisitor)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        // The announced length comes from the sender: do not reserve it all.
        let mut items = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(MAX_PREALLOC));
        while let Some(Json(item)) = seq.next_element()? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }

    /// Integer keys become strings; entries with any other key are dropped.
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut out = Map::new();
        while let Some(Key(key)) = map.next_key()? {
            let Json(value) = map.next_value()?;
            if let Some(key) = key {
                out.insert(key, value);
            }
        }
        Ok(Value::Object(out))
    }

    /// How cbor2 hands over a tag: an enum holding the tag number and the tagged item.
    fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<Value, A::Error> {
        let (_, variant) = data.variant::<de::IgnoredAny>()?;
        variant.tuple_variant(2, Tagged)
    }
}

struct Tagged;

impl<'de> Visitor<'de> for Tagged {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a tagged value")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let missing = || de::Error::custom("incomplete tag");
        let tag: u64 = seq.next_element()?.ok_or_else(missing)?;
        let Json(inner) = seq.next_element()?.ok_or_else(missing)?;
        if tag != 1 {
            return Ok(inner);
        }
        // A JS `Date`: epoch seconds, as `toJSON` an ISO string.
        let iso = inner
            .as_f64()
            .and_then(|s| crate::jsonext::iso_date((s * 1000.0).round()));
        Ok(iso.map_or(Value::Null, Value::String))
    }
}

/// A map key: text or an integer, else `None`.
struct Key(Option<String>);

impl<'de> Deserialize<'de> for Key {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(KeyVisitor)
    }
}

struct KeyVisitor;

impl<'de> Visitor<'de> for KeyVisitor {
    type Value = Key;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a map key")
    }

    fn visit_str<E>(self, v: &str) -> Result<Key, E> {
        Ok(Key(Some(v.to_owned())))
    }

    fn visit_string<E>(self, v: String) -> Result<Key, E> {
        Ok(Key(Some(v)))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Key, E> {
        Ok(Key(Some(v.to_string())))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Key, E> {
        Ok(Key(Some(v.to_string())))
    }

    fn visit_i128<E>(self, v: i128) -> Result<Key, E> {
        Ok(Key(Some(v.to_string())))
    }

    fn visit_u128<E>(self, v: u128) -> Result<Key, E> {
        Ok(Key(Some(v.to_string())))
    }

    fn visit_bool<E>(self, _: bool) -> Result<Key, E> {
        Ok(Key(None))
    }

    fn visit_f64<E>(self, _: f64) -> Result<Key, E> {
        Ok(Key(None))
    }

    fn visit_bytes<E>(self, _: &[u8]) -> Result<Key, E> {
        Ok(Key(None))
    }

    fn visit_unit<E>(self) -> Result<Key, E> {
        Ok(Key(None))
    }

    fn visit_none<E>(self) -> Result<Key, E> {
        Ok(Key(None))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Key, A::Error> {
        while seq.next_element::<de::IgnoredAny>()?.is_some() {}
        Ok(Key(None))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Key, A::Error> {
        while map
            .next_entry::<de::IgnoredAny, de::IgnoredAny>()?
            .is_some()
        {}
        Ok(Key(None))
    }

    fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<Key, A::Error> {
        data.variant::<de::IgnoredAny>()?
            .1
            .tuple_variant(2, de::IgnoredAny)?;
        Ok(Key(None))
    }
}

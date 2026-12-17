// Ported from moleculerjs/moleculer src/serializers/json-extended.js

//! Moleculer's `JSONExt` serializer: JSON whose strings carry JS types behind `[[XX]]`
//! prefixes. Rust has no such types, so they are read as a JS node sends them with the plain
//! JSON serializer.

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

const MS_PER_DAY: i64 = 86_400_000;

/// Turns the prefixed strings of a packet into plain JSON: dates as ISO strings, buffers as
/// `{type: "Buffer", data}`, maps as objects, sets as arrays, regular expressions as
/// `/source/flags`, big integers as numbers when they fit in `i64`, else as strings.
pub(crate) fn to_json(value: Value) -> Value {
    match value {
        Value::String(s) => revive(s),
        Value::Array(items) => Value::Array(items.into_iter().map(to_json).collect()),
        Value::Object(map) => {
            Value::Object(map.into_iter().map(|(k, v)| (k, to_json(v))).collect())
        }
        other => other,
    }
}

/// Escapes strings starting with `[[`, so a Moleculer node does not read them as typed values.
pub(crate) fn for_js(value: Value) -> Value {
    match value {
        Value::String(s) if s.starts_with("[[") => Value::String(format!("[[ES]]{s}")),
        Value::Array(items) => Value::Array(items.into_iter().map(for_js).collect()),
        Value::Object(map) => Value::Object(map.into_iter().map(|(k, v)| (k, for_js(v))).collect()),
        other => other,
    }
}

fn revive(s: String) -> Value {
    let Some((prefix, rest)) = s.get(..6).zip(s.get(6..)) else {
        return Value::String(s);
    };
    match prefix {
        "[[ES]]" => Value::String(rest.to_owned()),
        "[[BI]]" => match (rest.parse::<i64>(), rest.parse::<u64>()) {
            (Ok(n), _) => n.into(),
            (_, Ok(n)) => n.into(),
            _ => rest.into(),
        },
        "[[DT]]" => rest
            .parse::<f64>()
            .ok()
            .and_then(iso_date)
            .map_or(Value::Null, Value::String),
        "[[MP]]" | "[[ST]]" => serde_json::from_str(rest).map_or(Value::String(s.clone()), to_json),
        "[[BF]]" => match STANDARD.decode(rest) {
            Ok(bytes) => json!({ "type": "Buffer", "data": bytes }),
            Err(_) => Value::String(s),
        },
        "[[RE]]" => match rest.split_once('|') {
            Some((flags, source)) => Value::String(format!("/{source}/{flags}")),
            None => Value::String(s),
        },
        _ => Value::String(s),
    }
}

/// The date of a MessagePack timestamp extension (4, 8 or 12 bytes) as `toISOString` writes it.
pub(crate) fn timestamp_iso(b: &[u8]) -> Option<String> {
    let (seconds, nanos) = match *b {
        [a, b, c, d] => (i64::from(u32::from_be_bytes([a, b, c, d])), 0),
        [..] if b.len() == 8 => {
            let v = u64::from_be_bytes(b.try_into().ok()?);
            ((v & 0x3_ffff_ffff) as i64, v >> 34)
        }
        [..] if b.len() == 12 => {
            let nanos = u32::from_be_bytes(b[..4].try_into().ok()?);
            (
                i64::from_be_bytes(b[4..].try_into().ok()?),
                u64::from(nanos),
            )
        }
        _ => return None,
    };
    iso_date(
        seconds
            .checked_mul(1000)?
            .checked_add((nanos / 1_000_000) as i64)? as f64,
    )
}

/// `Date.prototype.toISOString` of a time in milliseconds; `None` for an invalid date.
pub(crate) fn iso_date(ms: f64) -> Option<String> {
    if !ms.is_finite() || ms.abs() > 8.64e15 {
        return None;
    }
    let ms = ms.trunc() as i64;
    let (days, of_day) = (ms.div_euclid(MS_PER_DAY), ms.rem_euclid(MS_PER_DAY));
    let (year, month, day) = civil_from_days(days);
    let (h, m, s, milli) = (
        of_day / 3_600_000,
        of_day / 60_000 % 60,
        of_day / 1000 % 60,
        of_day % 1000,
    );
    let year = match year {
        0..=9999 => format!("{year:04}"),
        y if y < 0 => format!("-{:06}", -y),
        y => format!("+{y:06}"),
    };
    Some(format!(
        "{year}-{month:02}-{day:02}T{h:02}:{m:02}:{s:02}.{milli:03}Z"
    ))
}

/// Year, month and day of a day count from 1970-01-01 (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

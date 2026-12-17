// The `date` rule with `convert: true`: `new Date(value)` for numbers, booleans and ISO 8601
// strings (local-time forms are read as UTC). Other legacy formats of Date.parse are not read.

use serde_json::Value;

use super::js;

const MAX_TIME: f64 = 8.64e15;

/// Milliseconds since the epoch for `new Date(v)`, or `None` for an invalid date.
pub(super) fn to_millis(v: &Value) -> Option<f64> {
    let ms = match v {
        Value::Number(n) => n.as_f64()?,
        Value::Bool(b) => f64::from(u8::from(*b)),
        Value::String(s) if !s.is_empty() && !js::number_of(s).is_nan() => js::number_of(s),
        Value::String(s) => parse_iso(s)?,
        // `value.length && !isNaN(+value) ? +value : value`: `[1]` is the number 1.
        Value::Array(list) if !list.is_empty() && !js::to_number(v).is_nan() => js::to_number(v),
        _ => return None,
    };
    (ms.abs() <= MAX_TIME).then(|| ms.trunc() + 0.0)
}

fn digits(s: &[u8], at: usize, n: usize) -> Option<(i64, usize)> {
    let part = s.get(at..at + n)?;
    if !part.iter().all(u8::is_ascii_digit) {
        return None;
    }
    Some((
        part.iter().fold(0, |a, b| a * 10 + i64::from(b - b'0')),
        at + n,
    ))
}

fn parse_iso(text: &str) -> Option<f64> {
    let s = text.as_bytes();
    let (year, mut at) = match s.first()? {
        b'+' | b'-' => {
            let (y, at) = digits(s, 1, 6)?;
            (if s[0] == b'-' { -y } else { y }, at)
        }
        _ => digits(s, 0, 4)?,
    };
    let (mut month, mut day) = (1, 1);
    if s.get(at) == Some(&b'-') {
        (month, at) = digits(s, at + 1, 2)?;
        if s.get(at) == Some(&b'-') {
            (day, at) = digits(s, at + 1, 2)?;
        }
    }
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let (mut h, mut m, mut sec, mut ms, mut offset) = (0, 0, 0, 0.0, 0);
    if matches!(s.get(at), Some(b'T' | b't' | b' ')) {
        (h, at) = digits(s, at + 1, 2)?;
        if s.get(at) != Some(&b':') {
            return None;
        }
        (m, at) = digits(s, at + 1, 2)?;
        if s.get(at) == Some(&b':') {
            (sec, at) = digits(s, at + 1, 2)?;
            if s.get(at) == Some(&b'.') {
                let end = (at + 1..).find(|&i| !s.get(i).is_some_and(u8::is_ascii_digit))?;
                if end == at + 1 {
                    return None;
                }
                let frac = format!("0.{}", &text[at + 1..end]);
                ms = (frac.parse::<f64>().ok()? * 1000.0).floor();
                at = end;
            }
        }
        if h > 24 || m > 59 || sec > 59 || (h == 24 && (m, sec, ms as i64) != (0, 0, 0)) {
            return None;
        }
        match s.get(at) {
            Some(b'Z' | b'z') => at += 1,
            Some(sign @ (b'+' | b'-')) => {
                let (oh, next) = digits(s, at + 1, 2)?;
                let colon = usize::from(s.get(next) == Some(&b':'));
                let (om, next) = digits(s, next + colon, 2)?;
                if oh > 23 || om > 59 {
                    return None;
                }
                offset = (oh * 60 + om) * if *sign == b'-' { -1 } else { 1 };
                at = next;
            }
            _ => {}
        }
    }
    if at != s.len() {
        return None;
    }
    let days = days_from_civil(year, month, 1) + day - 1;
    let secs = days * 86_400 + h * 3600 + (m - offset) * 60 + sec;
    Some(secs as f64 * 1000.0 + ms)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// `date.toISOString()`, which is what `JSON.stringify` makes of a Date.
pub(super) fn iso_string(ms: f64) -> String {
    let ms = ms as i64;
    let (days, rem) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    let (y, m, d) = civil_from_days(days);
    let year = match y {
        0..=9999 => format!("{y:04}"),
        _ => format!("{}{:06}", if y < 0 { '-' } else { '+' }, y.abs()),
    };
    let (h, mi, s, milli) = (
        rem / 3_600_000,
        rem / 60_000 % 60,
        rem / 1000 % 60,
        rem % 1000,
    );
    format!("{year}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}.{milli:03}Z")
}

// HTTP validators and helpers of the static files: conditional requests, ranges, dates, URLs.

use hyper::HeaderMap;

pub(crate) fn precondition_failed(
    if_match: Option<&str>,
    unmodified_since: Option<&str>,
    etag: Option<&str>,
    modified: Option<&str>,
) -> bool {
    if let Some(m) = if_match {
        return etag.is_none_or(|e| m != "*" && !tokens(m).any(|t| weak_eq(t, e)));
    }
    match unmodified_since.and_then(parse_http_date) {
        Some(since) => modified.and_then(parse_http_date).is_none_or(|m| m > since),
        None => false,
    }
}

/// `fresh`: the client's copy is current.
pub(crate) fn is_fresh(req: &HeaderMap, etag: Option<&str>, modified: Option<&str>) -> bool {
    // As in JS, an empty header counts as missing.
    let get = |name: &str| {
        req.get(name)
            .and_then(|v| v.to_str().ok())
            .filter(|v| !v.is_empty())
    };
    let (none_match, since) = (get("if-none-match"), get("if-modified-since"));
    if none_match.is_none() && since.is_none() {
        return false;
    }
    if get("cache-control").is_some_and(|c| c.split(',').any(|d| d.trim() == "no-cache")) {
        return false;
    }
    if let Some(m) = none_match
        && m != "*"
        && !etag.is_some_and(|e| tokens(m).any(|t| weak_eq(t, e)))
    {
        return false;
    }
    match since {
        Some(since) => matches!(
            (modified.and_then(parse_http_date), parse_http_date(since)),
            (Some(m), Some(s)) if m <= s
        ),
        None => true,
    }
}

pub(crate) fn range_fresh(
    if_range: Option<&str>,
    etag: Option<&str>,
    modified: Option<&str>,
) -> bool {
    match if_range {
        None => true,
        Some(v) if v.contains('"') => etag.is_some_and(|e| v.contains(e)),
        Some(v) => matches!(
            (modified.and_then(parse_http_date), parse_http_date(v)),
            (Some(m), Some(s)) if m <= s
        ),
    }
}

pub(crate) fn tokens(list: &str) -> impl Iterator<Item = &str> {
    list.split(',').map(str::trim).filter(|t| !t.is_empty())
}

pub(crate) fn weak_eq(a: &str, b: &str) -> bool {
    a == b || a.strip_prefix("W/") == Some(b) || b.strip_prefix("W/") == Some(a)
}

pub(crate) enum Ranges {
    One(u64, u64),
    Other,
    Unsatisfiable,
}

/// `range-parser` 1.3 with `combine`: one range is a 206, several or a malformed header a full
/// answer, none that fits a 416.
pub(crate) fn parse_range(header: &str, size: u64) -> Ranges {
    let Some((_, specs)) = header.split_once('=') else {
        return Ranges::Other;
    };
    // JS numbers: a position too big for an integer is still a number to compare.
    let pos = |s: &str| match !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
        true => s.parse::<f64>().unwrap_or(f64::NAN),
        false => f64::NAN,
    };
    let last = size as f64 - 1.0;
    let mut ranges: Vec<(u64, u64)> = Vec::new();
    for spec in specs.split(',') {
        let Some((a, b)) = spec.split_once('-') else {
            return Ranges::Other;
        };
        let (a, b) = (a.trim(), b.trim());
        let (mut start, mut end) = (pos(a), pos(b));
        if a.is_empty() {
            (start, end) = (size as f64 - end, last);
        } else if b.is_empty() {
            end = last;
        }
        if end > last {
            end = last;
        }
        if start.is_nan() || end.is_nan() {
            return Ranges::Other;
        }
        if start > end || start < 0.0 {
            continue;
        }
        ranges.push((start as u64, end as u64));
    }
    ranges.sort();
    let mut merged: Vec<(u64, u64)> = Vec::new();
    for (s, e) in ranges {
        match merged.last_mut() {
            Some(last) if s <= last.1 + 1 => last.1 = last.1.max(e),
            _ => merged.push((s, e)),
        }
    }
    match merged.as_slice() {
        [] => Ranges::Unsatisfiable,
        [(s, e)] => Ranges::One(*s, *e),
        _ => Ranges::Other,
    }
}

/// `Date.prototype.toUTCString`.
pub(crate) fn http_date(secs: u64) -> String {
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    let (days, rest) = ((secs / 86400) as i64, secs % 86400);
    let (year, month, day) = civil(days);
    format!(
        "{}, {day:02} {} {year} {:02}:{:02}:{:02} GMT",
        DAYS[((days + 4) % 7) as usize],
        MONTHS[month as usize - 1],
        rest / 3600,
        rest % 3600 / 60,
        rest % 60
    )
}

const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// Days since 1970-01-01 to (year, month, day).
pub(crate) fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// An HTTP date as seconds since the epoch; only the `toUTCString` form. A date from a client
/// header: out-of-range numbers are no date rather than an overflow.
pub(crate) fn parse_http_date(text: &str) -> Option<u64> {
    let p: Vec<&str> = text.split_whitespace().collect();
    let [_, day, month, year, time, "GMT"] = p[..] else {
        return None;
    };
    let month = MONTHS.iter().position(|m| *m == month)? as i64 + 1;
    let (year, day): (i64, i64) = (year.parse().ok()?, day.parse().ok()?);
    if !(0..=9999).contains(&year) || !(1..=31).contains(&day) {
        return None;
    }
    let mut t = time.split(':').map(|n| n.parse::<u64>().ok());
    let (h, m, s) = (t.next()??, t.next()??, t.next()??);
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = u64::try_from(era * 146_097 + doe - 719_468).ok()?;
    days.checked_mul(86400)?
        .checked_add(h.checked_mul(3600)?)?
        .checked_add(m.checked_mul(60)?)?
        .checked_add(s)
}

/// `encodeurl` 2: percent-encodes what a URL may not hold, keeping the escapes it has.
pub(crate) fn encode_url(url: &str) -> String {
    let bytes = url.as_bytes();
    let mut out = String::new();
    for (i, &b) in bytes.iter().enumerate() {
        let escaped = |at: usize| bytes.get(at).is_some_and(u8::is_ascii_hexdigit);
        match b {
            b'%' if !(escaped(i + 1) && escaped(i + 2)) => out.push_str("%25"),
            0x21 | 0x23..=0x3B | 0x3D | 0x3F..=0x5F | 0x61..=0x7A | 0x7C | 0x7E => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

pub(crate) fn escape_html(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

// fastest-validator rules: mac, luhn, currency, objectID.

use serde_json::{Map, Value};

use super::{Kind, Path, Rule, fail};

pub(super) fn run(rule: &Rule, value: &Value, path: &Path, errors: &mut Vec<Value>) {
    let (kind, ok) = match (&rule.kind, value.as_str()) {
        (Kind::Mac | Kind::Luhn, None) => {
            return fail(rule, errors, "string", path, None, Some(value.clone()));
        }
        (Kind::Mac, Some(s)) => ("mac", mac_ok(s)),
        (Kind::Luhn, Some(s)) => ("luhn", luhn_ok(s)),
        (Kind::Currency(spec), s) => ("currency", s.is_some_and(|s| currency_ok(spec, s))),
        (_, s) => (
            "objectID",
            s.is_some_and(|s| s.len() == 24 && s.bytes().all(|b| b.is_ascii_hexdigit())),
        ),
    };
    if !ok {
        fail(rule, errors, kind, path, None, Some(value.clone()));
    }
}

fn mac_ok(s: &str) -> bool {
    // Groups of `min`+ hex digits joined by `sep`, the last group exactly `last` digits.
    let groups = |sep: char, n: usize, min: usize, last: usize| {
        let parts: Vec<&str> = s.split(sep).collect();
        parts.len() == n + 1
            && parts.iter().enumerate().all(|(i, p)| {
                let len = if i < n {
                    p.len() >= min
                } else {
                    p.len() == last
                };
                len && p.bytes().all(|b| b.is_ascii_hexdigit())
            })
    };
    groups('-', 5, 2, 2) || groups(':', 5, 2, 2) || groups('.', 2, 4, 4)
}

fn luhn_ok(s: &str) -> bool {
    const DOUBLED: [u32; 10] = [0, 2, 4, 6, 8, 1, 3, 5, 7, 9];
    let digits = s.bytes().filter(u8::is_ascii_digit).rev();
    let sum: u32 = digits
        .enumerate()
        .map(|(i, b)| {
            let d = u32::from(b - b'0');
            if i % 2 == 0 { d } else { DOUBLED[d as usize] }
        })
        .sum();
    sum > 0 && sum.is_multiple_of(10)
}

fn currency_ok(spec: &Map<String, Value>, s: &str) -> bool {
    let text = |k: &str, d: &'static str| {
        let v = spec.get(k).and_then(Value::as_str);
        v.filter(|v| !v.is_empty()).unwrap_or(d).to_owned()
    };
    let (ts, ds, sym) = (
        text("thousandSeparator", ","),
        text("decimalSeparator", "."),
        text("currencySymbol", ""),
    );
    let optional = !matches!(
        spec.get("symbolOptional"),
        None | Some(Value::Null | Value::Bool(false))
    );
    if !s.bytes().any(|b| b.is_ascii_digit()) {
        return false;
    }
    let syms: Vec<&str> = match (sym.is_empty(), optional) {
        (true, _) => vec![""],
        (false, true) => vec![sym.as_str(), ""],
        (false, false) => vec![sym.as_str()],
    };
    let amount = |r: &str| amount_ok(r, &ts, &ds);
    syms.iter().any(|sy| {
        let before = ["-", ""].iter().any(|m| {
            let rest = s.strip_prefix(m).and_then(|r| r.strip_prefix(sy));
            rest.is_some_and(amount)
        });
        let after = s
            .strip_prefix(sy)
            .is_some_and(|r| amount(r) || r.strip_prefix('-').is_some_and(amount));
        before || after
    })
}

// `([0-9]\d{0,2}(TS\d{3})*)?(DS\d{1,2})?` matched against the whole string.
fn amount_ok(r: &str, ts: &str, ds: &str) -> bool {
    let digits = |t: &str| t.bytes().all(|b| b.is_ascii_digit());
    let tail = |t: &str| {
        t.is_empty()
            || t.strip_prefix(ds)
                .is_some_and(|d| (1..=2).contains(&d.len()) && digits(d))
    };
    tail(r)
        || (1..=3).any(|k| {
            if !r.get(..k).is_some_and(digits) {
                return false;
            }
            let mut rest = &r[k..];
            loop {
                if tail(rest) {
                    return true;
                }
                match rest
                    .strip_prefix(ts)
                    .filter(|g| g.get(..3).is_some_and(digits))
                {
                    Some(g) => rest = &g[3..],
                    None => return false,
                }
            }
        })
}

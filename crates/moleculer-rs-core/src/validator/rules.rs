// fastest-validator rules: record, tuple, mac, luhn, currency, objectID.

use serde_json::{Map, Value, json};

use super::{Rule, check, fail, js_string};

pub(super) fn run(
    rule: &Rule,
    value: &mut Value,
    field: &str,
    errors: &mut Vec<Value>,
    actual: Option<Value>,
) {
    match rule.kind.as_str() {
        "record" => record(rule, value, field, errors, actual),
        "tuple" => tuple(rule, value, field, errors, actual),
        "mac" | "luhn" => {
            let Some(s) = value.as_str() else {
                return fail(errors, "string", field, None, actual);
            };
            let ok = if rule.kind == "mac" {
                mac_ok(s)
            } else {
                luhn_ok(s)
            };
            if !ok {
                fail(errors, &rule.kind, field, None, actual);
            }
        }
        kind => {
            let s = value.as_str().unwrap_or_default();
            let ok = if kind == "currency" {
                currency_ok(rule, s)
            } else {
                s.len() == 24 && s.bytes().all(|b| b.is_ascii_hexdigit())
            };
            if !value.is_string() || !ok {
                fail(errors, kind, field, None, actual);
            }
        }
    }
}

fn record(
    rule: &Rule,
    value: &mut Value,
    field: &str,
    errors: &mut Vec<Value>,
    actual: Option<Value>,
) {
    let Some(obj) = value.as_object_mut() else {
        return fail(errors, "record", field, None, actual);
    };
    let (Some(key_rule), Some(value_rule)) = (&rule.key, &rule.value) else {
        return;
    };
    let mut out = Map::new();
    for (k, mut v) in std::mem::take(obj) {
        let path = if field.is_empty() {
            k.clone()
        } else {
            format!("{field}.{k}")
        };
        let mut key = Value::String(k);
        let from = errors.len();
        check(key_rule, &mut key, &path, errors);
        for e in &mut errors[from..] {
            // Key errors say "key" instead of "field".
            let msg = e["message"].as_str().map(|m| m.replace(" field ", " key "));
            if let Some(msg) =
                msg.filter(|_| e["type"].as_str().is_some_and(|t| t.starts_with("string")))
            {
                e["message"] = json!(msg);
            }
        }
        check(value_rule, &mut v, &path, errors);
        out.insert(js_string(&key), v);
    }
    *obj = out;
}

fn tuple(
    rule: &Rule,
    value: &mut Value,
    field: &str,
    errors: &mut Vec<Value>,
    actual: Option<Value>,
) {
    let Some(list) = value.as_array_mut() else {
        return fail(errors, "tuple", field, None, actual);
    };
    if list.is_empty() {
        if rule.spec.get("empty") == Some(&json!(false)) {
            fail(errors, "tupleEmpty", field, None, actual);
        }
        return;
    }
    let Some(items) = rule.items.as_ref().filter(|i| i.kind == "multi") else {
        return;
    };
    let expected = items.multi.len();
    if list.len() != expected {
        let (expected, len) = (json!(expected), json!(list.len()));
        return fail(errors, "tupleLength", field, Some(expected), Some(len));
    }
    for (i, (sub, item)) in items.multi.iter().zip(list.iter_mut()).enumerate() {
        check(sub, item, &format!("{field}[{i}]"), errors);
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

fn currency_ok(rule: &Rule, s: &str) -> bool {
    let text = |k: &str, d: &'static str| {
        let v = rule.spec.get(k).and_then(Value::as_str);
        v.filter(|v| !v.is_empty()).unwrap_or(d).to_owned()
    };
    let (ts, ds, sym) = (
        text("thousandSeparator", ","),
        text("decimalSeparator", "."),
        text("currencySymbol", ""),
    );
    let optional = !matches!(
        rule.spec.get("symbolOptional"),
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

// fastest-validator rules: mac, luhn, currency, objectID.

use serde_json::{Map, Value};

use super::compile::Compiled;
use super::messages::replace_all;
use super::regex::Regex;
use super::{Kind, Path, Rule, fail, js};

pub(super) fn run(rule: &Rule, value: &Value, path: &Path, errors: &mut Vec<Value>) {
    let (kind, ok) = match (&rule.kind, value.as_str()) {
        (Kind::Mac | Kind::Luhn, None) => {
            return fail(rule, errors, "string", path, None, Some(value.clone()));
        }
        (Kind::Mac, Some(s)) => ("mac", mac_ok(s)),
        (Kind::Luhn, Some(s)) => ("luhn", luhn_ok(s)),
        (Kind::Currency(re), s) => ("currency", s.is_some_and(|s| re.is_match(s))),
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

const CURRENCY: &str = r"(?=.*\d)^(-?~1|~1-?)(([0-9]\d{0,2}(~2\d{3})*)|0)?(\~3\d{1,2})?$";

/// The regex fastest-validator builds from the options: the separators and the symbol go in
/// as regex source, so "." matches any character, as it does there.
pub(super) fn currency(spec: &Map<String, Value>) -> Compiled<Regex> {
    if let Some(custom) = spec.get("customRegex").filter(|v| js::truthy(v)) {
        let literal = js::to_string(custom);
        let end = literal
            .rfind('/')
            .filter(|end| literal.starts_with('/') && *end > 0);
        let Some(end) = end else {
            return Err(format!(
                "Invalid 'customRegex': {literal} is not a regex literal"
            ));
        };
        return Regex::new(&literal[1..end], &literal[end + 1..]);
    }
    let text = |key: &str, default: &str| match spec.get(key).filter(|v| js::truthy(v)) {
        Some(v) => js::to_string(v),
        None => default.to_owned(),
    };
    let symbol = spec.get("currencySymbol").filter(|v| js::truthy(v));
    let symbol = match symbol {
        Some(sym) => {
            let optional = if js::flag(spec, "symbolOptional") {
                "?"
            } else {
                ""
            };
            format!("\\{}{optional}", js::to_string(sym))
        }
        None => String::new(),
    };
    let source = replace_all(CURRENCY, "~1", &symbol);
    let source = source.replacen("~2", &text("thousandSeparator", ","), 1);
    let source = source.replacen("~3", &text("decimalSeparator", "."), 1);
    Regex::new(&source, "")
}

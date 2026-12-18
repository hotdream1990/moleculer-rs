//! Keeps credentials and terminal control sequences out of what `mol` prints.

use std::borrow::Cow;

const MASK: &str = "***";

/// Drops control characters (ESC, the C1 ones such as CSI, line breaks), so that text from a
/// peer cannot drive the terminal or fake a row of a table.
pub fn clean(text: &str) -> Cow<'_, str> {
    if !text.chars().any(char::is_control) {
        return Cow::Borrowed(text);
    }
    Cow::Owned(text.chars().filter(|c| !c.is_control()).collect())
}

/// `text` with the user and password of every `scheme://user:pass@host` masked.
pub fn redact(text: &str) -> Cow<'_, str> {
    if !text.contains("://") {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("://") {
        let (head, tail) = rest.split_at(at + 3);
        out.push_str(head);
        // The authority ends at the first `/`, `?`, `#`, quote or space.
        let end =
            tail.find(|c: char| c.is_whitespace() || matches!(c, '/' | '?' | '#' | '\'' | '"'));
        let (authority, after) = tail.split_at(end.unwrap_or(tail.len()));
        match authority.rfind('@') {
            Some(i) => {
                out.push_str(MASK);
                out.push_str(&authority[i..]);
            }
            None => out.push_str(authority),
        }
        rest = after;
    }
    out.push_str(rest);
    Cow::Owned(out)
}

/// A message for the terminal: no credentials, no control characters.
pub fn printable(text: &str) -> String {
    clean(&redact(text)).into_owned()
}

/// The value of an environment variable as `env` and `info` show it: masked when the name
/// says it is a secret, else with the credentials of its URLs masked.
pub fn env_value<'a>(name: &str, value: &'a str) -> Cow<'a, str> {
    let name = name.to_ascii_uppercase();
    let secret = ["PASS", "SECRET", "TOKEN", "KEY", "CREDENTIAL"];
    match secret.iter().any(|word| name.contains(word)) {
        true => Cow::Borrowed(MASK),
        false => redact(value),
    }
}

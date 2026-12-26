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

/// `text` with the user and password of every `scheme://user:pass@host` masked, also in a
/// comma separated list of URLs and with a password that has `/`, `?` or `#`.
pub fn redact(text: &str) -> Cow<'_, str> {
    if !text.contains("://") {
        return Cow::Borrowed(text);
    }
    let quoted = |c: char| c.is_whitespace() || matches!(c, '\'' | '"');
    let word = |word: &str| {
        let mut pieces = word.split("://");
        let mut out = pieces.next().unwrap_or_default().to_owned();
        for piece in pieces {
            out.push_str("://");
            match piece.rfind('@') {
                Some(i) => {
                    out.push_str(MASK);
                    out.push_str(&piece[i..]);
                }
                None => out.push_str(piece),
            }
        }
        out
    };
    Cow::Owned(text.split_inclusive(quoted).map(word).collect())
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

// Ported from moleculerjs/moleculer src/utils.js (match)

/// Moleculer's `utils.match`, used for event names, hooks, cache keys and metric filters:
/// `?` one char, `*` a run without `.`, `**` anything. Its quirks are kept so every node of a
/// mixed cluster picks the same subscribers: `prefix*` only looks for a `.` from the pattern's
/// length on (`a*` matches `a.b`), and a `.` in a pattern matches any char.
pub fn matches(text: &str, pattern: &str) -> bool {
    // A pattern always matches its own text, whatever wildcards it has.
    if text == pattern {
        return true;
    }
    if !pattern.contains('?') {
        let Some(first_star) = pattern.find('*') else {
            return false;
        };
        let len = pattern.len();
        if len > 2 && pattern.ends_with("**") && first_star > len - 3 {
            return text.starts_with(&pattern[..len - 2]);
        }
        if len > 1 && pattern.ends_with('*') && first_star > len - 2 {
            return text.starts_with(&pattern[..len - 1])
                && !has_dot_from(text, pattern.encode_utf16().count());
        }
        if pattern == "*" {
            return !text.contains('.');
        }
        if pattern == "**" {
            return true;
        }
    }
    regex_like(text, pattern)
}

/// `text.indexOf(".", from) != -1`, with `from` in UTF-16 units as in JS.
fn has_dot_from(text: &str, from: usize) -> bool {
    let mut at = 0;
    for c in text.chars() {
        if at >= from && c == '.' {
            return true;
        }
        at += c.len_utf16();
    }
    false
}

/// The regex Moleculer builds: `?` and `.` are any char but a line break, `**` is `.*` and
/// `*` is `[^.]*`.
fn regex_like(text: &str, pattern: &str) -> bool {
    let mut rest = pattern.chars();
    let Some(token) = rest.next() else {
        return text.is_empty();
    };
    let next = rest.as_str();
    match token {
        '*' if next.starts_with('*') => run(text, &next[1..], |c| !is_line_break(c)),
        '*' => run(text, next, |c| c != '.'),
        '?' | '.' => match text.chars().next() {
            Some(c) if !is_line_break(c) => regex_like(&text[c.len_utf8()..], next),
            _ => false,
        },
        literal => text
            .strip_prefix(literal)
            .is_some_and(|text| regex_like(text, next)),
    }
}

/// A run of chars allowed by `ok`, of any length, then the rest of the pattern.
fn run(text: &str, rest: &str, ok: impl Fn(char) -> bool) -> bool {
    let mut at = 0;
    loop {
        if regex_like(&text[at..], rest) {
            return true;
        }
        match text[at..].chars().next() {
            Some(c) if ok(c) => at += c.len_utf8(),
            _ => return false,
        }
    }
}

fn is_line_break(c: char) -> bool {
    matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}')
}

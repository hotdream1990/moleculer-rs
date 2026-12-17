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

/// Steps the allocation-free matcher may take before the linear one takes over, so a crafted
/// pattern (`*a*a*a*a*b`) cannot keep a thread busy.
const STEP_BUDGET: u32 = 4096;
/// Largest text length times pattern length the linear matcher works on; beyond it the
/// pattern does not match.
const MAX_CELLS: usize = 1 << 24;

/// The regex Moleculer builds: `?` and `.` are any char but a line break, `**` is `.*` and
/// `*` is `[^.]*`.
fn regex_like(text: &str, pattern: &str) -> bool {
    let mut budget = STEP_BUDGET;
    walk(text, pattern, &mut budget).unwrap_or_else(|| linear(text, pattern))
}

/// Matches by backtracking; `None` when the step budget ran out.
fn walk(text: &str, pattern: &str, budget: &mut u32) -> Option<bool> {
    *budget = budget.checked_sub(1)?;
    let mut rest = pattern.chars();
    let Some(token) = rest.next() else {
        return Some(text.is_empty());
    };
    let next = rest.as_str();
    match token {
        '*' if next.starts_with('*') => run(text, &next[1..], |c| !is_line_break(c), budget),
        '*' => run(text, next, |c| c != '.', budget),
        '?' | '.' => match text.chars().next() {
            Some(c) if !is_line_break(c) => walk(&text[c.len_utf8()..], next, budget),
            _ => Some(false),
        },
        literal => match text.strip_prefix(literal) {
            Some(text) => walk(text, next, budget),
            None => Some(false),
        },
    }
}

/// A run of chars allowed by `ok`, of any length, then the rest of the pattern.
fn run(text: &str, rest: &str, ok: impl Fn(char) -> bool, budget: &mut u32) -> Option<bool> {
    let mut at = 0;
    loop {
        if walk(&text[at..], rest, budget)? {
            return Some(true);
        }
        match text[at..].chars().next() {
            Some(c) if ok(c) => at += c.len_utf8(),
            _ => return Some(false),
        }
    }
}

/// The same match token by token over the set of text positions reached so far: time of text
/// length times pattern length, whatever the pattern.
fn linear(text: &str, pattern: &str) -> bool {
    let chars: Vec<char> = text.chars().collect();
    let n = chars.len();
    if n.saturating_mul(pattern.len()) > MAX_CELLS {
        return false;
    }
    let (mut now, mut next) = (vec![false; n + 1], vec![false; n + 1]);
    now[0] = true;
    let mut tokens = pattern.chars().peekable();
    while let Some(token) = tokens.next() {
        next.fill(false);
        match token {
            '*' => {
                let double = tokens.next_if_eq(&'*').is_some();
                let blocks = |c: char| if double { is_line_break(c) } else { c == '.' };
                for i in 0..=n {
                    next[i] = now[i] || (i > 0 && next[i - 1] && !blocks(chars[i - 1]));
                }
            }
            '?' | '.' => {
                for i in (0..n).filter(|&i| now[i] && !is_line_break(chars[i])) {
                    next[i + 1] = true;
                }
            }
            literal => {
                for i in (0..n).filter(|&i| now[i] && chars[i] == literal) {
                    next[i + 1] = true;
                }
            }
        }
        std::mem::swap(&mut now, &mut next);
        if !now.contains(&true) {
            return false;
        }
    }
    now[n]
}

fn is_line_break(c: char) -> bool {
    matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}')
}

// Ported from moleculerjs/moleculer src/utils.js (match)

/// Event name matching: `?` one char, `*` one segment, `**` anything.
pub(crate) fn matches(text: &str, pattern: &str) -> bool {
    if !pattern.contains(['*', '?']) {
        return text == pattern;
    }
    glob(text.as_bytes(), pattern.as_bytes())
}

fn glob(t: &[u8], p: &[u8]) -> bool {
    match p {
        [] => t.is_empty(),
        [b'*', b'*', rest @ ..] => (0..=t.len()).any(|i| glob(&t[i..], rest)),
        [b'*', rest @ ..] => {
            for i in 0..=t.len() {
                if glob(&t[i..], rest) {
                    return true;
                }
                if t.get(i) == Some(&b'.') {
                    break;
                }
            }
            false
        }
        [b'?', rest @ ..] => !t.is_empty() && glob(&t[1..], rest),
        [c, rest @ ..] => t.first() == Some(c) && glob(&t[1..], rest),
    }
}

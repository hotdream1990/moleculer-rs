//! Splits a REPL line into words.

/// Splits a line like a shell: whitespace separates, quotes group, `\` escapes.
pub fn split(line: &str) -> Result<Vec<String>, String> {
    let (mut words, mut word, mut quote) = (Vec::new(), String::new(), None);
    let mut started = false;
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        match (c, quote) {
            // A word starting with `{` or `[` is JSON: taken as is, quotes included.
            ('{' | '[', None) if !started => {
                word.push_str(&json_word(c, &mut chars)?);
                started = true;
            }
            ('\'' | '"', None) => (quote, started) = (Some(c), true),
            (q, Some(open)) if q == open => quote = None,
            ('\\', Some('"') | None) => {
                let next = chars.next().ok_or("dangling backslash")?;
                // In double quotes it escapes only a quote or itself, as in a shell.
                if quote.is_some() && !matches!(next, '"' | '\\') {
                    word.push('\\');
                }
                word.push(next);
                started = true;
            }
            (c, None) if c.is_whitespace() => {
                if started {
                    words.push(std::mem::take(&mut word));
                    started = false;
                }
            }
            (c, _) => {
                word.push(c);
                started = true;
            }
        }
    }
    if quote.is_some() {
        return Err("unclosed quote".into());
    }
    if started {
        words.push(word);
    }
    Ok(words)
}

/// The rest of a JSON object or array opened by `open`, up to its closing bracket.
fn json_word(open: char, chars: &mut std::str::Chars) -> Result<String, String> {
    let (mut out, mut depth, mut in_str, mut escaped) = (String::from(open), 1, false, false);
    for c in chars.by_ref() {
        out.push(c);
        match c {
            _ if escaped => escaped = false,
            '\\' if in_str => escaped = true,
            '"' => in_str = !in_str,
            '{' | '[' if !in_str => depth += 1,
            '}' | ']' if !in_str => {
                depth -= 1;
                if depth == 0 {
                    return Ok(out);
                }
            }
            _ => {}
        }
    }
    Err("unclosed JSON".into())
}

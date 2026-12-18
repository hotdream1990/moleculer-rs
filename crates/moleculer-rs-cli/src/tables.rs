//! Aligned text tables and JSON helpers.

use std::fmt::Write;

use moleculer_rs::{Error, Map, Value};

use crate::sanitize::clean;

/// Renders rows under headers, columns padded to their widest cell. Cells come from peers,
/// so control characters are dropped from them.
pub fn table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let rows: Vec<Vec<_>> = (rows.iter())
        .map(|row| row.iter().map(|cell| clean(cell)).collect())
        .collect();
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in &rows {
        for (w, cell) in widths.iter_mut().zip(row) {
            *w = (*w).max(cell.chars().count());
        }
    }
    let line = |cells: Vec<&str>| {
        let padded: Vec<String> = cells
            .iter()
            .zip(&widths)
            .map(|(c, w)| format!("{c:<w$}"))
            .collect();
        padded.join("  ").trim_end().to_owned()
    };
    let mut out = vec![line(headers.to_vec())];
    out.push(
        widths
            .iter()
            .map(|w| "-".repeat(*w))
            .collect::<Vec<_>>()
            .join("  "),
    );
    out.extend(
        rows.iter()
            .map(|r| line(r.iter().map(AsRef::as_ref).collect())),
    );
    out.join("\n")
}

/// Pretty JSON. JSON escapes the C0 controls but leaves DEL and the C1 ones (CSI among them)
/// as they are, so those are escaped too: a peer's strings cannot drive the terminal.
pub fn pretty(value: &Value) -> String {
    let text = serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string());
    let hidden = |c: char| ('\u{7f}'..='\u{9f}').contains(&c);
    if !text.contains(hidden) {
        return text;
    }
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match hidden(c) {
            true => _ = write!(out, "\\u{:04x}", c as u32),
            false => out.push(c),
        }
    }
    out
}

/// Writes pretty JSON to a file and says so on stderr, so stdout stays clean.
pub fn save_json(path: &str, value: &Value) -> Result<(), String> {
    std::fs::write(path, pretty(value)).map_err(|e| format!("cannot write {path}: {e}"))?;
    eprintln!("Saved to {path}");
    Ok(())
}

/// Parses an optional JSON argument; missing means `{}`.
pub fn parse_json(text: Option<&str>) -> Result<Value, String> {
    match text {
        None => Ok(Value::Object(Map::new())),
        Some(t) => serde_json::from_str(t).map_err(|e| format!("invalid JSON `{t}`: {e}")),
    }
}

/// Parses a JSON object argument, such as `--meta`.
pub fn parse_object(text: Option<&str>) -> Result<Option<Map<String, Value>>, String> {
    match text.map(|t| parse_json(Some(t))).transpose()? {
        None => Ok(None),
        Some(Value::Object(map)) => Ok(Some(map)),
        Some(_) => Err("meta must be a JSON object".into()),
    }
}

/// Prints an action error the way moleculer-repl does.
pub fn print_error(err: &Error) {
    eprintln!("ERROR");
    eprintln!("  name:    {}", clean(&err.name));
    eprintln!("  code:    {}", err.code);
    eprintln!("  type:    {}", clean(&err.kind));
    eprintln!("  message: {}", clean(&err.message));
    if let Some(data) = &err.data {
        eprintln!("  data:    {}", pretty(data).replace('\n', "\n  "));
    }
}

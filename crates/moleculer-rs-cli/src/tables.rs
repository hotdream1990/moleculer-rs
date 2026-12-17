//! Aligned text tables and JSON helpers.

use moleculer_rs::{Error, Map, Value};

/// Renders rows under headers, columns padded to their widest cell.
pub fn table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in rows {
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
            .map(|r| line(r.iter().map(String::as_str).collect())),
    );
    out.join("\n")
}

/// Pretty JSON.
pub fn pretty(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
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
    eprintln!("  name:    {}", err.name);
    eprintln!("  code:    {}", err.code);
    eprintln!("  type:    {}", err.kind);
    eprintln!("  message: {}", err.message);
    if let Some(data) = &err.data {
        eprintln!("  data:    {}", pretty(data).replace('\n', "\n  "));
    }
}

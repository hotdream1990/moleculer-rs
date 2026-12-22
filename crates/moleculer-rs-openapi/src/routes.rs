//! What a gateway publishes about a route in its settings (moleculer-web does, the Rust
//! gateway does not), and the path of an alias as OpenAPI writes it.

use moleculer_rs_core::Value;

/// The route and alias of one entry of `listAliases`.
#[derive(Default)]
pub(crate) struct Config {
    /// `openapi` of the route.
    pub route: Value,
    /// `openapi` of the alias.
    pub alias: Value,
    /// `multipart` or `stream`.
    pub upload: Option<&'static str>,
}

/// `None` when the route or the alias says `openapi: false`.
pub(crate) fn config(settings: &Value, alias: &Value) -> Option<Config> {
    let mut found = Config::default();
    let base = settings["path"].as_str().unwrap_or_default();
    let route_path = segments(alias["routePath"].as_str().unwrap_or_default());
    let route = settings["routes"].as_array().and_then(|routes| {
        routes.iter().find(|r| {
            let path = format!("{base}/{}", r["path"].as_str().unwrap_or_default());
            segments(&path) == route_path
        })
    });
    let Some(route) = route else {
        return Some(found);
    };
    if route["openapi"] == false {
        return None;
    }
    found.route = route["openapi"].clone();
    let method = alias["methods"].as_str().unwrap_or("*");
    let path = segments(alias["path"].as_str().unwrap_or_default());
    for (key, value) in route["aliases"].as_object().into_iter().flatten() {
        let mut words = key.split_whitespace();
        let (verb, key_path) = match (words.next(), words.next()) {
            (Some(verb), Some(path)) => (verb, path),
            (path, _) => ("*", path.unwrap_or_default()),
        };
        let key_path = segments(key_path);
        // `REST posts` lists as `posts` and `posts/:id` with their methods.
        let matches = if verb.eq_ignore_ascii_case("REST") {
            path.strip_prefix(&key_path[..])
                .is_some_and(|rest| matches!(rest, [] | [":id"]))
        } else {
            verb.eq_ignore_ascii_case(method) && key_path == path
        };
        if !matches {
            continue;
        }
        // `"multipart:users.avatar"`, `{ type, action, openapi }`, or a chain ending in one.
        let value = value.as_array().and_then(|a| a.last()).unwrap_or(value);
        if value["openapi"] == false {
            return None;
        }
        found.alias = value["openapi"].clone();
        let kind = value["type"]
            .as_str()
            .or_else(|| value.as_str()?.split_once(':').map(|(kind, _)| kind));
        found.upload = match kind {
            Some("multipart") => Some("multipart"),
            Some("stream") => Some("stream"),
            _ => None,
        };
    }
    Some(found)
}

fn segments(path: &str) -> Vec<&str> {
    path.split('/').filter(|s| !s.is_empty()).collect()
}

/// `/a/:id{/:ext}/*rest` to `/a/{id}/{ext}/{rest}`, and the names. OpenAPI has no optional
/// path parameter, so an optional part is listed as present.
pub(crate) fn template(full: &str) -> (String, Vec<String>) {
    let flat: String = full.chars().filter(|c| !matches!(c, '{' | '}')).collect();
    let mut names = Vec::new();
    let mut path = String::new();
    let mut chars = flat.chars().peekable();
    let is_name = |c: &char| c.is_alphanumeric() || *c == '_';
    while let Some(c) = chars.next() {
        if !matches!(c, ':' | '*') || !chars.peek().is_some_and(is_name) {
            if c != '?' {
                path.push(c);
            }
            continue;
        }
        let mut name = String::new();
        while let Some(c) = chars.next_if(is_name) {
            name.push(c);
        }
        path.push('{');
        path.push_str(&name);
        path.push('}');
        names.push(name);
        // A pattern of the parameter and its modifier are not part of the path.
        if chars.peek() == Some(&'(') {
            let mut depth = 0;
            for c in chars.by_ref() {
                depth += match c {
                    '(' => 1,
                    ')' => -1,
                    _ => 0,
                };
                if depth == 0 {
                    break;
                }
            }
        }
        while chars.next_if(|c| matches!(c, '?' | '+' | '*')).is_some() {}
    }
    let path = format!("/{}", segments(&path).join("/"));
    (path, names)
}

/// The parameter names of a path written by [`template`].
pub(crate) fn names(path: &str) -> Vec<String> {
    path.split('{')
        .skip(1)
        .filter_map(|part| part.split_once('}'))
        .map(|(name, _)| name.to_owned())
        .collect()
}

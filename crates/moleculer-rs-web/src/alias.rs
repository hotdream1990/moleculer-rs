// Ported from moleculer-web src/alias.js: an alias maps a method and path to an action or a function.

use crate::{
    pattern::Pattern,
    settings::{AliasFn, RouteConfig},
};

/// How an alias passes the request: `svc.action`, `stream:svc.action` or `multipart:svc.action`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AliasKind {
    Call,
    Stream,
    Multipart,
}

/// What an alias runs.
pub(crate) enum Target {
    Action(String),
    Func(AliasFn),
}

/// Where an alias listens: method, path under the route, and an own full path if given.
pub(crate) struct Spec {
    pub method: String,
    pub path: String,
    pub full: Option<String>,
    pub kind: AliasKind,
}

impl Spec {
    /// `"GET users/:id"`, or a bare path for any method.
    pub(crate) fn parse(spec: &str) -> Self {
        let mut parts = spec.split_whitespace();
        let (method, path) = match spec.contains(' ') {
            true => (
                parts.next().unwrap_or("*"),
                parts.next().unwrap_or_default(),
            ),
            false => ("*", spec),
        };
        Self {
            method: method.to_owned(),
            path: path.to_owned(),
            full: None,
            kind: AliasKind::Call,
        }
    }
}

/// An alias of a route.
pub(crate) struct Alias {
    pub route: usize,
    pub method: String,
    pub path: String,
    pub full: String,
    pub pattern: Pattern,
    /// Action name, none for a function alias.
    pub action: Option<String>,
    pub handler: Option<AliasFn>,
    pub kind: AliasKind,
    /// Made from an action's `rest` property.
    pub generated: bool,
}

impl Alias {
    /// Like moleculer-web's `alias.toString()`: `   GET /api/users => users.list`.
    pub(crate) fn describe(&self) -> String {
        let target = self.action.as_deref().unwrap_or("<Function>");
        format!("{:>6} {} => {target}", self.method, self.full)
    }

    pub(crate) fn new(route: usize, route_path: &str, spec: Spec, target: Target) -> Self {
        let path = remove_trailing_slashes(&spec.path).to_owned();
        let mut full = spec
            .full
            .unwrap_or_else(|| format!("{}{path}", add_slashes(route_path)));
        if full != "/" && full.ends_with('/') {
            full.pop();
        }
        let (action, handler) = match target {
            Target::Action(a) => (Some(a), None),
            Target::Func(f) => (None, Some(f)),
        };
        Self {
            route,
            method: spec.method,
            path,
            pattern: Pattern::new(&full),
            full,
            action,
            handler,
            kind: spec.kind,
            generated: false,
        }
    }
}

/// The aliases of a route's own config: strings, `REST` shortcuts and function aliases, in order.
pub(crate) fn of_config(route: usize, route_path: &str, cfg: &RouteConfig) -> Vec<Alias> {
    let mut out = Vec::new();
    let mut funcs = cfg.fn_aliases.iter().peekable();
    let func = |out: &mut Vec<Alias>, spec: &str, f: &AliasFn| {
        let target = Target::Func(f.clone());
        out.push(Alias::new(route, route_path, Spec::parse(spec), target));
    };
    for (i, (key, action)) in cfg.aliases.iter().enumerate() {
        while let Some((_, spec, f)) = funcs.next_if(|(at, ..)| *at <= i) {
            func(&mut out, spec, f);
        }
        if key.starts_with("REST ") {
            let name = key.split_whitespace().nth(1).unwrap_or_default();
            let bare = name.strip_suffix('/').unwrap_or(name);
            let rest = [
                ("list", format!("GET {name}")),
                ("get", format!("GET {bare}/:id")),
                ("create", format!("POST {name}")),
                ("update", format!("PUT {bare}/:id")),
                ("patch", format!("PATCH {bare}/:id")),
                ("remove", format!("DELETE {bare}/:id")),
            ];
            for (op, path) in &rest {
                out.push(action_alias(
                    route,
                    route_path,
                    path,
                    &format!("{action}.{op}"),
                ));
            }
        } else {
            out.push(action_alias(route, route_path, key, action));
        }
    }
    for (_, spec, f) in funcs {
        func(&mut out, spec, f);
    }
    out
}

fn action_alias(route: usize, route_path: &str, spec: &str, action: &str) -> Alias {
    // An action may carry a type prefix, `stream:` or `multipart:`; other types act as calls.
    let (kind, action) = match action.find(':') {
        Some(i) if i > 0 => {
            let kind = match &action[..i] {
                "stream" => AliasKind::Stream,
                "multipart" => AliasKind::Multipart,
                _ => AliasKind::Call,
            };
            (kind, action.split(':').nth(1).unwrap_or_default())
        }
        _ => (AliasKind::Call, action),
    };
    let spec = Spec {
        kind,
        ..Spec::parse(spec)
    };
    Alias::new(route, route_path, spec, Target::Action(action.to_owned()))
}

/// Removes one slash from each side.
pub(crate) fn remove_trailing_slashes(s: &str) -> &str {
    let s = s.strip_prefix('/').unwrap_or(s);
    s.strip_suffix('/').unwrap_or(s)
}

pub(crate) fn add_slashes(s: &str) -> String {
    format!(
        "{}{s}{}",
        if s.starts_with('/') { "" } else { "/" },
        if s.ends_with('/') { "" } else { "/" }
    )
}

/// Collapses repeated slashes.
pub(crate) fn normalize_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if !(c == '/' && out.ends_with('/')) {
            out.push(c);
        }
    }
    out
}

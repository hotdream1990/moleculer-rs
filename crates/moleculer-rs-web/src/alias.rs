// Ported from moleculer-web src/alias.js: an alias maps a method and path to an action or a function.

use moleculer_rs_core::Error;

use crate::{
    alias_spec::AliasSpec,
    errors::plain_error,
    errors::type_error,
    multipart::BusboyConfig,
    pattern::{PathToRegexpOptions, Pattern},
    settings::{AliasFn, Middleware, RouteConfig},
};

/// How an alias passes the request to its action (the alias `type` of moleculer-web).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AliasKind {
    /// A plain call: `svc.action`.
    Call,
    /// The request body is the stream of the call: `stream:svc.action`.
    Stream,
    /// One call per file of a multipart form: `multipart:svc.action`.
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
    /// Run in order before the call.
    pub hooks: Vec<Middleware>,
    /// Busboy config of the alias, already over the route's.
    pub busboy: Option<BusboyConfig>,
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
            hooks: Vec::new(),
            busboy: None,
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
    pub hooks: Vec<Middleware>,
    pub busboy: Option<BusboyConfig>,
    /// Made from an action's `rest` property.
    pub generated: bool,
}

impl Alias {
    /// Like moleculer-web's `alias.toString()`: `   GET /api/users => users.list`.
    pub(crate) fn describe(&self) -> String {
        let target = self.action.as_deref().unwrap_or("<Function>");
        format!("{:>6} {} => {target}", self.method, self.full)
    }

    /// Whether the call runs code that gets the request: a function or hooks.
    pub(crate) fn runs_hooks(&self) -> bool {
        self.handler.is_some() || !self.hooks.is_empty()
    }

    /// Fails with path-to-regexp's error for a path it does not accept.
    pub(crate) fn new(
        route: usize,
        route_path: &str,
        options: PathToRegexpOptions,
        spec: Spec,
        target: Target,
    ) -> Result<Self, Error> {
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
        Ok(Self {
            route,
            method: spec.method,
            path,
            pattern: Pattern::new(&full, options).map_err(|msg| type_error(&msg))?,
            full,
            action,
            handler,
            kind: spec.kind,
            hooks: spec.hooks,
            busboy: spec.busboy,
            generated: false,
        })
    }
}

/// Where the aliases of a route are made.
struct Scope<'a> {
    route: usize,
    route_path: &'a str,
    options: PathToRegexpOptions,
    /// The route's busboy config.
    busboy: &'a BusboyConfig,
}

/// The aliases of a route's own config: strings, `REST` shortcuts, specs and function aliases,
/// in order.
pub(crate) fn of_config(
    route: usize,
    route_path: &str,
    cfg: &RouteConfig,
) -> Result<Vec<Alias>, Error> {
    let scope = Scope {
        route,
        route_path,
        options: cfg.path_to_regexp_options,
        busboy: &cfg.busboy_config,
    };
    let mut out = Vec::new();
    let mut specs = cfg.specs.iter().peekable();
    for (i, (key, action)) in cfg.aliases.iter().enumerate() {
        while let Some((_, key, spec)) = specs.next_if(|(at, ..)| *at <= i) {
            from_spec(&mut out, &scope, key, spec)?;
        }
        if key.starts_with("REST ") {
            rest_aliases(&mut out, &scope, key, action, (None, None))?;
        } else {
            out.push(action_alias(&scope, key, action)?);
        }
    }
    for (_, key, spec) in specs {
        from_spec(&mut out, &scope, key, spec)?;
    }
    Ok(out)
}

/// The `list`, `get`, `create`, `update`, `patch` and `remove` aliases of `"REST path"`.
fn rest_aliases(
    out: &mut Vec<Alias>,
    scope: &Scope,
    key: &str,
    action: &str,
    (only, except): (Option<&[String]>, Option<&[String]>),
) -> Result<(), Error> {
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
        let listed = |names: &[String]| names.iter().any(|n| n == op);
        if only.is_some_and(|o| !listed(o)) || except.is_some_and(listed) {
            continue;
        }
        out.push(action_alias(scope, path, &format!("{action}.{op}"))?);
    }
    Ok(())
}

/// The alias of a spec: its options over what the key says.
fn from_spec(
    out: &mut Vec<Alias>,
    scope: &Scope,
    key: &str,
    spec: &AliasSpec,
) -> Result<(), Error> {
    if key.starts_with("REST ") {
        let Some(action) = spec.action.as_deref() else {
            return Err(plain_error(&format!(
                "The `{key}` alias needs the name of a service, not a function"
            )));
        };
        let only_except = (spec.only.as_deref(), spec.except.as_deref());
        return rest_aliases(out, scope, key, action, only_except);
    }
    let mut made = Spec::parse(key);
    if let Some(method) = &spec.method {
        made.method = method.clone();
    }
    if let Some(path) = &spec.path {
        made.path = path.clone();
    }
    made.full = spec.full_path.clone();
    made.hooks = spec.hooks.clone();
    made.busboy = spec.busboy.as_ref().map(|b| b.over(scope.busboy));
    let target = match (&spec.handler, &spec.action) {
        (Some(f), _) => Target::Func(f.clone()),
        (None, action) => {
            let (kind, action) = split_type(action.as_deref().unwrap_or_default());
            made.kind = kind;
            Target::Action(action.to_owned())
        }
    };
    if let Some(kind) = spec.kind {
        made.kind = kind;
    }
    let alias = Alias::new(scope.route, scope.route_path, scope.options, made, target)?;
    out.push(alias);
    Ok(())
}

fn action_alias(scope: &Scope, spec: &str, action: &str) -> Result<Alias, Error> {
    let (kind, action) = split_type(action);
    let spec = Spec {
        kind,
        ..Spec::parse(spec)
    };
    Alias::new(
        scope.route,
        scope.route_path,
        scope.options,
        spec,
        Target::Action(action.to_owned()),
    )
}

/// An action may carry a type prefix, `stream:` or `multipart:`; other types act as calls.
fn split_type(action: &str) -> (AliasKind, &str) {
    match action.find(':') {
        Some(i) if i > 0 => {
            let kind = match &action[..i] {
                "stream" => AliasKind::Stream,
                "multipart" => AliasKind::Multipart,
                _ => AliasKind::Call,
            };
            (kind, action.split(':').nth(1).unwrap_or_default())
        }
        _ => (AliasKind::Call, action),
    }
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

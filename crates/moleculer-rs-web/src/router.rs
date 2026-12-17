// Ported from moleculer-web src/alias.js and the route and alias setup of src/index.js.

use std::cmp::Ordering;

use moleculer_rs_core::{CallOptions, Error, json};

use crate::{
    cors,
    errors::bad_request,
    multipart::BusboyConfig,
    pattern::Pattern,
    query::decode_strict,
    rate_limit::Limiter,
    settings::{
        AfterCall, Authenticate, Authorize, BeforeCall, BodyParsers, Cors, MappingPolicy,
        RouteConfig, Settings,
    },
};

/// A route, compiled.
pub(crate) struct Route {
    pub name: Option<String>,
    pub path: String,
    pub restrict: bool,
    pub merge_params: bool,
    pub whitelist: Option<Vec<String>>,
    pub blacklist: Option<Vec<String>>,
    pub parsers: BodyParsers,
    pub call_options: Option<CallOptions>,
    pub cors: Option<Cors>,
    pub limiter: Option<Limiter>,
    pub before: Option<BeforeCall>,
    pub after: Option<AfterCall>,
    pub authenticate: Option<Authenticate>,
    pub authorize: Option<Authorize>,
    pub busboy: BusboyConfig,
}

/// An alias: method and path to an action.
pub(crate) struct Alias {
    pub route: usize,
    pub method: String,
    pub path: String,
    pub pattern: Pattern,
    pub action: String,
    pub kind: AliasKind,
}

/// How an alias passes the request: `svc.action`, `stream:svc.action` or `multipart:svc.action`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AliasKind {
    Call,
    Stream,
    Multipart,
}

pub(crate) struct Router {
    pub routes: Vec<Route>,
    pub aliases: Vec<Alias>,
}

/// Path params of a matched alias.
pub(crate) type Params = Vec<(String, String)>;

impl Router {
    pub(crate) fn build(settings: &Settings) -> Self {
        let default = [RouteConfig::new("/")];
        let configs = if settings.routes.is_empty() {
            &default[..]
        } else {
            &settings.routes[..]
        };
        let global = settings
            .path
            .as_deref()
            .filter(|p| *p != "/")
            .unwrap_or_default();
        let mut routes: Vec<Route> = Vec::new();
        let mut aliases: Vec<Alias> = Vec::new();
        for cfg in configs {
            let route = compile(
                cfg,
                settings,
                &normalize_path(&format!("{}{}", add_slashes(global), cfg.path)),
            );
            let same = |r: &Route| {
                if r.name.is_some() && route.name.is_some() {
                    r.name == route.name
                } else {
                    r.path == route.path
                }
            };
            let idx = match routes.iter().position(same) {
                Some(i) => {
                    aliases.retain(|a| a.route != i);
                    routes[i] = route;
                    i
                }
                None => {
                    routes.push(route);
                    routes.len() - 1
                }
            };
            aliases.extend(aliases_of(idx, &routes[idx].path, &cfg.aliases));
        }
        // Optimized order: deeper paths first, then fewer params.
        let mut order: Vec<usize> = (0..routes.len()).collect();
        order.sort_by(|&a, &b| depth_order(&routes[a].path, &routes[b].path));
        let mut position = vec![0; routes.len()];
        for (new, &old) in order.iter().enumerate() {
            position[old] = new;
        }
        let mut slots: Vec<Option<Route>> = routes.into_iter().map(Some).collect();
        let routes = order.iter().filter_map(|&i| slots[i].take()).collect();
        aliases.iter_mut().for_each(|a| a.route = position[a.route]);
        aliases.sort_by(|a, b| {
            depth_order(&a.path, &b.path).then_with(|| locale_cmp(&a.path, &b.path))
        });
        Self { routes, aliases }
    }

    /// First alias matching the URL and method, with its decoded params.
    pub(crate) fn resolve(
        &self,
        url: &str,
        method: &str,
    ) -> Result<Option<(&Alias, Params)>, Error> {
        for alias in &self.aliases {
            if alias.method != "*" && alias.method != method {
                continue;
            }
            if let Some(found) = alias.pattern.matches(url) {
                let decoded = found
                    .into_iter()
                    .map(|(k, raw)| match decode_strict(&raw) {
                        Some(v) => Ok((k, v)),
                        None => Err(bad_request(
                            Some("UNABLE_DECODE_PARAM"),
                            Some(json!({ "param": raw })),
                        )),
                    })
                    .collect::<Result<Params, Error>>()?;
                return Ok(Some((alias, decoded)));
            }
        }
        Ok(None)
    }
}

fn compile(cfg: &RouteConfig, settings: &Settings, path: &str) -> Route {
    let restrict = match cfg.mapping_policy {
        Some(policy) => policy == MappingPolicy::Restrict,
        None => !cfg.aliases.is_empty(),
    };
    let limit = cfg
        .rate_limit
        .clone()
        .or_else(|| settings.rate_limit.clone());
    Route {
        name: cfg.name.clone(),
        path: path.to_owned(),
        restrict,
        merge_params: cfg.merge_params,
        whitelist: cfg.whitelist.clone(),
        blacklist: cfg.blacklist.clone(),
        parsers: cfg.body_parsers.clone(),
        call_options: cfg.call_options.clone(),
        cors: cors::resolve(settings.cors.as_ref(), cfg.cors.as_ref()),
        limiter: limit.map(Limiter::new),
        before: cfg.before.clone(),
        after: cfg.after.clone(),
        authenticate: cfg.authenticate.clone(),
        authorize: cfg.authorize.clone(),
        busboy: cfg.busboy_config.clone(),
    }
}

fn aliases_of(route: usize, route_path: &str, list: &[(String, String)]) -> Vec<Alias> {
    let mut out = Vec::new();
    for (key, action) in list {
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
            out.extend(
                rest.iter()
                    .map(|(op, path)| alias(route, route_path, path, &format!("{action}.{op}"))),
            );
        } else {
            out.push(alias(route, route_path, key, action));
        }
    }
    out
}

fn alias(route: usize, route_path: &str, spec: &str, action: &str) -> Alias {
    let (method, path) = match spec.contains(' ') {
        true => {
            let mut p = spec.split_whitespace();
            (p.next().unwrap_or("*"), p.next().unwrap_or_default())
        }
        false => ("*", spec),
    };
    let path = remove_trailing_slashes(path);
    let mut full = format!("{}{path}", add_slashes(route_path));
    if full != "/" && full.ends_with('/') {
        full.pop();
    }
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
    Alias {
        route,
        method: method.to_owned(),
        path: path.to_owned(),
        pattern: Pattern::new(&full),
        action: action.to_owned(),
        kind,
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

fn normalize_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if !(c == '/' && out.ends_with('/')) {
            out.push(c);
        }
    }
    out
}

fn depth_order(a: &str, b: &str) -> Ordering {
    let slashes = |p: &str| add_slashes(p).split('/').count();
    let colons = |p: &str| p.split(':').count();
    slashes(b)
        .cmp(&slashes(a))
        .then_with(|| colons(a).cmp(&colons(b)))
}

/// Approximates `String.localeCompare`: punctuation, digits, then letters; case last.
fn locale_cmp(a: &str, b: &str) -> Ordering {
    let key = |c: char| {
        (
            if c.is_alphabetic() {
                2
            } else if c.is_numeric() {
                1
            } else {
                0
            },
            c.to_lowercase().next().unwrap_or(c),
        )
    };
    a.chars().map(key).cmp(b.chars().map(key)).then_with(|| {
        a.chars()
            .map(char::is_uppercase)
            .cmp(b.chars().map(char::is_uppercase))
    })
}

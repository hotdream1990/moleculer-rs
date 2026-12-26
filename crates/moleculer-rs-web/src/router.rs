// Ported from moleculer-web src/alias.js and the route and alias setup of src/index.js.

use std::{cmp::Ordering, sync::Arc, time::Duration};

use moleculer_rs_core::{CallOptions, Error, Value, json};

use crate::{
    Compression,
    alias::{self, Alias, add_slashes, normalize_path},
    auto_aliases, cors,
    errors::{ERR_UNABLE_DECODE_PARAM, bad_request},
    etag::Etag,
    multipart::BusboyConfig,
    on_error::OnError,
    pattern::{Mask, PathToRegexpOptions},
    query::decode_strict,
    rate_limit::RateLimiter,
    request::log_opt,
    settings::{
        AfterCall, Authenticate, Authorize, BeforeCall, BodyParsers, Cors, MappingPolicy,
        Middleware, RateLimit, RouteConfig, Settings,
    },
};

/// A route, compiled.
pub(crate) struct Route {
    pub name: Option<String>,
    pub path: String,
    pub match_options: PathToRegexpOptions,
    pub compression: Option<Compression>,
    pub restrict: bool,
    pub merge_params: bool,
    pub whitelist: Option<Vec<Mask>>,
    pub blacklist: Option<Vec<Mask>>,
    pub parsers: BodyParsers,
    pub call_options: Option<CallOptions>,
    pub cors: Option<Cors>,
    /// Limits counted before `authenticate`, and after `authorize` (those with `ctx_key`).
    pub limiters: Arc<[RateLimiter]>,
    pub before: Option<BeforeCall>,
    pub after: Option<AfterCall>,
    pub authenticate: Option<Authenticate>,
    pub authorize: Option<Authorize>,
    pub busboy: BusboyConfig,
    pub camel_case_names: bool,
    pub etag: Etag,
    pub middlewares: Vec<Middleware>,
    pub on_error: Option<OnError>,
    pub logging: bool,
    /// The receive window of the route, over the gateway's; see `RouteConfig::request_timeout`.
    pub request_timeout: Option<Duration>,
    /// Whether a hook of the route reads the params, body, alias and action of the request, so
    /// they are put into it.
    pub wants_req: bool,
}

/// Which routes a build logs the registration of (`logRouteRegistration`).
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Register {
    Nothing,
    All,
    /// The route made from the config at this index.
    One(usize),
}

/// The config of a route with its rate limit counters, which a rebuild of the router keeps.
#[derive(Clone)]
pub(crate) struct Config {
    pub route: RouteConfig,
    limiters: Arc<[RateLimiter]>,
}

impl Config {
    pub(crate) fn new(route: RouteConfig, settings: &Settings) -> Self {
        let limiters = limits(&route, settings)
            .cloned()
            .map(RateLimiter::new)
            .collect();
        Self { route, limiters }
    }
}

/// The limits that apply to a route.
fn limits<'a>(cfg: &'a RouteConfig, settings: &'a Settings) -> impl Iterator<Item = &'a RateLimit> {
    cfg.rate_limit
        .as_ref()
        .or(settings.rate_limit.as_ref())
        .into_iter()
        .chain(&cfg.rate_limits)
}

pub(crate) struct Router {
    pub routes: Vec<Route>,
    pub aliases: Vec<Alias>,
}

/// Path params of a matched alias.
pub(crate) type Params = Vec<(String, String)>;

impl Router {
    /// No routes: what a gateway whose routes do not compile serves.
    pub(crate) fn empty() -> Self {
        Self {
            routes: Vec::new(),
            aliases: Vec::new(),
        }
    }

    /// Compiles the routes; `services` is the `$node.services` list that auto aliases come from.
    pub(crate) fn build(
        settings: &Settings,
        configs: &[Config],
        services: &Value,
        register: Register,
    ) -> Result<Self, Error> {
        let log = |msg: &str| log_opt(settings.log_route_registration, msg);
        let mut routes: Vec<Route> = Vec::new();
        let mut aliases: Vec<Alias> = Vec::new();
        for (n, config) in configs.iter().enumerate() {
            let cfg = &config.route;
            let logged = register == Register::All || register == Register::One(n);
            if logged {
                log(&format!("Register route to '{}'", cfg.path));
            }
            let route = compile(config, settings, &full_path(settings, &cfg.path));
            let same = |r: &Route| {
                if r.name.is_some() && route.name.is_some() {
                    r.name == route.name
                } else {
                    r.path == route.path
                }
            };
            let idx = match routes.iter().position(same) {
                Some(i) => {
                    // At start this is a mistake in the settings; `addRoute` replaces on purpose.
                    if register == Register::All {
                        tracing::warn!("{}", replaced_message(&routes[i], &route));
                    }
                    aliases.retain(|a| a.route != i);
                    routes[i] = route;
                    i
                }
                None => {
                    routes.push(route);
                    routes.len() - 1
                }
            };
            let first = aliases.len();
            aliases.extend(alias::of_config(idx, &routes[idx].path, cfg)?);
            if logged {
                aliases[first..]
                    .iter()
                    .for_each(|a| log(&format!("  {}", a.describe())));
            }
            if cfg.auto_aliases {
                log(&format!(
                    "♻ Generate aliases for '{}' route...",
                    routes[idx].path
                ));
                let first = aliases.len();
                aliases.extend(auto_aliases::generate(idx, &routes[idx], services));
                aliases[first..]
                    .iter()
                    .for_each(|a| log(&format!("  {}", a.describe())));
            }
            if logged {
                log("");
            }
        }
        if !settings.optimize_order {
            return Ok(Self { routes, aliases });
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
        Ok(Self { routes, aliases })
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
                            Some(ERR_UNABLE_DECODE_PARAM),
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

/// The path a route is served under: its own below the global one.
pub(crate) fn full_path(settings: &Settings, path: &str) -> String {
    let global = settings
        .path
        .as_deref()
        .filter(|p| *p != "/")
        .unwrap_or_default();
    normalize_path(&format!("{}{path}", add_slashes(global)))
}

fn replaced_message(old: &Route, new: &Route) -> String {
    let same = match (&old.name, &new.name) {
        (Some(_), Some(name)) => format!("name '{name}'"),
        _ => format!("path '{}'", new.path),
    };
    format!(
        "A route replaces an earlier one with the same {same}: the aliases of the earlier route are dropped. To keep both, give each its own `name`."
    )
}

fn compile(config: &Config, settings: &Settings, path: &str) -> Route {
    let cfg = &config.route;
    let restrict = match cfg.mapping_policy {
        Some(policy) => policy == MappingPolicy::Restrict,
        None => !cfg.aliases.is_empty() || !cfg.specs.is_empty() || cfg.auto_aliases,
    };
    let limit_key = limits(cfg, settings).any(|l| l.key.is_some() || l.ctx_key.is_some());
    Route {
        name: cfg.name.clone(),
        path: path.to_owned(),
        match_options: cfg.path_to_regexp_options,
        compression: cfg.compression.or(settings.compression),
        restrict,
        merge_params: cfg.merge_params,
        whitelist: cfg.whitelist.clone(),
        blacklist: cfg.blacklist.clone(),
        parsers: cfg.body_parsers.clone(),
        call_options: cfg.call_options.clone(),
        cors: cors::resolve(settings.cors.as_ref(), cfg.cors.as_ref()),
        limiters: config.limiters.clone(),
        before: cfg.before.clone(),
        after: cfg.after.clone(),
        authenticate: cfg.authenticate.clone(),
        authorize: cfg.authorize.clone(),
        busboy: cfg.busboy_config.clone(),
        camel_case_names: cfg.camel_case_names,
        etag: cfg.etag.clone().unwrap_or_else(|| settings.etag.clone()),
        middlewares: settings
            .middlewares
            .iter()
            .chain(&cfg.middlewares)
            .cloned()
            .collect(),
        on_error: cfg.on_error.clone(),
        logging: cfg.logging,
        request_timeout: cfg.request_timeout,
        wants_req: cfg.before.is_some()
            || cfg.after.is_some()
            || cfg.authenticate.is_some()
            || cfg.authorize.is_some()
            || limit_key,
    }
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

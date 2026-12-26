// Helpers of a request: the URL, the `Request` hooks see, the rate limit key and logging.

use std::net::{IpAddr, SocketAddr};

use hyper::{HeaderMap, http::request::Parts};
use moleculer_rs_core::{Map, Value};
use tracing::Level;

use crate::settings::Request;

/// The rate limit key: the client address a reverse proxy put last in `X-Forwarded-For`, else
/// the peer address. Only the last entry is used: the proxy appends it, while the client can
/// send any text before it, so keying on the whole header lets a random value skip the limit.
/// With `trust_forwarded_for` off the header is ignored.
pub(crate) fn default_key(req: &Request, trust_forwarded_for: bool) -> Option<String> {
    let forwarded = trust_forwarded_for.then(|| last_forwarded(&req.headers));
    match forwarded.flatten() {
        Some(ip) => Some(ip.to_string()),
        None => req.remote_addr.map(|a| a.ip().to_string()),
    }
}

/// The last entry of `X-Forwarded-For`, when it is an IP address, with a port or not. Repeated
/// headers join with a comma, as in Node, so the last entry is the last one of the last line.
fn last_forwarded(headers: &HeaderMap) -> Option<IpAddr> {
    let line = headers.get_all("x-forwarded-for").iter().next_back()?;
    let last = line.to_str().ok()?.rsplit(',').next()?.trim();
    // Some proxies append the port as well.
    last.parse()
        .ok()
        .or_else(|| last.parse::<SocketAddr>().ok().map(|a| a.ip()))
}

pub(crate) fn log_at(level: Level, msg: &str) {
    match level {
        Level::ERROR => tracing::error!("{msg}"),
        Level::WARN => tracing::warn!("{msg}"),
        Level::INFO => tracing::info!("{msg}"),
        Level::DEBUG => tracing::debug!("{msg}"),
        Level::TRACE => tracing::trace!("{msg}"),
    }
}

/// Logs at `level`, if there is one.
pub(crate) fn log_opt(level: Option<Level>, msg: &str) {
    if let Some(level) = level {
        log_at(level, msg);
    }
}

/// Like `log_opt`, but builds the text only when something listens at `level`: the params of a
/// request can be large.
pub(crate) fn log_lazy(level: Option<Level>, msg: impl FnOnce() -> String) {
    if let Some(level) = level.filter(|&l| tracing::level_enabled!(l)) {
        log_at(level, &msg());
    }
}

/// What a request has collected so far: headers for the response, and the route it matched.
pub(crate) struct State {
    pub out: HeaderMap,
    pub route: Option<usize>,
}

/// The path without the trailing slash, and the query string.
pub(crate) fn split_url(parts: &Parts) -> (&str, Option<&str>) {
    let original = parts.uri.path_and_query().map_or("/", |p| p.as_str());
    let (path, qs) = match original.get(1..).and_then(|r| r.find('?')) {
        Some(i) => (&original[..i + 1], Some(&original[i + 2..])),
        None => (original, None),
    };
    let path = if path.len() > 1 {
        path.strip_suffix('/').unwrap_or(path)
    } else {
        path
    };
    (path, qs)
}

pub(crate) fn request_of(
    parts: &Parts,
    remote: Option<SocketAddr>,
    path: &str,
    query: Map<String, Value>,
    route: Option<String>,
) -> Request {
    let original = parts.uri.path_and_query().map_or("/", |p| p.as_str());
    // As moleculer-web: `req.url` drops the route path and always starts with `/`.
    let url = match route.as_deref() {
        Some(base) => {
            let rest = original.get(base.len()..).unwrap_or_default();
            if rest.starts_with('/') {
                rest.to_owned()
            } else {
                format!("/{rest}")
            }
        }
        None => original.to_owned(),
    };
    Request {
        method: parts.method.as_str().to_owned(),
        url,
        original_url: original.to_owned(),
        path: path.to_owned(),
        query,
        headers: parts.headers.clone(),
        remote_addr: remote,
        route: route.unwrap_or_default(),
        action: None,
        body: None,
        params: Value::Null,
        alias: None,
        action_props: Map::new(),
    }
}

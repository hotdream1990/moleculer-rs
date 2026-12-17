// Ported from moleculer-web src/index.js: the `rest` action, `routeHandler`, `aliasHandler`
// and `callAction`.

use std::{net::SocketAddr, sync::Arc, time::Instant};

use bytes::Bytes;
use hyper::{HeaderMap, body::Incoming, header::CONTENT_LENGTH, http::request::Parts};
use moleculer_rs_core::{Context, Error, Map, Value};
use tracing::Level;

use crate::{
    assets::{self, Assets},
    body, cors,
    errors::{call_error, not_found, plain_error, rate_limit_exceeded},
    multipart::{self, Upload},
    query::parse_query,
    response::{Resp, error_response, response, set_header},
    router::{AliasKind, Route, Router},
    settings::{Cors, Request, Settings},
    upload,
};

pub(crate) struct Gateway {
    router: Router,
    cors: Option<Cors>,
    log_params: Option<Level>,
    assets: Option<Assets>,
}

/// Where a request goes: the action, how the body reaches it, and the body itself.
struct Target<'a> {
    action: &'a str,
    defined: bool,
    kind: AliasKind,
    head: bool,
    body: Option<Incoming>,
}

impl Gateway {
    pub(crate) fn new(settings: &Settings) -> Self {
        Self {
            router: Router::build(settings),
            cors: settings.cors.clone(),
            log_params: settings.log_request_params,
            assets: settings.assets.clone(),
        }
    }

    /// Handles one request: always ends in a response, errors included.
    pub(crate) async fn rest(
        &self,
        ctx: &Context,
        parts: Parts,
        body: Incoming,
        remote: Option<SocketAddr>,
    ) -> Resp {
        let started = Instant::now();
        let mut out = HeaderMap::new();
        let id = ["x-correlation-id", "x-request-id"]
            .iter()
            .find_map(|h| parts.headers.get(*h))
            .and_then(|v| v.to_str().ok());
        set_header(
            &mut out,
            "X-Request-ID",
            &Value::String(id.map_or_else(|| ctx.request_id.to_string(), str::to_owned)),
        );
        let resp = match self.dispatch(ctx, &parts, body, remote, &mut out).await {
            Ok(Some(resp)) => resp,
            Ok(None) => match self.cors_step(self.cors.as_ref(), &parts, &mut out) {
                Ok(Some(resp)) => resp,
                Ok(None) => {
                    let served = match &self.assets {
                        Some(a) => assets::serve(a, &parts, out.clone()).await,
                        None => None,
                    };
                    served.unwrap_or_else(|| {
                        error_response(ctx.meta.to_map(), out, &not_found(None, None))
                    })
                }
                Err(err) => error_response(ctx.meta.to_map(), out, &err),
            },
            Err(err) => error_response(ctx.meta.to_map(), out, &err),
        };
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        tracing::info!(
            "<= {} {} {} [+{ms:.3} ms]",
            resp.status,
            parts.method,
            parts.uri
        );
        resp
    }

    async fn dispatch(
        &self,
        ctx: &Context,
        parts: &Parts,
        body: Incoming,
        remote: Option<SocketAddr>,
        out: &mut HeaderMap,
    ) -> Result<Option<Resp>, Error> {
        let original = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        let (path, qs) = match original.get(1..).and_then(|r| r.find('?')) {
            Some(i) => (&original[..i + 1], Some(&original[i + 2..])),
            None => (original, None),
        };
        let query = qs.map(parse_query).unwrap_or_default();
        let path = if path.len() > 1 {
            path.strip_suffix('/').unwrap_or(path)
        } else {
            path
        };
        let method = parts.method.as_str();
        let alias_method = match method {
            "OPTIONS" => parts
                .headers
                .get("access-control-request-method")
                .and_then(|m| m.to_str().ok())
                .unwrap_or("GET"),
            m => m,
        };
        let found = self.router.resolve(path, alias_method)?;
        let (route_idx, alias) = match found {
            Some((alias, params)) => (alias.route, Some((alias, params))),
            None => match self
                .router
                .routes
                .iter()
                .position(|r| path.starts_with(&r.path))
            {
                Some(i) => (i, None),
                None => return Ok(None),
            },
        };
        let route = &self.router.routes[route_idx];
        tracing::info!("=> {method} {original}");
        let mut body = Some(body);
        let parsed = if route.parsers.json.is_some() || route.parsers.urlencoded.is_some() {
            body::parse(&route.parsers, &parts.headers, &mut body).await?
        } else {
            None
        };
        if let Some(resp) = self.cors_step(route.cors.as_ref(), parts, out)? {
            return Ok(Some(resp));
        }
        // Resolve the action name; `~` stands for `$` in internal services.
        let tail = path.get(route.path.len()..).unwrap_or_default();
        let name = tail.strip_prefix('/').unwrap_or(tail).replacen('~', "$", 1);
        let merge = route.merge_params || name.starts_with('$');
        let mut params = Map::new();
        if merge {
            match parsed {
                Some(Value::Object(map)) => params = map,
                Some(Value::Array(items)) => params.extend(
                    items
                        .into_iter()
                        .enumerate()
                        .map(|(i, v)| (i.to_string(), v)),
                ),
                _ => {}
            }
            params.extend(query.clone());
        } else {
            params.extend(parsed.map(|b| ("body".to_owned(), b)));
            params.insert("query".into(), Value::Object(query.clone()));
        }
        let (action, defined, kind) = match alias {
            Some((alias, found)) => {
                match route.merge_params {
                    true => params.extend(found.into_iter().map(|(k, v)| (k, Value::String(v)))),
                    false => {
                        let found: Map<String, Value> = found
                            .into_iter()
                            .map(|(k, v)| (k, Value::String(v)))
                            .collect();
                        params.insert("params".into(), Value::Object(found));
                    }
                }
                (alias.action.clone(), true, alias.kind)
            }
            None if route.restrict || name.is_empty() => return Ok(None),
            None => (name.replace('/', "."), false, AliasKind::Call),
        };
        let req = Arc::new(Request {
            method: method.to_owned(),
            url: original.to_owned(),
            path: path.to_owned(),
            query,
            headers: parts.headers.clone(),
            remote_addr: remote,
            route: route.path.clone(),
            action: Some(action.clone()),
        });
        let head = parts.method == hyper::Method::HEAD;
        let target = Target {
            action: &action,
            defined,
            kind,
            head,
            body,
        };
        self.call(ctx, route, req, params, target, out)
            .await
            .map(Some)
    }

    /// CORS headers, and the answer of a preflight request.
    fn cors_step(
        &self,
        cors: Option<&Cors>,
        parts: &Parts,
        out: &mut HeaderMap,
    ) -> Result<Option<Resp>, Error> {
        let Some(cors) = cors else { return Ok(None) };
        cors::write(cors, &parts.headers, out)?;
        if !cors::is_preflight(parts.method.as_str(), &parts.headers) {
            return Ok(None);
        }
        let mut headers = std::mem::take(out);
        headers.insert(CONTENT_LENGTH, 0.into());
        Ok(Some(Resp {
            status: 204,
            reason: None,
            headers,
            body: Bytes::new().into(),
        }))
    }

    async fn call(
        &self,
        ctx: &Context,
        route: &Route,
        req: Arc<Request>,
        params: Map<String, Value>,
        target: Target<'_>,
        out: &mut HeaderMap,
    ) -> Result<Resp, Error> {
        let Target {
            action,
            defined,
            kind,
            head,
            body,
        } = target;
        let hidden = |masks: &Option<Vec<String>>| {
            masks
                .as_ref()
                .map(|m| m.iter().any(|mask| matches(action, mask)))
        };
        if hidden(&route.whitelist) == Some(false) || hidden(&route.blacklist) == Some(true) {
            return Err(Error::service_not_found(action, None));
        }
        if let Some(limiter) = &route.limiter {
            let key = match &limiter.opts.key {
                Some(key) => key(&req),
                None => default_key(&req),
            };
            if let Some(key) = key.filter(|k| !k.is_empty()) {
                let (count, reset) = limiter.store.inc(&key);
                let remaining = limiter.opts.limit as i64 - count as i64;
                if limiter.opts.headers {
                    set_header(out, "X-Rate-Limit-Limit", &limiter.opts.limit.into());
                    set_header(out, "X-Rate-Limit-Remaining", &remaining.max(0).into());
                    set_header(out, "X-Rate-Limit-Reset", &(reset as u64).into());
                }
                if remaining < 0 {
                    return Err(rate_limit_exceeded());
                }
            }
        }
        let mut params = Value::Object(params);
        if let Some(before) = &route.before {
            params = before(ctx.clone(), req.clone(), params).await?;
        }
        if let Some(authenticate) = &route.authenticate {
            let user = authenticate(ctx.clone(), req.clone()).await?;
            ctx.meta.insert("user", user.unwrap_or(Value::Null));
        }
        if let Some(authorize) = &route.authorize {
            authorize(ctx.clone(), req.clone()).await?;
        }
        if let Some(level) = self.log_params {
            log_at(
                level,
                &format!("   Call '{action}' action, params: {params}"),
            );
        }
        let opts = route.call_options.clone().unwrap_or_default();
        let result = match (kind, params) {
            (AliasKind::Multipart, Value::Object(map)) => {
                let up = Upload {
                    ctx,
                    action,
                    defined,
                    params: &map,
                    opts: &opts,
                    config: &route.busboy,
                };
                multipart::handle(up, &req.headers, body).await
            }
            (AliasKind::Multipart, _) => Err(plain_error("Multipart params must be an object")),
            (AliasKind::Stream, params) => {
                upload::call_stream(ctx, action, params, opts, body).await
            }
            (AliasKind::Call, params) => ctx.call_with(action, params, opts).await,
        };
        let mut data = result.map_err(|err| call_error(err, action, defined))?;
        if let Some(after) = &route.after {
            data = after(ctx.clone(), req, data).await?;
        }
        Ok(response(
            ctx.meta.to_map(),
            head,
            std::mem::take(out),
            &data,
        ))
    }
}

/// `X-Forwarded-For`, else the client address.
fn default_key(req: &Request) -> Option<String> {
    let forwarded = req
        .headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .filter(|v| !v.is_empty());
    forwarded
        .map(str::to_owned)
        .or_else(|| req.remote_addr.map(|a| a.ip().to_string()))
}

fn log_at(level: Level, msg: &str) {
    match level {
        Level::ERROR => tracing::error!("{msg}"),
        Level::WARN => tracing::warn!("{msg}"),
        Level::INFO => tracing::info!("{msg}"),
        Level::DEBUG => tracing::debug!("{msg}"),
        Level::TRACE => tracing::trace!("{msg}"),
    }
}

/// Moleculer's action name matching: `?` one char, `*` one segment, `**` anything.
fn matches(text: &str, pattern: &str) -> bool {
    if !pattern.contains(['*', '?']) {
        return text == pattern;
    }
    glob(text.as_bytes(), pattern.as_bytes())
}

fn glob(t: &[u8], p: &[u8]) -> bool {
    match p {
        [] => t.is_empty(),
        [b'*', b'*', rest @ ..] => (0..=t.len()).any(|i| glob(&t[i..], rest)),
        [b'*', rest @ ..] => (0..=t.len()).any(|i| glob(&t[i..], rest) && !t[..i].contains(&b'.')),
        [b'?', rest @ ..] => !t.is_empty() && glob(&t[1..], rest),
        [c, rest @ ..] => t.first() == Some(c) && glob(&t[1..], rest),
    }
}

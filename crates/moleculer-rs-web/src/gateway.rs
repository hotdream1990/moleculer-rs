// Ported from moleculer-web src/index.js: the `rest` action, `routeHandler`, `aliasHandler`
// and `callAction`.

mod call;
mod routes;

use std::{
    borrow::Cow,
    net::SocketAddr,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use bytes::Bytes;
use hyper::{HeaderMap, header::CONTENT_LENGTH, http::request::Parts};
use moleculer_rs_core::{CallOptions, Context, Error, Map, Value};

use crate::{
    alias::Alias,
    assets::{self, Assets, Served},
    body, camel, compress, cors,
    errors::not_found,
    hooks::{self, Ended},
    pattern::Mask,
    query::parse_query,
    request::{State, log_lazy, request_of, split_url},
    request_body::RequestBody,
    response::{Resp, error_response, set_header},
    router::{Config, Register, Router},
    settings::{Cors, MiddlewareCall, RouteConfig, Settings},
};

pub(crate) struct Gateway {
    settings: Settings,
    router: RwLock<Arc<Router>>,
    /// The route configs in use: those of the settings, plus `addRoute`, minus `removeRoute`.
    configs: RwLock<Vec<Config>>,
    /// The last `$node.services` list the auto aliases were made from.
    services: RwLock<Value>,
    /// Why the routes of the settings did not compile; the gateway fails to start.
    init_error: Option<Error>,
    cors: Option<Cors>,
    assets: Option<Assets>,
}

/// The route of a gateway with none configured: it serves every published action, except the
/// internal services (`$node.*`, `$services`, ...), which would give away the process arguments,
/// host name and addresses to anyone. A configured route serves what it is told to.
fn default_route() -> RouteConfig {
    let mut route = RouteConfig::new("/");
    route.blacklist = Some(vec![Mask::test(|name| name.starts_with('$'))]);
    route
}

/// Where a request goes: the action, how the body reaches it, and the body itself.
struct Target<'a> {
    action: &'a str,
    /// The matched alias; none for an action named in the URL.
    alias: Option<&'a Alias>,
    head: bool,
    body: Option<RequestBody>,
    /// When the body must be fully received (`requestTimeout`).
    deadline: Option<Instant>,
    /// Whether the request carries the params, body, alias and action for the hooks.
    wants: bool,
}

impl Gateway {
    pub(crate) fn new(settings: &Settings) -> Self {
        let routes = match settings.routes.is_empty() {
            true => vec![default_route()],
            false => settings.routes.clone(),
        };
        let configs: Vec<Config> = routes
            .into_iter()
            .map(|route| Config::new(route, settings))
            .collect();
        let (router, init_error) =
            match Router::build(settings, &configs, &Value::Null, Register::All) {
                Ok(router) => (router, None),
                Err(err) => (Router::empty(), Some(err)),
            };
        Self {
            settings: settings.clone(),
            router: RwLock::new(Arc::new(router)),
            configs: RwLock::new(configs),
            services: RwLock::new(Value::Null),
            init_error,
            cors: settings.cors.clone(),
            assets: settings.assets.clone(),
        }
    }

    /// Options of the root call of a request.
    pub(crate) fn root_call_options(&self) -> CallOptions {
        self.settings.root_call_options.clone().unwrap_or_default()
    }

    /// Handles one request: always ends in a response, errors included.
    pub(crate) async fn rest(
        &self,
        ctx: &Context,
        parts: Parts,
        body: RequestBody,
        remote: Option<SocketAddr>,
    ) -> Resp {
        let started = Instant::now();
        let router = self.router();
        let mut st = State {
            out: HeaderMap::new(),
            route: None,
        };
        set_header(
            &mut st.out,
            "X-Request-ID",
            &Value::String(ctx.request_id.to_string()),
        );
        let found = self
            .dispatch(&router, ctx, &parts, body, remote, &mut st)
            .await;
        let logging = st.route.is_none_or(|i| router.routes[i].logging);
        let mut compression = st
            .route
            .map_or(self.settings.compression, |i| router.routes[i].compression);
        let resp = match found {
            Ok(Some(resp)) => resp,
            Ok(None) => match self.cors_step(
                self.cors.as_ref(),
                (parts.method.as_str(), &parts.headers),
                &mut st.out,
            ) {
                Ok(Some(resp)) => resp,
                Ok(None) => {
                    let base = st.route.map(|i| router.routes[i].path.as_str());
                    let served = match &self.assets {
                        Some(a) => {
                            let of_files = a.options.compression.or(self.settings.compression);
                            let served =
                                assets::serve(a, &parts, st.out.clone(), base, of_files).await;
                            if matches!(served, Served::Hit(_)) {
                                compression = of_files;
                            }
                            served
                        }
                        None => Served::Miss(st.out.clone()),
                    };
                    match served {
                        Served::Hit(resp) => resp,
                        Served::Miss(out) => {
                            st.out = out;
                            self.fail(&router, ctx, (&parts, remote), st, not_found(None, None))
                        }
                        Served::Refused(err, out) => {
                            st.out = out;
                            self.failed(&router, ctx, (&parts, remote), st, err)
                        }
                    }
                }
                Err(err) => self.failed(&router, ctx, (&parts, remote), st, err),
            },
            Err(err) => self.failed(&router, ctx, (&parts, remote), st, err),
        };
        let resp = compress::apply(resp, compression, &parts.method, &parts.headers).await;
        if logging {
            log_lazy(self.settings.log_response, || {
                let ms = started.elapsed().as_secs_f64() * 1000.0;
                let time = match ms > 1000.0 {
                    true => format!("[+{:.3} s]", ms / 1000.0),
                    false => format!("[+{ms:.3} ms]"),
                };
                let path = parts.uri.path();
                format!("<= {} {} {path} {time}", resp.status, parts.method)
            });
        }
        resp
    }

    /// `errorHandler`: logs the error (a 4xx one only when asked), then answers it.
    fn failed(
        &self,
        router: &Router,
        ctx: &Context,
        req: (&Parts, Option<SocketAddr>),
        st: State,
        err: Error,
    ) -> Resp {
        if self.settings.log_4xx_responses || !(400..500).contains(&err.code) {
            let data = err.data.as_ref().map(Value::to_string).unwrap_or_default();
            let (method, path) = (&req.0.method, req.0.uri.path());
            tracing::error!(
                "   Request error! {method} {path} {} : {}\nData: {data}",
                err.name,
                err.message
            );
        }
        self.fail(router, ctx, req, st, err)
    }

    /// The error response: from the `onError` hook of the route or the settings, else default.
    fn fail(
        &self,
        router: &Router,
        ctx: &Context,
        (parts, remote): (&Parts, Option<SocketAddr>),
        st: State,
        err: Error,
    ) -> Resp {
        let route = st.route.map(|i| &router.routes[i]);
        let hook = route
            .and_then(|r| r.on_error.as_ref())
            .or(self.settings.on_error.as_ref());
        if let Some(hook) = hook {
            let (path, qs) = split_url(parts);
            let query = qs
                .map(|qs| parse_query(qs, &self.settings.qs_options))
                .unwrap_or_default();
            let req = request_of(parts, remote, path, query, route.map(|r| r.path.clone()));
            if let Some(reply) = hook(&req, &err) {
                return reply.into_resp(st.out);
            }
        }
        error_response(ctx.meta.to_map(), st.out, &err)
    }

    async fn dispatch(
        &self,
        router: &Router,
        ctx: &Context,
        parts: &Parts,
        body: RequestBody,
        remote: Option<SocketAddr>,
        st: &mut State,
    ) -> Result<Option<Resp>, Error> {
        let (path, qs) = split_url(parts);
        let query = qs
            .map(|qs| parse_query(qs, &self.settings.qs_options))
            .unwrap_or_default();
        let method = parts.method.as_str();
        let alias_method = match method {
            "OPTIONS" => parts
                .headers
                .get("access-control-request-method")
                .and_then(|m| m.to_str().ok())
                .unwrap_or("GET"),
            m => m,
        };
        let found = router.resolve(path, alias_method)?;
        let (route_idx, alias) = match found {
            Some((alias, params)) => (alias.route, Some((alias, params))),
            None => match router.routes.iter().position(|r| path.starts_with(&r.path)) {
                Some(i) => (i, None),
                None => return Ok(None),
            },
        };
        let route = &router.routes[route_idx];
        st.route = Some(route_idx);
        if route.logging {
            log_lazy(self.settings.log_request, || {
                // The query string can hold tokens: it is not logged.
                format!("=> {method} {}", parts.uri.path())
            });
        }
        let deadline = match route.request_timeout {
            None => body::deadline(parts),
            Some(window) => self.route_deadline(window, parts),
        };
        let mut body = Some(body.until(deadline));
        let parsed = if route.parsers.any() {
            body::parse(&route.parsers, &parts.headers, &mut body, deadline).await?
        } else {
            None
        };
        let raw = parsed.is_some()
            && route.parsers.raw.is_some()
            && body::takes_raw(&route.parsers, &parts.headers);
        let mut query = query;
        let mut parsed = parsed;
        let mut headers = Cow::Borrowed(&parts.headers);
        if !route.middlewares.is_empty() {
            let call = MiddlewareCall {
                ctx: ctx.clone(),
                req: request_of(parts, remote, path, query, Some(route.path.clone())),
                body: parsed,
                response_headers: st.out.clone(),
            };
            match hooks::run(&route.middlewares, call, &mut st.out).await? {
                Ended::Answered(resp) => return Ok(Some(resp)),
                Ended::Next(call) => {
                    let call = *call;
                    st.out = call.response_headers;
                    query = call.req.query;
                    parsed = call.body;
                    headers = Cow::Owned(call.req.headers);
                }
            }
        }
        if let Some(resp) = self.cors_step(
            route.cors.as_ref(),
            (parts.method.as_str(), &headers),
            &mut st.out,
        )? {
            return Ok(Some(resp));
        }
        // `OPTIONS` asks about a resource and runs nothing, also without the preflight headers.
        // moleculer-web calls the action of the `GET` alias here.
        if parts.method == hyper::Method::OPTIONS {
            return Ok(Some(no_content(&mut st.out)));
        }
        // Resolve the action name; the special char stands for `$` in internal services.
        let tail = path.get(route.path.len()..).unwrap_or_default();
        let name = tail.strip_prefix('/').unwrap_or(tail).replacen(
            &self.settings.internal_service_special_char,
            "$",
            1,
        );
        let merge = route.merge_params || name.starts_with('$');
        // Hooks that read the request get the params, body and alias: only then they are copied.
        let wants = route.wants_req || alias.as_ref().is_some_and(|(a, _)| a.runs_hooks());
        let req_body = if wants { parsed.clone() } else { None };
        let req_alias = alias.as_ref().filter(|_| wants).map(|(a, _)| a.describe());
        let mut params = Map::new();
        if merge {
            match parsed {
                // A Node.js Buffer is merged as its indexes.
                Some(Value::Object(mut map))
                    if raw
                        && map.get("type").and_then(Value::as_str) == Some("Buffer")
                        && map.get("data").is_some_and(Value::is_array) =>
                {
                    if let Some(Value::Array(bytes)) = map.remove("data") {
                        params.extend(
                            bytes
                                .into_iter()
                                .enumerate()
                                .map(|(i, v)| (i.to_string(), v)),
                        );
                    }
                }
                // `Object.assign` sets the prototype for `__proto__`, so that key never gets through.
                Some(Value::Object(mut map)) => {
                    map.remove("__proto__");
                    params = map;
                }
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
        let (action, alias) = match alias {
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
                (alias.action.clone().unwrap_or_default(), Some(alias))
            }
            None if route.restrict || name.is_empty() => return Ok(None),
            None => {
                let action = name.replace('/', ".");
                let action = match route.camel_case_names {
                    true => camel::action_name(&action),
                    false => action,
                };
                (action, None)
            }
        };
        let mut req = request_of(parts, remote, path, query, Some(route.path.clone()));
        if let Cow::Owned(changed) = headers {
            req.headers = changed;
        }
        req.action = Some(action.clone()).filter(|a| !a.is_empty());
        if wants {
            req.body = req_body;
            req.params = Value::Object(params.clone());
            req.alias = req_alias;
        }
        let target = Target {
            action: &action,
            alias,
            head: parts.method == hyper::Method::HEAD,
            body,
            deadline,
            wants,
        };
        self.call(ctx, route, req, params, target, &mut st.out)
            .await
            .map(Some)
    }

    /// When a route with its own `request_timeout` must have the request: `window` from the
    /// start of the gateway's own window, none for zero. Off the path of a route without one.
    #[cold]
    fn route_deadline(&self, window: Duration, parts: &Parts) -> Option<Instant> {
        if window.is_zero() {
            return None;
        }
        // The server sets the start plus the gateway's window; without a gateway window the
        // start is not kept, and the route is matched a moment after it.
        let start = body::deadline(parts)
            .and_then(|at| at.checked_sub(self.settings.request_timeout))
            .unwrap_or_else(Instant::now);
        start.checked_add(window)
    }

    /// CORS headers, and the answer of a preflight request.
    fn cors_step(
        &self,
        cors: Option<&Cors>,
        (method, headers): (&str, &HeaderMap),
        out: &mut HeaderMap,
    ) -> Result<Option<Resp>, Error> {
        if let Some(cors) = cors {
            cors::write(cors, headers, out)?;
        }
        // A preflight only asks whether a call is allowed and never makes it, with or without
        // CORS options. Without them it gets no `Access-Control-*` headers: the browser refuses.
        if !cors::is_preflight(method, headers) {
            return Ok(None);
        }
        Ok(Some(no_content(out)))
    }
}

/// An empty 204 with the headers gathered so far.
fn no_content(out: &mut HeaderMap) -> Resp {
    let mut headers = std::mem::take(out);
    headers.insert(CONTENT_LENGTH, 0.into());
    Resp {
        status: 204,
        reason: None,
        headers,
        body: Bytes::new().into(),
    }
}

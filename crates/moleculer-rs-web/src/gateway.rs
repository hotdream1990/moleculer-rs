// Ported from moleculer-web src/index.js: the `rest` action, `routeHandler`, `aliasHandler`
// and `callAction`.

use std::{
    net::SocketAddr,
    sync::{Arc, RwLock},
    time::Instant,
};

use bytes::Bytes;
use hyper::{HeaderMap, body::Incoming, header::CONTENT_LENGTH, http::request::Parts};
use moleculer_rs_core::{CallOptions, Context, Error, Map, Stream, Value, Visibility};

use crate::{
    alias::AliasKind,
    assets::{self, Assets, Served},
    body, camel, cors,
    errors::{call_error, not_found, plain_error},
    multipart::{self, Upload},
    pattern::{Mask, any_match},
    query::parse_query,
    request::{State, log_at, log_opt, request_of, split_url},
    response::{Reply, Resp, Schema, error_response, response, set_header},
    router::{Register, Route, Router},
    settings::{AliasFn, Cors, Flow, MiddlewareCall, Request, RouteConfig, Settings},
    upload,
};

pub(crate) struct Gateway {
    settings: Settings,
    router: RwLock<Arc<Router>>,
    /// The route configs in use: those of the settings, plus `addRoute`, minus `removeRoute`.
    configs: RwLock<Vec<RouteConfig>>,
    /// The last `$node.services` list the auto aliases were made from.
    services: RwLock<Value>,
    cors: Option<Cors>,
    assets: Option<Assets>,
}

/// Where a request goes: the action, how the body reaches it, and the body itself.
struct Target<'a> {
    action: &'a str,
    handler: Option<AliasFn>,
    defined: bool,
    kind: AliasKind,
    head: bool,
    /// The matched alias as moleculer-web prints it.
    alias: Option<String>,
    body: Option<Incoming>,
    /// When the body must be fully received (`requestTimeout`).
    deadline: Option<Instant>,
}

impl Gateway {
    pub(crate) fn new(settings: &Settings) -> Self {
        let configs = match settings.routes.is_empty() {
            true => vec![RouteConfig::new("/")],
            false => settings.routes.clone(),
        };
        let router = Router::build(settings, &configs, &Value::Null, Register::All);
        Self {
            settings: settings.clone(),
            router: RwLock::new(Arc::new(router)),
            configs: RwLock::new(configs),
            services: RwLock::new(Value::Null),
            cors: settings.cors.clone(),
            assets: settings.assets.clone(),
        }
    }

    /// The routes and aliases in use.
    pub(crate) fn router(&self) -> Arc<Router> {
        self.router
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Whether any route builds its aliases from the actions' `rest` property.
    pub(crate) fn has_auto_aliases(&self) -> bool {
        self.configs().iter().any(|r| r.auto_aliases)
    }

    fn configs(&self) -> std::sync::RwLockReadGuard<'_, Vec<RouteConfig>> {
        self.configs.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Rebuilds the routes with the auto aliases of a `$node.services` list.
    pub(crate) fn rebuild(&self, services: &Value) {
        *self.services.write().unwrap_or_else(|e| e.into_inner()) = services.clone();
        self.install(services, Register::Nothing);
    }

    fn install(&self, services: &Value, register: Register) {
        let router = Router::build(&self.settings, &self.configs(), services, register);
        *self.router.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(router);
    }

    /// `addRoute`: replaces the route of the same name or path, else adds it.
    pub(crate) fn add_route(&self, cfg: RouteConfig, to_bottom: bool) {
        let at = {
            let mut configs = self.configs.write().unwrap_or_else(|e| e.into_inner());
            let same = |r: &RouteConfig| match (&r.name, &cfg.name) {
                (Some(a), Some(b)) => a == b,
                _ => r.path == cfg.path,
            };
            match configs.iter().position(same) {
                Some(i) => {
                    configs[i] = cfg;
                    i
                }
                None if to_bottom => {
                    configs.push(cfg);
                    configs.len() - 1
                }
                None => {
                    configs.insert(0, cfg);
                    0
                }
            }
        };
        let services = self.services.read().unwrap_or_else(|e| e.into_inner());
        self.install(&services, Register::One(at));
    }

    /// `removeRoute`: by name when given, else by path. Tells whether a route was removed.
    pub(crate) fn remove_route(&self, name: Option<&str>, path: Option<&str>) -> bool {
        let removed = {
            let mut configs = self.configs.write().unwrap_or_else(|e| e.into_inner());
            let found = configs.iter().position(|r| match name {
                Some(n) => r.name.as_deref() == Some(n),
                None => path == Some(r.path.as_str()),
            });
            found.map(|i| configs.remove(i)).is_some()
        };
        if removed {
            let services = self.services.read().unwrap_or_else(|e| e.into_inner());
            self.install(&services, Register::Nothing);
        }
        removed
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
        body: Incoming,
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
        let resp = match found {
            Ok(Some(resp)) => resp,
            Ok(None) => match self.cors_step(
                self.cors.as_ref(),
                (parts.method.as_str(), &parts.headers),
                &mut st.out,
            ) {
                Ok(Some(resp)) => resp,
                Ok(None) => {
                    let served = match &self.assets {
                        Some(a) => assets::serve(a, &parts, st.out.clone()).await,
                        None => Served::Miss(st.out.clone()),
                    };
                    match served {
                        Served::Hit(resp) => resp,
                        Served::Miss(out) => {
                            st.out = out;
                            self.fail(&router, ctx, (&parts, remote), st, not_found(None, None))
                        }
                    }
                }
                Err(err) => self.failed(&router, ctx, (&parts, remote), st, err),
            },
            Err(err) => self.failed(&router, ctx, (&parts, remote), st, err),
        };
        if logging {
            let ms = started.elapsed().as_secs_f64() * 1000.0;
            let time = match ms > 1000.0 {
                true => format!("[+{:.3} s]", ms / 1000.0),
                false => format!("[+{ms:.3} ms]"),
            };
            let original = parts.uri.path_and_query().map_or("/", |p| p.as_str());
            let line = format!("<= {} {} {original} {time}", resp.status, parts.method);
            log_opt(self.settings.log_response, &line);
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
            tracing::error!(
                "   Request error! {} : {}\nData: {data}",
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
            let query = qs.map(parse_query).unwrap_or_default();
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
        body: Incoming,
        remote: Option<SocketAddr>,
        st: &mut State,
    ) -> Result<Option<Resp>, Error> {
        let original = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        let (path, qs) = split_url(parts);
        let query = qs.map(parse_query).unwrap_or_default();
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
            log_opt(
                self.settings.log_request,
                &format!("=> {method} {original}"),
            );
        }
        let mut body = Some(body);
        let parsed = if route.parsers.any() {
            body::parse(
                &route.parsers,
                &parts.headers,
                &mut body,
                body::deadline(parts),
            )
            .await?
        } else {
            None
        };
        let mut query = query;
        let mut parsed = parsed;
        let mut headers = std::borrow::Cow::Borrowed(&parts.headers);
        if !route.middlewares.is_empty() {
            let mut call = MiddlewareCall {
                ctx: ctx.clone(),
                req: request_of(parts, remote, path, query, Some(route.path.clone())),
                body: parsed,
                response_headers: st.out.clone(),
            };
            for middleware in &route.middlewares {
                match middleware(call).await? {
                    Flow::Next(next) => call = next,
                    Flow::Reply(last, reply) => {
                        return Ok(Some(reply.into_resp(last.response_headers)));
                    }
                }
            }
            st.out = call.response_headers;
            query = call.req.query;
            parsed = call.body;
            headers = std::borrow::Cow::Owned(call.req.headers);
        }
        if let Some(resp) = self.cors_step(
            route.cors.as_ref(),
            (parts.method.as_str(), &headers),
            &mut st.out,
        )? {
            return Ok(Some(resp));
        }
        // Resolve the action name; the special char stands for `$` in internal services.
        let tail = path.get(route.path.len()..).unwrap_or_default();
        let name = tail.strip_prefix('/').unwrap_or(tail).replacen(
            &self.settings.internal_service_special_char,
            "$",
            1,
        );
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
        let label = alias.as_ref().map(|(a, _)| a.describe());
        let (action, handler, defined, kind) = match alias {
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
                let action = alias.action.clone().unwrap_or_default();
                (action, alias.handler.clone(), true, alias.kind)
            }
            None if route.restrict || name.is_empty() => return Ok(None),
            None => {
                let action = name.replace('/', ".");
                let action = match route.camel_case_names {
                    true => camel::action_name(&action),
                    false => action,
                };
                (action, None, false, AliasKind::Call)
            }
        };
        let mut req = request_of(parts, remote, path, query, Some(route.path.clone()));
        if let std::borrow::Cow::Owned(changed) = headers {
            req.headers = changed;
        }
        req.action = Some(action.clone()).filter(|a| !a.is_empty());
        let req = Arc::new(req);
        let head = parts.method == hyper::Method::HEAD;
        let target = Target {
            action: &action,
            handler,
            defined,
            kind,
            head,
            alias: label,
            body,
            deadline: body::deadline(parts),
        };
        self.call(ctx, route, req, params, target, &mut st.out)
            .await
            .map(Some)
    }

    /// CORS headers, and the answer of a preflight request.
    fn cors_step(
        &self,
        cors: Option<&Cors>,
        (method, headers): (&str, &HeaderMap),
        out: &mut HeaderMap,
    ) -> Result<Option<Resp>, Error> {
        let Some(cors) = cors else { return Ok(None) };
        cors::write(cors, headers, out)?;
        if !cors::is_preflight(method, headers) {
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
            handler,
            defined,
            kind,
            head,
            alias,
            body,
            deadline,
        } = target;
        // Function aliases have no action to check.
        let blocked = |masks: &Option<Vec<Mask>>, want: bool| {
            !action.is_empty() && masks.as_ref().is_some_and(|m| any_match(m, action) == want)
        };
        if blocked(&route.whitelist, false) || blocked(&route.blacklist, true) {
            return Err(Error::service_not_found(action, None));
        }
        if let Some(limiter) = &route.limiter {
            limiter.hit(&req, out)?;
        }
        // An action that is not published is not found; a custom property may shape the response.
        let mut schema = Schema::default();
        if handler.is_none() && !action.is_empty() {
            let found = ctx
                .broker
                .with_action(action, |d| (d.visibility, Schema::of(&d.props)));
            if let Some((visibility, own)) = found {
                if visibility != Visibility::Published {
                    return Err(Error::service_not_found(action, None));
                }
                schema = own;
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
        if route.logging {
            let call = match (&handler, &alias) {
                (Some(_), Some(label)) => {
                    Some(format!("   Call custom function in '{label}' alias"))
                }
                _ if !action.is_empty() => Some(format!("   Call '{action}' action")),
                _ => None,
            };
            if let Some(line) = call {
                log_opt(self.settings.log_request, &line);
            }
            if !action.is_empty() {
                log_opt(
                    self.settings.log_request_params,
                    &format!("   Params: {params}"),
                );
            }
        }
        let opts = route.call_options.clone().unwrap_or_default();
        let result: Result<(Value, Option<Stream>), Error> = match (&handler, kind, params) {
            (Some(run), _, params) => run(ctx.clone(), req.clone(), params)
                .await
                .map(|v| (v, None)),
            (None, AliasKind::Multipart, Value::Object(map)) => {
                let up = Upload {
                    ctx,
                    action,
                    defined,
                    params: &map,
                    opts: &opts,
                    config: &route.busboy,
                };
                multipart::handle(up, &req.headers, body, deadline)
                    .await
                    .map(|v| (v, None))
            }
            (None, AliasKind::Multipart, _) => {
                Err(plain_error("Multipart params must be an object"))
            }
            (None, AliasKind::Stream, params) => {
                upload::call_stream(ctx, action, params, opts, body, deadline).await
            }
            (None, AliasKind::Call, params) => ctx.call_with_stream(action, params, opts).await,
        };
        let (mut data, stream) = result.map_err(|err| call_error(err, action, defined))?;
        if let (Some(after), None, None) = (&route.after, &handler, &stream) {
            data = after(ctx.clone(), req.clone(), data).await?;
        }
        if let (true, Some(level)) = (route.logging, self.settings.log_response_data) {
            log_at(level, &format!("  Data: {data}"));
        }
        let reply = Reply {
            head,
            etag: &route.etag,
            req: &req.headers,
            schema,
            stream,
        };
        Ok(response(
            ctx.meta.to_map(),
            std::mem::take(out),
            &data,
            reply,
        ))
    }
}

// Ported from moleculer-web src/index.js: the `rest` action, `routeHandler`, `aliasHandler`
// and `callAction`.

use std::{
    net::SocketAddr,
    sync::{Arc, RwLock},
    time::Instant,
};

use bytes::Bytes;
use hyper::{HeaderMap, body::Incoming, header::CONTENT_LENGTH, http::request::Parts};
use moleculer_rs_core::{CallOptions, Context, Error, Map, Value};
use tracing::Level;

use crate::{
    alias::AliasKind,
    assets::{self, Assets},
    body, camel, cors,
    errors::{call_error, not_found, plain_error},
    multipart::{self, Upload},
    pattern::any_match,
    query::parse_query,
    request::{State, log_at, request_of, split_url},
    response::{Resp, error_response, response, set_header},
    router::{Route, Router},
    settings::{AliasFn, Cors, Request, Settings},
    upload,
};

pub(crate) struct Gateway {
    settings: Settings,
    router: RwLock<Arc<Router>>,
    cors: Option<Cors>,
    log_params: Option<Level>,
    assets: Option<Assets>,
}

/// Where a request goes: the action, how the body reaches it, and the body itself.
struct Target<'a> {
    action: &'a str,
    handler: Option<AliasFn>,
    defined: bool,
    kind: AliasKind,
    head: bool,
    body: Option<Incoming>,
}

impl Gateway {
    pub(crate) fn new(settings: &Settings) -> Self {
        Self {
            settings: settings.clone(),
            router: RwLock::new(Arc::new(Router::build(settings, &Value::Null))),
            cors: settings.cors.clone(),
            log_params: settings.log_request_params,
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
        self.settings.routes.iter().any(|r| r.auto_aliases)
    }

    /// Rebuilds the routes with the auto aliases of a `$node.services` list.
    pub(crate) fn rebuild(&self, services: &Value) {
        let router = Arc::new(Router::build(&self.settings, services));
        *self.router.write().unwrap_or_else(|e| e.into_inner()) = router;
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
        let id = ["x-correlation-id", "x-request-id"]
            .iter()
            .find_map(|h| parts.headers.get(*h))
            .and_then(|v| v.to_str().ok());
        set_header(
            &mut st.out,
            "X-Request-ID",
            &Value::String(id.map_or_else(|| ctx.request_id.to_string(), str::to_owned)),
        );
        let found = self
            .dispatch(&router, ctx, &parts, body, remote, &mut st)
            .await;
        let resp = match found {
            Ok(Some(resp)) => resp,
            Ok(None) => match self.cors_step(self.cors.as_ref(), &parts, &mut st.out) {
                Ok(Some(resp)) => resp,
                Ok(None) => {
                    let served = match &self.assets {
                        Some(a) => assets::serve(a, &parts, st.out.clone()).await,
                        None => None,
                    };
                    match served {
                        Some(resp) => resp,
                        None => {
                            self.fail(&router, ctx, (&parts, remote), st, not_found(None, None))
                        }
                    }
                }
                Err(err) => self.fail(&router, ctx, (&parts, remote), st, err),
            },
            Err(err) => self.fail(&router, ctx, (&parts, remote), st, err),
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
        tracing::info!("=> {method} {original}");
        let mut body = Some(body);
        let parsed = if route.parsers.json.is_some() || route.parsers.urlencoded.is_some() {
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
        if let Some(resp) = self.cors_step(route.cors.as_ref(), parts, &mut st.out)? {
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
        req.action = Some(action.clone()).filter(|a| !a.is_empty());
        let req = Arc::new(req);
        let head = parts.method == hyper::Method::HEAD;
        let target = Target {
            action: &action,
            handler,
            defined,
            kind,
            head,
            body,
        };
        self.call(ctx, route, req, params, target, &mut st.out)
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
            handler,
            defined,
            kind,
            head,
            body,
        } = target;
        // Function aliases have no action to check.
        let blocked = |masks: &Option<Vec<String>>, want: bool| {
            !action.is_empty() && masks.as_ref().is_some_and(|m| any_match(m, action) == want)
        };
        if blocked(&route.whitelist, false) || blocked(&route.blacklist, true) {
            return Err(Error::service_not_found(action, None));
        }
        if let Some(limiter) = &route.limiter {
            limiter.hit(&req, out)?;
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
        if let (Some(level), false) = (self.log_params, action.is_empty()) {
            log_at(
                level,
                &format!("   Call '{action}' action, params: {params}"),
            );
        }
        let opts = route.call_options.clone().unwrap_or_default();
        let result = match (&handler, kind, params) {
            (Some(run), _, params) => run(ctx.clone(), req.clone(), params).await,
            (None, AliasKind::Multipart, Value::Object(map)) => {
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
            (None, AliasKind::Multipart, _) => {
                Err(plain_error("Multipart params must be an object"))
            }
            (None, AliasKind::Stream, params) => {
                upload::call_stream(ctx, action, params, opts, body).await
            }
            (None, AliasKind::Call, params) => ctx.call_with(action, params, opts).await,
        };
        let mut data = result.map_err(|err| call_error(err, action, defined))?;
        if let (Some(after), None) = (&route.after, &handler) {
            data = after(ctx.clone(), req.clone(), data).await?;
        }
        Ok(response(
            ctx.meta.to_map(),
            head,
            std::mem::take(out),
            &data,
            &route.etag,
            &req.headers,
        ))
    }
}

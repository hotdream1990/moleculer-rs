// Settings of the gateway and its routes, as moleculer-web's `settings` and route options.

use std::{future::Future, net::SocketAddr, sync::Arc, time::Duration};

use hyper::HeaderMap;
use moleculer_rs_core::{BoxFuture, CallOptions, Context, Error, Map, Result, Value};

use crate::{
    Compression,
    alias_spec::AliasSpec,
    assets::Assets,
    callback::Callback,
    etag::Etag,
    multipart::BusboyConfig,
    on_error::{ErrorReply, OnError},
    pattern::Mask,
    query::QsOptions,
    rate_limit::StoreFactory,
    tls::Https,
};

mod options;
mod route;

pub use options::*;
pub use route::*;

/// Gateway settings.
#[derive(Clone)]
pub struct Settings {
    /// Service name. Default: `api`.
    pub name: String,
    /// Port. Default: `$PORT` or 3000. A `PORT` that is not a port number is warned about when
    /// the gateway starts, and 3000 is used.
    pub port: u16,
    /// Address. Default: `$IP` or `0.0.0.0`.
    pub ip: String,
    /// Whether the gateway opens its own port. `false` leaves that to a server of yours, which gives
    /// the requests to [`GatewayHandle::serve`](crate::GatewayHandle::serve); the port, address,
    /// `https`, `http2` and `http_server_timeout` are not used then. Default: true.
    pub server: bool,
    /// Path prefix of all routes.
    pub path: Option<String>,
    /// Routes. When empty, one route at `/` serves every published action by its name.
    ///
    /// No route serves an internal action (`$node.list` and the like) or the `listAliases` of a
    /// gateway by its name, not even with a `whitelist`: they describe the nodes, settings and
    /// routes of the system. An alias that names one serves it: guard that route. Behaviour change
    /// from moleculer-web, which serves them.
    pub routes: Vec<RouteConfig>,
    /// Global CORS.
    pub cors: Option<Cors>,
    /// Global rate limit.
    pub rate_limit: Option<RateLimit>,
    /// Level the request params are logged at; `None` turns it off.
    pub log_request_params: Option<tracing::Level>,
    /// Level the requests are logged at (`=> GET /path`); `None` turns it off. Default: info.
    pub log_request: Option<tracing::Level>,
    /// Level the responses are logged at (`<= 200 GET /path`); `None` turns it off. Default: info.
    pub log_response: Option<tracing::Level>,
    /// Level the response data is logged at. Default: off.
    pub log_response_data: Option<tracing::Level>,
    /// Log the 4xx errors too (the others are always logged). Default: false.
    pub log_4xx_responses: bool,
    /// Level the route and alias registration is logged at. Default: info.
    pub log_route_registration: Option<tracing::Level>,
    /// Text of the URL that stands for `$` in the name of an internal service. Default: `~`.
    pub internal_service_special_char: String,
    /// Sort routes and aliases by path depth. Default: true.
    pub optimize_order: bool,
    /// How long a connection may stay without sending a request; `None` is off (the default).
    /// It only shortens the 60 s that a request head is given. On HTTP/1 that also covers the wait
    /// for the next request of a kept-alive connection. On HTTP/2 it covers the first request;
    /// after that a connection is pinged when quiet for that long, and closed if no answer comes
    /// within 60 s, so an idle client that answers stays connected. Unlike Node's
    /// `server.timeout`, a request being handled and a response that the client reads slowly are
    /// not cut off (on HTTP/2, unless the link takes over 60 s to get to the answer of a ping).
    pub http_server_timeout: Option<Duration>,
    /// Compresses responses; a route or the static files may set their own. `None`, the
    /// default, sends them as they are. See [`Compression`].
    pub compression: Option<Compression>,
    /// Static files, served when no route answers.
    pub assets: Option<Assets>,
    /// Wait before the auto aliases are rebuilt after `$services.changed`. Default: 500 ms.
    pub debounce_time: Duration,
    /// Options of the root call that runs a request (moleculer-web's `rootCallOptions`).
    pub root_call_options: Option<CallOptions>,
    /// `ETag` of the responses. Default: off.
    pub etag: Etag,
    /// Certificate and key; serves HTTPS.
    pub https: Option<Https>,
    /// Serve HTTP/2: over TLS through ALPN, else as prior-knowledge h2c. Default: false.
    pub http2: bool,
    /// How long receiving a request may take; zero turns it off. Default: 300 s. A route can
    /// have its own, longer or shorter, with [`RouteConfig::request_timeout`].
    /// A body that no parser or action reads is read off within the same time, so that the client
    /// can finish sending and keep its connection, as with Node.
    pub request_timeout: Duration,
    /// Options of the query string parser (moleculer-web's `qsOptions`).
    pub qs_options: QsOptions,
    /// Let other nodes call the `addRoute` and `removeRoute` actions. Default: false, so both are
    /// `Protected` and only services on this node (and `ApiGateway::handle()`) can change the
    /// routes; moleculer-web leaves both public, so any node of the cluster can.
    pub remote_route_actions: bool,
    /// The value of `PORT` when it is not a port number, to warn about at start.
    pub(crate) ignored_port: Option<String>,
    pub(crate) middlewares: Vec<Middleware>,
    pub(crate) on_error: Option<OnError>,
}

impl Default for Settings {
    fn default() -> Self {
        let env_port = std::env::var("PORT").ok().filter(|p| !p.is_empty());
        let port = env_port.as_ref().and_then(|p| p.parse().ok());
        Self {
            name: "api".into(),
            port: port.unwrap_or(3000),
            ignored_port: env_port.filter(|_| port.is_none()),
            ip: std::env::var("IP")
                .ok()
                .filter(|i| !i.is_empty())
                .unwrap_or_else(|| "0.0.0.0".into()),
            server: true,
            path: None,
            routes: Vec::new(),
            cors: None,
            rate_limit: None,
            log_request_params: Some(tracing::Level::DEBUG),
            log_request: Some(tracing::Level::INFO),
            log_response: Some(tracing::Level::INFO),
            log_response_data: None,
            log_4xx_responses: false,
            log_route_registration: Some(tracing::Level::INFO),
            internal_service_special_char: "~".into(),
            optimize_order: true,
            http_server_timeout: None,
            assets: None,
            compression: None,
            debounce_time: Duration::from_millis(500),
            root_call_options: None,
            etag: Etag::Off,
            https: None,
            http2: false,
            request_timeout: Duration::from_millis(300_000),
            qs_options: QsOptions::default(),
            remote_route_actions: false,
            middlewares: Vec::new(),
            on_error: None,
        }
    }
}

impl Settings {
    /// Sets the port.
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self.ignored_port = None;
        self
    }

    /// Sets the address.
    pub fn ip(mut self, ip: impl Into<String>) -> Self {
        self.ip = ip.into();
        self
    }

    /// Whether the gateway opens its own port; see [`Settings::server`](Self#structfield.server).
    pub fn server(mut self, on: bool) -> Self {
        self.server = on;
        self
    }

    /// Sets the global path prefix.
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = Some(path.into());
        self
    }

    /// Name of the gateway service; `api` by default.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Adds a route.
    pub fn route(mut self, route: RouteConfig) -> Self {
        self.routes.push(route);
        self
    }

    /// Sets the global CORS options.
    pub fn cors(mut self, cors: Cors) -> Self {
        self.cors = Some(cors);
        self
    }

    /// Sets the global rate limit.
    pub fn rate_limit(mut self, limit: RateLimit) -> Self {
        self.rate_limit = Some(limit);
        self
    }

    /// Adds a middleware (the setting `use`) run on every route, after the body parsers and
    /// before the route's own middlewares.
    pub fn use_fn<F, Fut>(mut self, middleware: F) -> Self
    where
        F: Fn(MiddlewareCall) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Flow>> + Send + 'static,
    {
        self.middlewares
            .push(Arc::new(move |c| Box::pin(middleware(c))));
        self
    }

    /// Builds the error response of every route without its own `on_error`.
    pub fn on_error<F>(mut self, hook: F) -> Self
    where
        F: Fn(&Request, &Error) -> Option<ErrorReply> + Send + Sync + 'static,
    {
        self.on_error = Some(Arc::new(hook));
        self
    }

    /// Sets the `ETag` option of all routes.
    pub fn etag(mut self, etag: Etag) -> Self {
        self.etag = etag;
        self
    }

    /// Serves HTTPS with the given certificate and key.
    pub fn https(mut self, https: Https) -> Self {
        self.https = Some(https);
        self
    }

    /// Serves HTTP/2.
    pub fn http2(mut self, on: bool) -> Self {
        self.http2 = on;
        self
    }

    /// Sets the request timeout; see [`RouteConfig::request_timeout`] for one per route.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Sets the options of the query string parser.
    pub fn qs_options(mut self, options: QsOptions) -> Self {
        self.qs_options = options;
        self
    }

    /// Sets [`compression`](Self::compression) of the responses.
    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = Some(compression);
        self
    }

    /// Serves static files from a folder.
    pub fn assets(mut self, assets: Assets) -> Self {
        self.assets = Some(assets);
        self
    }

    /// Sets the level of the request log; `None` turns it off.
    pub fn log_request(mut self, level: Option<tracing::Level>) -> Self {
        self.log_request = level;
        self
    }

    /// Sets the level of the request params log; `None` turns it off.
    pub fn log_request_params(mut self, level: Option<tracing::Level>) -> Self {
        self.log_request_params = level;
        self
    }

    /// Sets the level of the response log; `None` turns it off.
    pub fn log_response(mut self, level: Option<tracing::Level>) -> Self {
        self.log_response = level;
        self
    }

    /// Sets the level of the response data log; `None` turns it off.
    pub fn log_response_data(mut self, level: Option<tracing::Level>) -> Self {
        self.log_response_data = level;
        self
    }

    /// Logs the 4xx errors too.
    pub fn log_4xx_responses(mut self, on: bool) -> Self {
        self.log_4xx_responses = on;
        self
    }

    /// Sets the level of the route registration log; `None` turns it off.
    pub fn log_route_registration(mut self, level: Option<tracing::Level>) -> Self {
        self.log_route_registration = level;
        self
    }

    /// Sets the text of the URL that stands for `$` in internal service names.
    pub fn internal_service_special_char(mut self, text: impl Into<String>) -> Self {
        self.internal_service_special_char = text.into();
        self
    }

    /// Turns the sorting of routes and aliases on or off.
    pub fn optimize_order(mut self, on: bool) -> Self {
        self.optimize_order = on;
        self
    }

    /// Sets [`http_server_timeout`](Self::http_server_timeout).
    pub fn http_server_timeout(mut self, timeout: Duration) -> Self {
        self.http_server_timeout = Some(timeout);
        self
    }

    /// Lets other nodes call `addRoute` and `removeRoute`, as moleculer-web does. Any node of the
    /// cluster can then replace or remove a route, and so drop its authentication.
    pub fn remote_route_actions(mut self, on: bool) -> Self {
        self.remote_route_actions = on;
        self
    }
}

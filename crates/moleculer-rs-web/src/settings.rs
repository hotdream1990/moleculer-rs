// Settings of the gateway and its routes, as moleculer-web's `settings` and route options.

use std::{future::Future, net::SocketAddr, sync::Arc, time::Duration};

use hyper::HeaderMap;
use moleculer_rs_core::{BoxFuture, CallOptions, Context, Error, Map, Result, Value};

use crate::{
    assets::Assets,
    etag::Etag,
    multipart::BusboyConfig,
    on_error::{ErrorReply, OnError},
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
    /// Port. Default: `$PORT` or 3000.
    pub port: u16,
    /// Address. Default: `$IP` or `0.0.0.0`.
    pub ip: String,
    /// Path prefix of all routes.
    pub path: Option<String>,
    /// Routes; one route at `/` when empty.
    pub routes: Vec<RouteConfig>,
    /// Global CORS.
    pub cors: Option<Cors>,
    /// Global rate limit.
    pub rate_limit: Option<RateLimit>,
    /// Level the request params are logged at; `None` turns it off.
    pub log_request_params: Option<tracing::Level>,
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
    /// How long receiving a request may take; zero turns it off. Default: 300 s.
    pub request_timeout: Duration,
    pub(crate) on_error: Option<OnError>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            name: "api".into(),
            port: std::env::var("PORT")
                .ok()
                .and_then(|p| p.parse().ok())
                .unwrap_or(3000),
            ip: std::env::var("IP")
                .ok()
                .filter(|i| !i.is_empty())
                .unwrap_or_else(|| "0.0.0.0".into()),
            path: None,
            routes: Vec::new(),
            cors: None,
            rate_limit: None,
            log_request_params: Some(tracing::Level::DEBUG),
            assets: None,
            debounce_time: Duration::from_millis(500),
            root_call_options: None,
            etag: Etag::Off,
            https: None,
            http2: false,
            request_timeout: Duration::from_millis(300_000),
            on_error: None,
        }
    }
}

impl Settings {
    /// Sets the port.
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Sets the address.
    pub fn ip(mut self, ip: impl Into<String>) -> Self {
        self.ip = ip.into();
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

    /// Sets the request timeout.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Serves static files from a folder.
    pub fn assets(mut self, assets: Assets) -> Self {
        self.assets = Some(assets);
        self
    }
}

//! HTTP API gateway for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs), ported from
//! moleculer-web 0.11.
//!
//! Enable it with the `web` feature of the `moleculer-rs` crate. The gateway is a service like any
//! other:
//!
//! ```no_run
//! use moleculer_rs_core::ServiceBroker;
//! use moleculer_rs_web::{ApiGateway, RouteConfig, Settings};
//!
//! # async fn run() -> moleculer_rs_core::Result<()> {
//! let route = RouteConfig::new("/api")
//!     .alias("GET hello/:name", "greeter.hello")
//!     .alias("REST users", "users");
//! let settings = Settings::default().port(3000).route(route);
//! let broker = ServiceBroker::builder().service(ApiGateway::new(settings)).build();
//! broker.run().await
//! # }
//! ```
//!
//! [`RouteConfig`] has the options of a route (hooks, body parsers, CORS, rate limits, uploads) and
//! [`Settings`] those of the server.

// Ported from moleculerjs/moleculer-web src/index.js

mod alias;
mod alias_spec;
mod assets;
mod auto_aliases;
mod body;
mod callback;
mod camel;
mod compress;
mod cors;
mod debug;
pub mod errors;
mod etag;
mod gateway;
mod hooks;
mod inflate;
mod json_opts;
mod list_aliases;
mod mime;
mod multipart;
mod on_error;
mod pattern;
mod qs;
mod query;
mod rate_limit;
mod request;
mod request_body;
mod response;
mod route_actions;
mod route_json;
mod router;
mod server;
mod settings;
mod static_http;
mod tls;
mod upload;

use std::{
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::Bytes;
use hyper::body::{Body, Frame, SizeHint};
use moleculer_rs_core::{Result, Service};

// The types of these crates are in the API: `HeaderMap` in the hooks, `Level` in the settings.
pub use {hyper::http, tracing};

pub use settings::{
    BodyParsers, Cors, Flow, JsonOptions, MappingPolicy, MiddlewareCall, Origin, OriginFn,
    RateLimit, RateLimitCtxKey, RateLimitKey, RawOptions, Request, RouteConfig, Settings,
    TextOptions, UrlencodedOptions, VerifyFn,
};

pub use alias::AliasKind;
pub use alias_spec::AliasSpec;
pub use compress::Compression;
pub use query::QsOptions;
pub use rate_limit::{MemoryStore, RateLimitStore, RateLimiter, StoreFactory, StoreFuture, Usage};

pub use assets::{
    AssetServe, Assets, AssetsOptions, BeforeServe, Dotfiles, ServeFuture, SetHeaders,
};
pub use callback::Callback;
pub use etag::{Etag, EtagFn};
pub use multipart::{BusboyConfig, BusboyLimits, FileSizeHook, LimitHook};
pub use on_error::ErrorReply;
pub use pattern::{Mask, PathToRegexpOptions};
use server::Server;
pub use tls::Https;

/// The gateway service: starts the HTTP server when the broker starts, stops it with the broker.
/// A route of the settings whose path path-to-regexp rejects fails the start of the broker.
pub struct ApiGateway {
    settings: Settings,
    server: Arc<Server>,
}

impl ApiGateway {
    /// Compiles the routes of `settings`.
    pub fn new(settings: Settings) -> Self {
        let server = Server::new(&settings);
        Self { settings, server }
    }

    /// The address being served, once the broker has started.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.server.local_addr()
    }

    /// A handle to add and remove routes while the gateway runs (moleculer-web's `addRoute` and
    /// `removeRoute` methods); take it before the gateway becomes a service.
    pub fn handle(&self) -> GatewayHandle {
        GatewayHandle(self.server.clone())
    }

    /// The service to add to a broker; same as `Service::from`.
    pub fn service(self) -> Service {
        let (start, stop, rest) = (
            self.server.clone(),
            self.server.clone(),
            self.server.rest_action(),
        );
        let created = self.server.clone();
        let list = list_aliases::action(&self.server);
        let changed = auto_aliases::event(&self.server, self.settings.debounce_time);
        let visibility = route_actions::visibility(self.settings.remote_route_actions);
        Service::new(self.settings.name)
            .action(rest)
            .action(list)
            .action(route_actions::add(&self.server, visibility))
            .action(route_actions::remove(&self.server, visibility))
            .event(changed)
            .on_created(move |def| created.set_shutdown_timeout(&def.settings))
            .on_started(move |broker| {
                let start = start.clone();
                async move {
                    if let Some(err) = start.gateway.init_error() {
                        return Err(err.clone());
                    }
                    // Services already known get their aliases before the first request.
                    if let Err(err) = auto_aliases::refresh(&start.gateway, &broker).await {
                        tracing::warn!("Unable to generate the auto aliases: {err}");
                    }
                    start.start(broker).await
                }
            })
            .on_stopped(move |broker| {
                let stop = stop.clone();
                async move { stop.stop(broker.options()).await }
            })
    }
}

/// Changes the routes of a running gateway; see [`ApiGateway::handle`].
#[derive(Clone)]
pub struct GatewayHandle(Arc<Server>);

impl GatewayHandle {
    /// Adds a route, or replaces the one with the same name (else the same path); new routes go
    /// to the bottom, or the top when `to_bottom` is false. Fails, changing nothing, when a path
    /// is one path-to-regexp rejects.
    pub async fn add_route(&self, route: RouteConfig, to_bottom: bool) -> Result<()> {
        self.0.add_route(route, to_bottom, None).await
    }

    /// Answers a request that a server of yours received (moleculer-web's `express()`), so the
    /// gateway can share a port with other handlers; turn its own server off with
    /// [`Settings::server`]. `remote` is the address of the client, for the rate limits and hooks.
    ///
    /// The answer is a 503 while the broker is not running. Your server keeps its own connections:
    /// their timeouts, TLS and closing them on stop are up to it.
    pub async fn serve<B>(
        &self,
        req: http::Request<B>,
        remote: Option<SocketAddr>,
    ) -> http::Response<ResponseBody>
    where
        B: Body<Data = Bytes> + Send + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.0.serve(req, remote).await.map(ResponseBody)
    }

    /// Removes the route of that name, else the one of that path; tells whether there was one.
    pub fn remove_route(&self, name_or_path: &str) -> bool {
        let gateway = &self.0.gateway;
        gateway.remove_route(Some(name_or_path), None)
            || gateway.remove_route(None, Some(name_or_path))
    }
}

/// The body of a response of [`GatewayHandle::serve`].
pub struct ResponseBody(server::Out);

impl Body for ResponseBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::io::Result<Frame<Bytes>>>> {
        Pin::new(&mut self.0).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.0.size_hint()
    }
}

impl From<ApiGateway> for Service {
    fn from(gateway: ApiGateway) -> Self {
        gateway.service()
    }
}

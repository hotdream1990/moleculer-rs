//! HTTP API gateway for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs), ported from
//! moleculer-web 0.11.
//!
//! Enable it with the `web` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer-web src/index.js

mod alias;
mod assets;
mod auto_aliases;
mod body;
mod callback;
mod camel;
mod cors;
pub mod errors;
mod etag;
mod gateway;
mod inflate;
mod list_aliases;
mod mime;
mod multipart;
mod on_error;
mod pattern;
mod query;
mod rate_limit;
mod request;
mod response;
mod route_actions;
mod router;
mod server;
mod settings;
mod static_http;
mod tls;
mod upload;

use std::{net::SocketAddr, sync::Arc};

use moleculer_rs_core::Service;

pub use settings::{
    AfterCall, AliasFn, Authenticate, Authorize, BeforeCall, BodyParsers, Cors, Flow, JsonOptions,
    MappingPolicy, Middleware, MiddlewareCall, Origin, OriginFn, RateLimit, RateLimitKey,
    RawOptions, Request, RouteConfig, Settings, TextOptions, UrlencodedOptions,
};

pub use assets::{Assets, AssetsOptions, Dotfiles, SetHeaders};
pub use callback::Callback;
pub use etag::{Etag, EtagFn};
pub use multipart::{BusboyConfig, BusboyLimits, FileSizeHook, LimitHook};
pub use on_error::{ErrorReply, OnError};
pub use pattern::Mask;
use server::Server;
pub use tls::Https;

/// The gateway service: starts the HTTP server when the broker starts, stops it with the broker.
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

    /// The service to add to a broker; same as `Service::from`.
    pub fn service(self) -> Service {
        let (start, stop, rest) = (
            self.server.clone(),
            self.server.clone(),
            self.server.rest_action(),
        );
        let list = list_aliases::action(&self.server);
        let changed = auto_aliases::event(&self.server, self.settings.debounce_time);
        Service::new(self.settings.name)
            .action(rest)
            .action(list)
            .action(route_actions::add(&self.server))
            .action(route_actions::remove(&self.server))
            .event(changed)
            .on_started(move |broker| {
                let start = start.clone();
                async move {
                    // Services already known get their aliases before the first request.
                    if let Err(err) = auto_aliases::refresh(&start.gateway, &broker).await {
                        tracing::warn!("Unable to generate the auto aliases: {err}");
                    }
                    start.start(broker).await
                }
            })
            .on_stopped(move |_| {
                let stop = stop.clone();
                async move { stop.stop().await }
            })
    }
}

impl From<ApiGateway> for Service {
    fn from(gateway: ApiGateway) -> Self {
        gateway.service()
    }
}

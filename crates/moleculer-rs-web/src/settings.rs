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

/// What a hook sees of the HTTP request being routed.
#[derive(Debug, Clone)]
pub struct Request {
    /// HTTP method.
    pub method: String,
    /// URL after the route path, with the query string, as moleculer-web's `req.url`.
    pub url: String,
    /// Full URL with the query string (`req.originalUrl`).
    pub original_url: String,
    /// URL path without the query string and the trailing slash.
    pub path: String,
    /// Parsed query string.
    pub query: Map<String, Value>,
    /// Request headers.
    pub headers: HeaderMap,
    /// Client address.
    pub remote_addr: Option<SocketAddr>,
    /// Path of the matched route.
    pub route: String,
    /// Action the request is mapped to.
    pub action: Option<String>,
}

type Hook<T> = Arc<dyn Fn(Context, Arc<Request>, Value) -> BoxFuture<Result<T>> + Send + Sync>;
/// `onBeforeCall`: gets the params and returns the params to call with.
pub type BeforeCall = Hook<Value>;
/// `onAfterCall`: gets the action's response and returns the one to send.
pub type AfterCall = Hook<Value>;
/// A function alias: gets the params an action alias would pass and returns the response data.
pub type AliasFn = Hook<Value>;
/// `authenticate`: returns the user, stored in `ctx.meta.user`, or `None` for anonymous.
pub type Authenticate =
    Arc<dyn Fn(Context, Arc<Request>) -> BoxFuture<Result<Option<Value>>> + Send + Sync>;
/// `authorize`.
pub type Authorize = Arc<dyn Fn(Context, Arc<Request>) -> BoxFuture<Result<()>> + Send + Sync>;
/// Rate limit key of a request; `None` skips the limit.
pub type RateLimitKey = Arc<dyn Fn(&Request) -> Option<String> + Send + Sync>;

/// Allowed CORS origins.
#[derive(Debug, Clone)]
pub enum Origin {
    /// `"*"`, or one string that may hold `*` and `?` wildcards.
    Single(String),
    /// Any of the listed origins, each may hold wildcards.
    List(Vec<String>),
}

/// CORS options; unset fields get moleculer-web's defaults (any origin, the common methods).
#[derive(Debug, Clone, Default)]
pub struct Cors {
    /// Allowed origin.
    pub origin: Option<Origin>,
    /// `Access-Control-Allow-Methods`, joined with `, `.
    pub methods: Option<Vec<String>>,
    /// `Access-Control-Allow-Headers`, joined with `, `; the request's are echoed when unset.
    pub allowed_headers: Option<Vec<String>>,
    /// `Access-Control-Expose-Headers`, joined with `, `.
    pub exposed_headers: Option<Vec<String>>,
    /// `Access-Control-Allow-Credentials`.
    pub credentials: Option<bool>,
    /// `Access-Control-Max-Age` in seconds; `0` sends none.
    pub max_age: Option<u64>,
}

impl Cors {
    /// Default options.
    pub fn new() -> Self {
        Self::default()
    }

    /// One origin string, `"*"` for any.
    pub fn origin(mut self, origin: impl Into<String>) -> Self {
        self.origin = Some(Origin::Single(origin.into()));
        self
    }

    /// A list of origins.
    pub fn origins<I: IntoIterator<Item = S>, S: Into<String>>(mut self, origins: I) -> Self {
        self.origin = Some(Origin::List(origins.into_iter().map(Into::into).collect()));
        self
    }

    /// Allowed methods.
    pub fn methods<I: IntoIterator<Item = S>, S: Into<String>>(mut self, methods: I) -> Self {
        self.methods = Some(methods.into_iter().map(Into::into).collect());
        self
    }

    /// Allowed request headers.
    pub fn allowed_headers<I: IntoIterator<Item = S>, S: Into<String>>(
        mut self,
        headers: I,
    ) -> Self {
        self.allowed_headers = Some(headers.into_iter().map(Into::into).collect());
        self
    }

    /// Headers exposed to the browser.
    pub fn exposed_headers<I: IntoIterator<Item = S>, S: Into<String>>(
        mut self,
        headers: I,
    ) -> Self {
        self.exposed_headers = Some(headers.into_iter().map(Into::into).collect());
        self
    }

    /// Allows credentials.
    pub fn credentials(mut self, on: bool) -> Self {
        self.credentials = Some(on);
        self
    }

    /// Preflight cache time in seconds.
    pub fn max_age(mut self, seconds: u64) -> Self {
        self.max_age = Some(seconds);
        self
    }
}

/// Rate limit of a route, counted per key in memory. Defaults: 30 requests per minute, no
/// headers, keyed by `X-Forwarded-For` or the client address.
#[derive(Clone)]
pub struct RateLimit {
    /// Window length.
    pub window: Duration,
    /// Requests allowed per window and key.
    pub limit: u64,
    /// Send the `X-Rate-Limit-*` headers.
    pub headers: bool,
    /// Custom key function.
    pub key: Option<RateLimitKey>,
}

impl Default for RateLimit {
    fn default() -> Self {
        Self {
            window: Duration::from_secs(60),
            limit: 30,
            headers: false,
            key: None,
        }
    }
}

/// Options of the JSON body parser (`body-parser` defaults).
#[derive(Debug, Clone)]
pub struct JsonOptions {
    /// Largest body in bytes.
    pub limit: usize,
    /// Accept only objects and arrays.
    pub strict: bool,
    /// Decompress `gzip` and `deflate` bodies. Default: true.
    pub inflate: bool,
}

impl Default for JsonOptions {
    fn default() -> Self {
        Self {
            limit: 100 * 1024,
            strict: true,
            inflate: true,
        }
    }
}

/// Options of the urlencoded body parser (`body-parser` defaults).
#[derive(Debug, Clone)]
pub struct UrlencodedOptions {
    /// Largest body in bytes.
    pub limit: usize,
    /// Parse `a[b]=c` into nested objects.
    pub extended: bool,
    /// Decompress `gzip` and `deflate` bodies. Default: true.
    pub inflate: bool,
}

impl Default for UrlencodedOptions {
    fn default() -> Self {
        Self {
            limit: 100 * 1024,
            extended: false,
            inflate: true,
        }
    }
}

/// Body parsers of a route. Default: JSON only.
#[derive(Debug, Clone)]
pub struct BodyParsers {
    /// `application/json`.
    pub json: Option<JsonOptions>,
    /// `application/x-www-form-urlencoded`.
    pub urlencoded: Option<UrlencodedOptions>,
}

impl Default for BodyParsers {
    fn default() -> Self {
        Self {
            json: Some(JsonOptions::default()),
            urlencoded: None,
        }
    }
}

impl BodyParsers {
    /// No body is parsed.
    pub fn none() -> Self {
        Self {
            json: None,
            urlencoded: None,
        }
    }
}

/// Which actions a route exposes without an alias.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MappingPolicy {
    /// `/route/svc/act` calls `svc.act`.
    All,
    /// Only aliases are reachable.
    Restrict,
}

/// A route.
#[derive(Clone)]
pub struct RouteConfig {
    /// Route name, to tell routes with the same path apart.
    pub name: Option<String>,
    /// Path prefix, below the global path.
    pub path: String,
    /// `("GET users/:id", "users.get")`, `("users", "users.list")` or `("REST users", "users")`.
    pub aliases: Vec<(String, String)>,
    /// Allowed action names, with `*` and `**` wildcards.
    pub whitelist: Option<Vec<String>>,
    /// Blocked action names, with `*` and `**` wildcards.
    pub blacklist: Option<Vec<String>>,
    /// Defaults to `Restrict` when the route has aliases, else `All`.
    pub mapping_policy: Option<MappingPolicy>,
    /// Merge body, query and path params into one object. Default: true.
    pub merge_params: bool,
    /// Body parsers.
    pub body_parsers: BodyParsers,
    /// Options of the action calls.
    pub call_options: Option<CallOptions>,
    /// Route CORS, over the global one.
    pub cors: Option<Cors>,
    /// Route rate limit, over the global one.
    pub rate_limit: Option<RateLimit>,
    /// Limits of `multipart:` aliases (moleculer-web's `busboyConfig`).
    pub busboy_config: BusboyConfig,
    /// `ETag` of the responses of this route; `None` takes the global setting.
    pub etag: Option<Etag>,
    /// Alias the actions with a `rest` property (moleculer-web's `autoAliases`); the mapping
    /// policy defaults to `Restrict`.
    pub auto_aliases: bool,
    /// Camel-case the parts of action names taken from the URL (`user-profile/get-all`).
    pub camel_case_names: bool,
    pub(crate) fn_aliases: Vec<(usize, String, AliasFn)>,
    pub(crate) on_error: Option<OnError>,
    pub(crate) before: Option<BeforeCall>,
    pub(crate) after: Option<AfterCall>,
    pub(crate) authenticate: Option<Authenticate>,
    pub(crate) authorize: Option<Authorize>,
}

impl RouteConfig {
    /// A route under `path`.
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            name: None,
            path: path.into(),
            aliases: Vec::new(),
            whitelist: None,
            blacklist: None,
            mapping_policy: None,
            merge_params: true,
            body_parsers: BodyParsers::default(),
            call_options: None,
            cors: None,
            rate_limit: None,
            busboy_config: BusboyConfig::default(),
            etag: None,
            auto_aliases: false,
            camel_case_names: false,
            fn_aliases: Vec::new(),
            on_error: None,
            before: None,
            after: None,
            authenticate: None,
            authorize: None,
        }
    }

    /// Sets the `ETag` option of this route.
    pub fn etag(mut self, etag: Etag) -> Self {
        self.etag = Some(etag);
        self
    }

    /// Adds an alias.
    pub fn alias(mut self, path: impl Into<String>, action: impl Into<String>) -> Self {
        self.aliases.push((path.into(), action.into()));
        self
    }

    /// Adds a function alias, `"GET custom"`, handled by a closure in place of an action: it gets
    /// the params an action would get and returns the response data, which is sent like an action
    /// result. Rate limit, `onBeforeCall`, authentication and authorization run before it;
    /// whitelist, blacklist and `onAfterCall` do not apply.
    pub fn alias_fn<F, Fut>(mut self, path: impl Into<String>, handler: F) -> Self
    where
        F: Fn(Context, Arc<Request>, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        let at = self.aliases.len();
        let handler: AliasFn = Arc::new(move |c, r, p| Box::pin(handler(c, r, p)));
        self.fn_aliases.push((at, path.into(), handler));
        self
    }

    /// Builds the error response of this route, over the settings' `on_error`.
    pub fn on_error<F>(mut self, hook: F) -> Self
    where
        F: Fn(&Request, &Error) -> Option<ErrorReply> + Send + Sync + 'static,
    {
        self.on_error = Some(Arc::new(hook));
        self
    }

    /// Runs before the call; may change `ctx.meta` and return other params.
    pub fn on_before_call<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(Context, Arc<Request>, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        self.before = Some(Arc::new(move |c, r, p| Box::pin(hook(c, r, p))));
        self
    }

    /// Runs after the call; returns the response to send.
    pub fn on_after_call<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(Context, Arc<Request>, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        self.after = Some(Arc::new(move |c, r, d| Box::pin(hook(c, r, d))));
        self
    }

    /// Authentication; the user lands in `ctx.meta.user`.
    pub fn authentication<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(Context, Arc<Request>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<Value>>> + Send + 'static,
    {
        self.authenticate = Some(Arc::new(move |c, r| Box::pin(hook(c, r))));
        self
    }

    /// Authorization, after authentication.
    pub fn authorization<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(Context, Arc<Request>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.authorize = Some(Arc::new(move |c, r| Box::pin(hook(c, r))));
        self
    }
}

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

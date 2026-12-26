//! One route of the gateway.

use super::*;
use crate::{Compression, PathToRegexpOptions};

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
    /// How the alias paths of this route match, generated ones included (moleculer-web's
    /// `pathToRegexpOptions`). See [`PathToRegexpOptions`].
    pub path_to_regexp_options: PathToRegexpOptions,
    /// Compression of this route's responses, over [`Settings::compression`].
    pub compression: Option<Compression>,
    /// Allowed action names, with `*` and `**` wildcards.
    pub whitelist: Option<Vec<Mask>>,
    /// Blocked action names, with `*` and `**` wildcards.
    pub blacklist: Option<Vec<Mask>>,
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
    /// More limits that apply to this route as well, each with its own key, window and limit
    /// (e.g. per user and per address). All are counted; the request fails if any is over.
    pub rate_limits: Vec<RateLimit>,
    /// Limits of `multipart:` aliases (moleculer-web's `busboyConfig`).
    pub busboy_config: BusboyConfig,
    /// `ETag` of the responses of this route; `None` takes the global setting.
    pub etag: Option<Etag>,
    /// Alias the actions with a `rest` property (moleculer-web's `autoAliases`); the mapping
    /// policy defaults to `Restrict`.
    pub auto_aliases: bool,
    /// Camel-case the parts of action names taken from the URL (`user-profile/get-all`).
    pub camel_case_names: bool,
    /// Log the requests and responses of this route. Default: true.
    pub logging: bool,
    /// How long receiving a request of this route may take, over [`Settings::request_timeout`]
    /// (an extension: moleculer-web has one `requestTimeout` for the whole service). `None`, the
    /// default, takes the setting of the gateway; [`Duration::ZERO`] means no limit for this
    /// route, even when the gateway has one; any other value is the window of this route.
    ///
    /// The window starts when the gateway begins to handle the request, as the gateway's own
    /// does (when the gateway has no limit, as the route is matched), and covers what that one
    /// does: reading the body for the body parsers, a `multipart:` upload and the stream of a
    /// `stream:` alias; a body that is late fails with 408 `request.timeout`.
    ///
    /// It changes nothing else. The 60 s limit on the request head stays, and so does the time
    /// an action may take (`call_options` `timeout`, or the action's own): an action that reads
    /// a long upload as a stream is bound by them too, so give it room. A reverse proxy has
    /// limits of its own (nginx `client_body_timeout`, `proxy_read_timeout`,
    /// `client_max_body_size`) that must be raised for a long upload to get here.
    ///
    /// ```
    /// # use moleculer_rs_web::RouteConfig;
    /// # use std::time::Duration;
    /// // Uploads of large files take minutes; the other routes keep the gateway's limit.
    /// let upload = RouteConfig::new("/files")
    ///     .alias("PUT :name", "stream:files.content")
    ///     .request_timeout(Duration::from_secs(30 * 60));
    /// ```
    pub request_timeout: Option<Duration>,
    /// Aliases with options and function aliases, with the number of string aliases before each.
    pub(crate) specs: Vec<(usize, String, AliasSpec)>,
    pub(crate) middlewares: Vec<Middleware>,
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
            path_to_regexp_options: PathToRegexpOptions::default(),
            compression: None,
            whitelist: None,
            blacklist: None,
            mapping_policy: None,
            merge_params: true,
            body_parsers: BodyParsers::default(),
            call_options: None,
            cors: None,
            rate_limit: None,
            rate_limits: Vec::new(),
            busboy_config: BusboyConfig::default(),
            etag: None,
            auto_aliases: false,
            camel_case_names: false,
            logging: true,
            request_timeout: None,
            specs: Vec::new(),
            middlewares: Vec::new(),
            on_error: None,
            before: None,
            after: None,
            authenticate: None,
            authorize: None,
        }
    }

    /// Adds a middleware (the route's `use`), run after the global ones, before the CORS check and
    /// the call.
    pub fn use_fn<F, Fut>(mut self, middleware: F) -> Self
    where
        F: Fn(MiddlewareCall) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Flow>> + Send + 'static,
    {
        self.middlewares
            .push(Arc::new(move |c| Box::pin(middleware(c))));
        self
    }

    /// Sets [`compression`](Self::compression) of this route.
    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = Some(compression);
        self
    }

    /// Sets [`path_to_regexp_options`](Self::path_to_regexp_options) of this route.
    pub fn path_to_regexp_options(mut self, options: PathToRegexpOptions) -> Self {
        self.path_to_regexp_options = options;
        self
    }

    /// Sets [`request_timeout`](Self::request_timeout) of this route.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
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
        self.specs.push((at, path.into(), AliasSpec::func(handler)));
        self
    }

    /// Adds an alias with options: `"POST upload"` with a type and busboy config, `"REST users"`
    /// with `only` or `except`, or an action with hooks that run before the call. See
    /// [`AliasSpec`].
    pub fn alias_spec(mut self, path: impl Into<String>, spec: AliasSpec) -> Self {
        let at = self.aliases.len();
        self.specs.push((at, path.into(), spec));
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

    /// Runs after the call; returns the response to send. It is not run for a reply stream,
    /// which moleculer-web would pass to it, nor for a function alias.
    pub fn on_after_call<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(Context, Arc<Request>, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        self.after = Some(Arc::new(move |c, r, d| Box::pin(hook(c, r, d))));
        self
    }

    /// Authentication; the user lands in `ctx.meta.user`. `Ok(None)` lets the request through as
    /// an anonymous one, with `user` set to `null` as in moleculer-web: test the value and not
    /// only the key, `ctx.meta.get("user").is_some_and(|user| !user.is_null())`.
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

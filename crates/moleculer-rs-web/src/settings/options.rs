//! What a request looks like to hooks, and the CORS, rate limit and body parser options.
//!
//! The options types are `#[non_exhaustive]`: build them with `Default::default()` (or `new()`)
//! and the setters, or assign a public field on a value. A struct literal, or
//! `..Default::default()`, does not compile outside this crate.

use super::*;

/// What a hook sees of the HTTP request being routed.
#[derive(Debug, Clone)]
#[non_exhaustive]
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
    /// The parsed body, as `req.body`. Set for the hooks that run with the call
    /// (`on_before_call`, authentication, authorization, alias hooks, `on_after_call`, function
    /// aliases); a middleware gets it as [`MiddlewareCall::body`].
    pub body: Option<Value>,
    /// The merged params the action is called with, as `req.$params`; `Null` unless the call has
    /// such a hook.
    pub params: Value,
    /// The matched alias as moleculer-web prints it (`   GET /api/users => users.list`), as
    /// `req.$alias.toString()`; only set for the same hooks.
    pub alias: Option<String>,
    /// The custom properties of the called action's schema (`roles`, `auth`, ...), as the extra
    /// keys of `req.$action`; only set for the same hooks. They are those of one instance of the
    /// action, a local one first, and another may serve the call: while instances differ, as in
    /// a rolling deploy, check a new restriction in the action too.
    pub action_props: Map<String, Value>,
}

pub(crate) type Hook<T> =
    Arc<dyn Fn(Context, Arc<Request>, Value) -> BoxFuture<Result<T>> + Send + Sync>;
/// `onBeforeCall`: gets the params and returns the params to call with.
pub(crate) type BeforeCall = Hook<Value>;
/// `onAfterCall`: gets the action's response and returns the one to send.
pub(crate) type AfterCall = Hook<Value>;
/// A function alias: gets the params an action alias would pass and returns the response data.
pub(crate) type AliasFn = Hook<Value>;
/// `authenticate`: returns the user, stored in `ctx.meta.user`, or `None` for anonymous.
pub(crate) type Authenticate =
    Arc<dyn Fn(Context, Arc<Request>) -> BoxFuture<Result<Option<Value>>> + Send + Sync>;
/// `authorize`.
pub(crate) type Authorize =
    Arc<dyn Fn(Context, Arc<Request>) -> BoxFuture<Result<()>> + Send + Sync>;
/// Rate limit key of a request; `None` skips the limit.
pub type RateLimitKey = Arc<dyn Fn(&Request) -> Option<String> + Send + Sync>;

/// Rate limit key of a request after authentication (see [`RateLimit::ctx_key`]); `None` skips
/// the limit.
pub type RateLimitCtxKey = Arc<dyn Fn(&Context, &Request) -> Option<String> + Send + Sync>;

/// A function that tells whether an origin is allowed (moleculer-web's `origin: (origin) => bool`).
#[derive(Clone)]
pub struct OriginFn(pub(crate) Arc<dyn Fn(&str) -> bool + Send + Sync>);

impl std::fmt::Debug for OriginFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OriginFn")
    }
}

/// What a middleware sees and may change: the request, the parsed body and the response headers.
/// Changes of the query, the body and the headers reach the rest of the pipeline; the URL path
/// is already routed.
#[derive(Clone)]
#[non_exhaustive]
pub struct MiddlewareCall {
    /// Request context; `ctx.meta` changes reach the action.
    pub ctx: Context,
    /// The request.
    pub req: Request,
    /// Parsed body, if a body parser took it.
    pub body: Option<Value>,
    /// Headers of the response.
    pub response_headers: HeaderMap,
}

/// What a middleware decides.
#[non_exhaustive]
pub enum Flow {
    /// Go on with the (changed) call, as `next()`.
    Next(MiddlewareCall),
    /// End the request with this answer, as a middleware that writes to `res`.
    Reply(MiddlewareCall, ErrorReply),
}

impl MiddlewareCall {
    /// Go on, as `next()`.
    pub fn next(self) -> Flow {
        Flow::Next(self)
    }

    /// Answer the request here.
    pub fn reply(self, reply: ErrorReply) -> Flow {
        Flow::Reply(self, reply)
    }
}

/// An Express-style `(req, res, next)` function: gets the call, returns it with `next()`, or
/// answers with `reply(..)`, or fails (like `next(err)`).
pub(crate) type Middleware = Arc<dyn Fn(MiddlewareCall) -> BoxFuture<Result<Flow>> + Send + Sync>;

/// Allowed CORS origins.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Origin {
    /// A function; the origin is allowed when it returns true.
    Fn(OriginFn),
    /// `"*"`, or one string that may hold `*` and `?` wildcards.
    Single(String),
    /// Any of the listed origins, each may hold wildcards.
    List(Vec<String>),
}

/// CORS options; unset fields get moleculer-web's defaults (any origin, the common methods).
///
/// Build it with [`Cors::new`] and the setters; the type is `#[non_exhaustive]`.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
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

    /// A function that decides whether an origin is allowed.
    pub fn origin_fn<F: Fn(&str) -> bool + Send + Sync + 'static>(mut self, check: F) -> Self {
        self.origin = Some(Origin::Fn(OriginFn(Arc::new(check))));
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
/// headers, keyed by the last address of `X-Forwarded-For` or the client address.
///
/// Build it with [`RateLimit::default`] and the setters; the type is `#[non_exhaustive]`, so a
/// struct literal does not compile outside this crate.
///
/// ```
/// use std::time::Duration;
/// use moleculer_rs_web::RateLimit;
///
/// // 100 requests per 10 seconds and client, answered with `Retry-After`.
/// let limit = RateLimit::default()
///     .window(Duration::from_secs(10))
///     .limit(100)
///     .retry_after(true);
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct RateLimit {
    /// Window length.
    pub window: Duration,
    /// Requests allowed per window and key.
    pub limit: u64,
    /// Send the `X-Rate-Limit-*` headers.
    pub headers: bool,
    /// Custom key function.
    pub key: Option<RateLimitKey>,
    /// Key function that sees the [`Context`], whose `meta.user` the route's `authenticate` has
    /// set. A limit with it is counted after `authorize`, so the key can be the user or the
    /// tenant; `key` is ignored then. A request with no key is not limited.
    pub ctx_key: Option<RateLimitCtxKey>,
    /// Send `Retry-After` (seconds until the window ends) with the 429, and put it in the error's
    /// data as `retryAfter`. Default: false, as moleculer-web does not.
    pub retry_after: bool,
    /// Key on the last address of `X-Forwarded-For` (the one a reverse proxy appends) when it is
    /// a valid IP address. Default: true, as in moleculer-web, but only the last entry is read,
    /// where moleculer-web keys on the whole header. A gateway that clients reach directly must
    /// set this to false: the header is then ignored and the key is the peer address, otherwise
    /// a client sets its own key.
    pub trust_forwarded_for: bool,
    /// Makes the store of the counters, as moleculer-web's `StoreFactory`; in memory when unset.
    pub store: Option<StoreFactory>,
}

impl Default for RateLimit {
    fn default() -> Self {
        Self {
            window: Duration::from_secs(60),
            limit: 30,
            headers: false,
            key: None,
            ctx_key: None,
            retry_after: false,
            trust_forwarded_for: true,
            store: None,
        }
    }
}

impl RateLimit {
    /// Sets the window length. Default: 60 s.
    #[must_use]
    pub fn window(mut self, window: Duration) -> Self {
        self.window = window;
        self
    }

    /// Sets the requests allowed per window and key. Default: 30.
    #[must_use]
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = limit;
        self
    }

    /// Sets whether the `X-Rate-Limit-*` headers are sent. Default: false.
    #[must_use]
    pub fn headers(mut self, on: bool) -> Self {
        self.headers = on;
        self
    }

    /// Sets the function that makes the key of a request; `None` skips the limit. Default: the
    /// last address of `X-Forwarded-For`, else the client address.
    #[must_use]
    pub fn key<F>(mut self, key: F) -> Self
    where
        F: Fn(&Request) -> Option<String> + Send + Sync + 'static,
    {
        self.key = Some(Arc::new(key));
        self
    }

    /// Sets the key function that sees the [`Context`], see [`RateLimit::ctx_key`]; it makes the
    /// limit count after `authorize`, and `key` is ignored. Default: none.
    #[must_use]
    pub fn ctx_key<F>(mut self, key: F) -> Self
    where
        F: Fn(&Context, &Request) -> Option<String> + Send + Sync + 'static,
    {
        self.ctx_key = Some(Arc::new(key));
        self
    }

    /// Sets whether `Retry-After` is sent with the 429 and `retryAfter` is put in the error's
    /// data. Default: false.
    #[must_use]
    pub fn retry_after(mut self, on: bool) -> Self {
        self.retry_after = on;
        self
    }

    /// Sets whether the key is the last address of `X-Forwarded-For` when it is a valid IP
    /// address. Default: true; turn it off on a gateway that clients reach directly.
    #[must_use]
    pub fn trust_forwarded_for(mut self, on: bool) -> Self {
        self.trust_forwarded_for = on;
        self
    }

    /// Sets the factory of the store of the counters, e.g. one shared by several gateways.
    /// Default: in memory.
    #[must_use]
    pub fn store(mut self, factory: StoreFactory) -> Self {
        self.store = Some(factory);
        self
    }
}

/// body-parser's `verify`: gets the request headers and the raw body (after inflating); an error
/// ends the request with its `code` (403 if it has none) and `type` (`entity.verify.failed` if
/// it has none), e.g. to check the HMAC of a webhook.
pub type VerifyFn = Callback<dyn Fn(&HeaderMap, &[u8]) -> Result<()> + Send + Sync>;

/// Options of the JSON body parser (`body-parser` defaults).
///
/// Build it with `JsonOptions::default()` and the setters; the type is `#[non_exhaustive]`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct JsonOptions {
    /// Largest body in bytes.
    pub limit: usize,
    /// Accept only objects and arrays.
    pub strict: bool,
    /// Decompress `gzip` and `deflate` bodies. Default: true.
    pub inflate: bool,
    /// Content types to parse, as body-parser's `type` (`type-is` syntax). Default: `application/json`.
    pub types: Option<Vec<String>>,
    /// body-parser's `verify`.
    pub verify: Option<VerifyFn>,
}

impl Default for JsonOptions {
    fn default() -> Self {
        Self {
            limit: 100 * 1024,
            strict: true,
            inflate: true,
            types: None,
            verify: None,
        }
    }
}

impl JsonOptions {
    /// Sets the largest body in bytes. Default: 100 KiB.
    #[must_use]
    pub fn limit(mut self, bytes: usize) -> Self {
        self.limit = bytes;
        self
    }

    /// Sets whether only objects and arrays are accepted. Default: true.
    #[must_use]
    pub fn strict(mut self, on: bool) -> Self {
        self.strict = on;
        self
    }

    /// Sets whether `gzip` and `deflate` bodies are decompressed. Default: true.
    #[must_use]
    pub fn inflate(mut self, on: bool) -> Self {
        self.inflate = on;
        self
    }

    /// Sets the content types to parse, in `type-is` syntax. Default: `application/json`.
    #[must_use]
    pub fn types<I: IntoIterator<Item = S>, S: Into<String>>(mut self, types: I) -> Self {
        self.types = Some(types.into_iter().map(Into::into).collect());
        self
    }

    /// Sets body-parser's `verify`, called with the request headers and the raw body; an error
    /// ends the request. Default: none.
    #[must_use]
    pub fn verify<F>(mut self, verify: F) -> Self
    where
        F: Fn(&HeaderMap, &[u8]) -> Result<()> + Send + Sync + 'static,
    {
        self.verify = Some(Callback::new(Arc::new(verify)));
        self
    }
}

/// Options of the urlencoded body parser (`body-parser` defaults).
///
/// Build it with `UrlencodedOptions::default()` and the setters; the type is `#[non_exhaustive]`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct UrlencodedOptions {
    /// Largest body in bytes.
    pub limit: usize,
    /// Parse `a[b]=c` into nested objects.
    pub extended: bool,
    /// Decompress `gzip` and `deflate` bodies. Default: true.
    pub inflate: bool,
    /// Content types to parse. Default: `application/x-www-form-urlencoded`.
    pub types: Option<Vec<String>>,
    /// Most parameters; more fails with 413. Default: 1000.
    pub parameter_limit: usize,
    /// body-parser's `verify`.
    pub verify: Option<VerifyFn>,
}

impl Default for UrlencodedOptions {
    fn default() -> Self {
        Self {
            limit: 100 * 1024,
            extended: false,
            inflate: true,
            types: None,
            parameter_limit: 1000,
            verify: None,
        }
    }
}

impl UrlencodedOptions {
    /// Sets the largest body in bytes. Default: 100 KiB.
    #[must_use]
    pub fn limit(mut self, bytes: usize) -> Self {
        self.limit = bytes;
        self
    }

    /// Sets whether `a[b]=c` is parsed into nested objects. Default: false.
    #[must_use]
    pub fn extended(mut self, on: bool) -> Self {
        self.extended = on;
        self
    }

    /// Sets whether `gzip` and `deflate` bodies are decompressed. Default: true.
    #[must_use]
    pub fn inflate(mut self, on: bool) -> Self {
        self.inflate = on;
        self
    }

    /// Sets the content types to parse, in `type-is` syntax. Default: `application/x-www-form-urlencoded`.
    #[must_use]
    pub fn types<I: IntoIterator<Item = S>, S: Into<String>>(mut self, types: I) -> Self {
        self.types = Some(types.into_iter().map(Into::into).collect());
        self
    }

    /// Sets the most parameters; more fails with 413. Default: 1000.
    #[must_use]
    pub fn parameter_limit(mut self, count: usize) -> Self {
        self.parameter_limit = count;
        self
    }

    /// Sets body-parser's `verify`, called with the request headers and the raw body; an error
    /// ends the request. Default: none.
    #[must_use]
    pub fn verify<F>(mut self, verify: F) -> Self
    where
        F: Fn(&HeaderMap, &[u8]) -> Result<()> + Send + Sync + 'static,
    {
        self.verify = Some(Callback::new(Arc::new(verify)));
        self
    }
}

/// Options of the raw body parser: the body as a Node.js `Buffer`, which is
/// `{"type":"Buffer","data":[..]}` in JSON (`body` of the params with `merge_params` off, as in
/// moleculer-web; with it on, the bytes are spread as `"0"`, `"1"`, ... into the params).
///
/// Build it with `RawOptions::default()` and the setters; the type is `#[non_exhaustive]`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RawOptions {
    /// Largest body in bytes.
    pub limit: usize,
    /// Decompress `gzip`, `deflate`, `br` and `zstd` bodies. Default: true.
    pub inflate: bool,
    /// Content types to parse. Default: `application/octet-stream`.
    pub types: Option<Vec<String>>,
    /// body-parser's `verify`.
    pub verify: Option<VerifyFn>,
}

impl Default for RawOptions {
    fn default() -> Self {
        Self {
            limit: 100 * 1024,
            inflate: true,
            types: None,
            verify: None,
        }
    }
}

impl RawOptions {
    /// Sets the largest body in bytes. Default: 100 KiB.
    #[must_use]
    pub fn limit(mut self, bytes: usize) -> Self {
        self.limit = bytes;
        self
    }

    /// Sets whether `gzip`, `deflate`, `br` and `zstd` bodies are decompressed. Default: true.
    #[must_use]
    pub fn inflate(mut self, on: bool) -> Self {
        self.inflate = on;
        self
    }

    /// Sets the content types to parse, in `type-is` syntax. Default: `application/octet-stream`.
    #[must_use]
    pub fn types<I: IntoIterator<Item = S>, S: Into<String>>(mut self, types: I) -> Self {
        self.types = Some(types.into_iter().map(Into::into).collect());
        self
    }

    /// Sets body-parser's `verify`, called with the request headers and the raw body; an error
    /// ends the request. Default: none.
    #[must_use]
    pub fn verify<F>(mut self, verify: F) -> Self
    where
        F: Fn(&HeaderMap, &[u8]) -> Result<()> + Send + Sync + 'static,
    {
        self.verify = Some(Callback::new(Arc::new(verify)));
        self
    }
}

/// Options of the text body parser: the body as a string.
///
/// Build it with `TextOptions::default()` and the setters; the type is `#[non_exhaustive]`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TextOptions {
    /// Largest body in bytes.
    pub limit: usize,
    /// Decompress `gzip`, `deflate`, `br` and `zstd` bodies. Default: true.
    pub inflate: bool,
    /// Content types to parse. Default: `text/plain`.
    pub types: Option<Vec<String>>,
    /// Charset when the request names none. Default: `utf-8`.
    pub default_charset: String,
    /// body-parser's `verify`.
    pub verify: Option<VerifyFn>,
}

impl Default for TextOptions {
    fn default() -> Self {
        Self {
            limit: 100 * 1024,
            inflate: true,
            types: None,
            default_charset: "utf-8".into(),
            verify: None,
        }
    }
}

impl TextOptions {
    /// Sets the largest body in bytes. Default: 100 KiB.
    #[must_use]
    pub fn limit(mut self, bytes: usize) -> Self {
        self.limit = bytes;
        self
    }

    /// Sets whether `gzip`, `deflate`, `br` and `zstd` bodies are decompressed. Default: true.
    #[must_use]
    pub fn inflate(mut self, on: bool) -> Self {
        self.inflate = on;
        self
    }

    /// Sets the content types to parse, in `type-is` syntax. Default: `text/plain`.
    #[must_use]
    pub fn types<I: IntoIterator<Item = S>, S: Into<String>>(mut self, types: I) -> Self {
        self.types = Some(types.into_iter().map(Into::into).collect());
        self
    }

    /// Sets the charset used when the request names none. Default: `utf-8`.
    #[must_use]
    pub fn default_charset(mut self, charset: impl Into<String>) -> Self {
        self.default_charset = charset.into();
        self
    }

    /// Sets body-parser's `verify`, called with the request headers and the raw body; an error
    /// ends the request. Default: none.
    #[must_use]
    pub fn verify<F>(mut self, verify: F) -> Self
    where
        F: Fn(&HeaderMap, &[u8]) -> Result<()> + Send + Sync + 'static,
    {
        self.verify = Some(Callback::new(Arc::new(verify)));
        self
    }
}

/// Body parsers of a route. Default: JSON only.
///
/// Build it with `BodyParsers::default()` or [`BodyParsers::none`] and the setters; the type is
/// `#[non_exhaustive]`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BodyParsers {
    /// `application/json`.
    pub json: Option<JsonOptions>,
    /// `application/x-www-form-urlencoded`.
    pub urlencoded: Option<UrlencodedOptions>,
    /// `application/octet-stream`.
    pub raw: Option<RawOptions>,
    /// `text/plain`.
    pub text: Option<TextOptions>,
}

impl Default for BodyParsers {
    fn default() -> Self {
        Self {
            json: Some(JsonOptions::default()),
            ..Self::none()
        }
    }
}

impl BodyParsers {
    /// No body is parsed.
    pub fn none() -> Self {
        Self {
            json: None,
            urlencoded: None,
            raw: None,
            text: None,
        }
    }

    /// Sets the `application/json` parser. Default: on, with the default [`JsonOptions`].
    #[must_use]
    pub fn json(mut self, options: JsonOptions) -> Self {
        self.json = Some(options);
        self
    }

    /// Sets the `application/x-www-form-urlencoded` parser. Default: off.
    #[must_use]
    pub fn urlencoded(mut self, options: UrlencodedOptions) -> Self {
        self.urlencoded = Some(options);
        self
    }

    /// Sets the `application/octet-stream` parser. Default: off.
    #[must_use]
    pub fn raw(mut self, options: RawOptions) -> Self {
        self.raw = Some(options);
        self
    }

    /// Sets the `text/plain` parser. Default: off.
    #[must_use]
    pub fn text(mut self, options: TextOptions) -> Self {
        self.text = Some(options);
        self
    }

    /// Whether any parser is on.
    pub(crate) fn any(&self) -> bool {
        self.json.is_some()
            || self.urlencoded.is_some()
            || self.raw.is_some()
            || self.text.is_some()
    }
}

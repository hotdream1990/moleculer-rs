//! What a request looks like to hooks, and the CORS, rate limit and body parser options.

use super::*;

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

pub(crate) type Hook<T> =
    Arc<dyn Fn(Context, Arc<Request>, Value) -> BoxFuture<Result<T>> + Send + Sync>;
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
    /// Content types to parse, as body-parser's `type` (`type-is` syntax). Default: `application/json`.
    pub types: Option<Vec<String>>,
}

impl Default for JsonOptions {
    fn default() -> Self {
        Self {
            limit: 100 * 1024,
            strict: true,
            inflate: true,
            types: None,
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
    /// Content types to parse. Default: `application/x-www-form-urlencoded`.
    pub types: Option<Vec<String>>,
}

impl Default for UrlencodedOptions {
    fn default() -> Self {
        Self {
            limit: 100 * 1024,
            extended: false,
            inflate: true,
            types: None,
        }
    }
}

/// Options of the raw body parser: the body as bytes, an array of numbers in the params.
#[derive(Debug, Clone)]
pub struct RawOptions {
    /// Largest body in bytes.
    pub limit: usize,
    /// Decompress `gzip`, `deflate`, `br` and `zstd` bodies. Default: true.
    pub inflate: bool,
    /// Content types to parse. Default: `application/octet-stream`.
    pub types: Option<Vec<String>>,
}

impl Default for RawOptions {
    fn default() -> Self {
        Self {
            limit: 100 * 1024,
            inflate: true,
            types: None,
        }
    }
}

/// Options of the text body parser: the body as a string.
#[derive(Debug, Clone)]
pub struct TextOptions {
    /// Largest body in bytes.
    pub limit: usize,
    /// Decompress `gzip`, `deflate`, `br` and `zstd` bodies. Default: true.
    pub inflate: bool,
    /// Content types to parse. Default: `text/plain`.
    pub types: Option<Vec<String>>,
    /// Charset when the request names none. Default: `utf-8`.
    pub default_charset: String,
}

impl Default for TextOptions {
    fn default() -> Self {
        Self {
            limit: 100 * 1024,
            inflate: true,
            types: None,
            default_charset: "utf-8".into(),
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

    /// Whether any parser is on.
    pub(crate) fn any(&self) -> bool {
        self.json.is_some()
            || self.urlencoded.is_some()
            || self.raw.is_some()
            || self.text.is_some()
    }
}

# moleculer-rs-web

HTTP API gateway for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs), ported from
[moleculer-web](https://github.com/moleculerjs/moleculer-web) 0.11. Enable it with the `web`
feature of the `moleculer-rs` crate.

```rust,ignore
use moleculer_rs::{prelude::*, web::{ApiGateway, Assets, RouteConfig, Settings}};

struct Greeter;

#[service(name = "greeter")]
impl Greeter {
    #[action(rest = "GET /welcome/:name")] // GET /api/greeter/welcome/Ann
    async fn welcome(&self, name: String) -> Result<String> {
        Ok(format!("Welcome, {name}!"))
    }
}

let gateway = ApiGateway::new(
    Settings::default() // port 3000, or `PORT`
        .route(RouteConfig::new("/api").auto_aliases(true)) // every action with a `rest`
        .assets(Assets::new("public")),
);
BrokerBuilder::from_env()?.service(Greeter).service(gateway).run().await
```

`mol init` writes this project, with a page that shows it. Without `rest`, name the paths on the route: `.alias("GET hello/:name", "greeter.hello")`, `.alias("REST users", "users")`.

| To | Use on `RouteConfig` |
|---|---|
| let only some actions through | `.whitelist(["users.*"])`, `.mapping_policy(MappingPolicy::Restrict)` |
| ask who is calling | `.authentication(..)`, `.authorization(..)`, [below](#who-may-call) |
| allow other origins | `.cors(Cors::new().origin("https://example.com"))` |
| limit requests | `.rate_limit(RateLimit::default().limit(100))` |
| take uploads | `.alias("POST upload", "multipart:files.save")`, `.busboy_config(..)` |
| compress | `.compression(Compression::default())`, [below](#compression) |
| look at the project while developing | `RouteConfig::node_info("/~node")`, only for `localhost` |

## All the features

The options types (`RateLimit`, `JsonOptions`, `UrlencodedOptions`, `RawOptions`, `TextOptions`, `BodyParsers`, `QsOptions`, `BusboyConfig`, `BusboyLimits`, `Cors`, `Https`, `Assets`, `AssetsOptions`, `ErrorReply`) are `#[non_exhaustive]`, so a field added later does not break your code. Build them with `Type::default()` (or `new()`) and the setters, or assign a public field on a value. A struct literal, or `..Default::default()`, does not compile outside the crate.

```rust,ignore
use std::time::Duration;
use moleculer_rs::web::{BusboyConfig, BusboyLimits, RateLimit, RouteConfig};

let route = RouteConfig::new("/api")
    .rate_limit(RateLimit::default().window(Duration::from_secs(10)).limit(100))
    .busboy_config(BusboyConfig::default().limits(BusboyLimits::default().files(3)));
```

Supported: routes, aliases (`REST`, `:param`), whitelist and blacklist, mapping policy, merged
params, JSON and urlencoded body parsers, call options, CORS, rate limit, `before`, `after`,
authentication and authorization hooks, `$statusCode`, `$statusMessage`, `$responseType`,
`$responseHeaders` and `$location` meta, uploads (`"PUT upload": "stream:svc.save"` sends the body to the action as a stream, `"POST upload": "multipart:svc.save"` one stream per file; limits in `RouteConfig::busboy_config`), and static files (`Settings::assets(Assets::new("public"))`). An action's reply stream (`ctx.reply_stream`) is piped to the response and dropped when the client disconnects (for an action on the same node `StreamSender::closed` then completes, also while nothing is sent, as in a quiet server-sent event stream; see its docs for an action on another node), the `responseType` and `responseHeaders` action props apply, non-`published` actions answer 404, and `addRoute` / `removeRoute` change the routes at run time.

Also: `auto_aliases` (aliases from the `rest` property of actions, rebuilt on `$services.changed`, wait in `Settings::debounce_time`), the `listAliases` action, function aliases (`RouteConfig::alias_fn("GET custom", |ctx, req, params| async { Ok(value) })`; the returned value is sent like an action result, rate limit, `before`, authentication and authorization apply, whitelist, blacklist and `after` do not), `on_error` hooks on settings and routes (return an `ErrorReply`, or `None` for the default), `camel_case_names`, and `Settings::root_call_options`.

Also: ETag and 304 answers (`Settings::etag`, `RouteConfig::etag`), gzip, deflate, Brotli and zstd
request bodies, HTTPS (`Settings::https(Https::new(cert, key))`), HTTP/2 (`Settings::http2`, over TLS
through ALPN, or h2c) and `Settings::request_timeout`.

Also: middlewares (`Settings::use_fn`, `RouteConfig::use_fn`; an async `MiddlewareCall -> Flow` that runs after the body parsers, global ones first, and may change the query, body, request and response headers and `ctx.meta`, answer with `reply(..)`, or fail with an `Error`; the error response keeps the response headers of the middlewares before it, not those that the failing one set; every response carries `X-Request-ID`, and a `use_fn` that removes it from `response_headers` leaves it out), CORS `origin` as a function (`Cors::origin_fn`), and client certificates for HTTPS (`Https::client_ca`, `client_cert_optional`); encrypted private keys (`passphrase`) are not supported.

## Who may call

Who may call a route is decided by two hooks. `authentication` finds the user, who lands in `ctx.meta.user`; `authorization` refuses the request with an error:

```rust,ignore
use moleculer_rs::web::{RouteConfig, errors};

let route = RouteConfig::new("/api")
    .alias("REST users", "users")
    .authentication(|ctx, req| async move {
        let token = req.headers.get("authorization").and_then(|v| v.to_str().ok());
        match token.and_then(|t| t.strip_prefix("Bearer ")) {
            Some(token) => Ok(Some(ctx.call("auth.resolve", json!({ "token": token })).await?)),
            None => Ok(None), // anonymous: `meta.user` is null
        }
    })
    .authorization(|ctx, _req| async move {
        match ctx.meta.get("user").is_some_and(|user| !user.is_null()) {
            true => Ok(()),
            false => Err(errors::unauthorized(Some(errors::ERR_NO_TOKEN), None)),
        }
    });
```

`meta.user` is `null` for an anonymous request, so test the value, not only that the key is there.

The gateway checks visibility and `req.action_props` on one instance of the action (a local one first), and another may serve the call. While instances define an action differently, as in a rolling deploy that adds a restriction, do not rely on these alone: check in the action too.

`authentication` and `authorization` are set on a route, not on an alias. To leave a few aliases public, give them a route of their own, with names that tell the two apart:

```rust,ignore
let public = RouteConfig::new("/api").name("public").alias("POST login", "auth.login");
let private = RouteConfig::new("/api")
    .name("private")
    .alias("REST users", "users")
    .authentication(|ctx, req| async move { check_token(&ctx, &req).await });
```

## Middlewares

As in moleculer-web, `use` middlewares run only for requests that a route takes. A route at `/` takes all the others, so with one, `Settings::use_fn` also covers static files and 404 answers, for example to add security headers or check the host:

```rust,ignore
use moleculer_rs::web::{MappingPolicy, RouteConfig, Settings, errors};

// Takes what no other route does, and exposes no action.
let rest = RouteConfig::new("/").mapping_policy(MappingPolicy::Restrict);

let settings = Settings::default()
    .use_fn(|mut call| async move {
        let nosniff = "nosniff".parse().expect("header value");
        call.response_headers.insert("x-content-type-options", nosniff);
        Ok(call.next())
    })
    // A second one, so that its error keeps the headers of the first.
    .use_fn(|call| async move {
        match call.req.headers.get("host").is_some_and(|h| h == "example.com") {
            true => Ok(call.next()),
            false => Err(errors::forbidden(None, None)),
        }
    })
    .route(RouteConfig::new("/api").alias("GET health", "health.check"))
    .route(rest);
```

Middlewares run after the body parsers: a request whose body is refused (a 400 or 413) does not reach them. A global `Settings::path` moves the `/` route below it too, so requests outside that path are not covered. An HTTP/2 client sends the host as `:authority`, not as a `host` header, so the host check above is for HTTP/1.1.

## Stopping

Stopping the broker stops accepting connections and waits for the open ones to finish their requests. A reply stream that never ends, such as a server-sent event stream, keeps the stop waiting. With the broker's `tracking` on, the connections still open after `shutdown_timeout` (or after the `$shutdownTimeout` setting of the gateway service) are closed, on HTTP/1 and HTTP/2, and the gateway logs a warning.

To end such streams at once, with a last message for the client, signal them from the `stopped` hook of the service that sends them. It runs while the gateway waits, if both are on the same node:

```rust,ignore
struct Feed {
    stopping: tokio::sync::watch::Sender<()>, // Feed { stopping: watch::Sender::new(()) }
}

#[service(name = "feed")]
impl Feed {
    #[action]
    async fn open(&self, ctx: Context) -> Result<()> {
        ctx.meta.insert("$responseType", "text/event-stream");
        let (tx, stream) = Stream::channel(64, false);
        let mut stopping = self.stopping.subscribe();
        tokio::spawn(async move {
            // In a loop, with the source of the events as one more branch.
            tokio::select! {
                _ = tx.closed() => {}
                _ = stopping.changed() => {
                    let _ = tx.send("event: end\ndata:\n\n").await;
                }
            }
        });
        ctx.reply_stream(stream);
        Ok(())
    }

    #[stopped]
    async fn stopped(&self, _broker: ServiceBroker) -> Result<()> {
        self.stopping.send_replace(());
        Ok(())
    }
}
```

## In a server of your own

`Settings::server(false)` opens no port. Your server then gives the requests to `GatewayHandle::serve`, so the gateway can share a port with other handlers, such as a WebSocket endpoint, and sit under your own layers. With axum:

```rust,ignore
let gateway = ApiGateway::new(Settings::default().server(false).route(route));
let handle = gateway.handle();
let broker = ServiceBroker::builder().service(gateway).build();
broker.start().await?;

let app = axum::Router::new()
    .route("/health", get(|| async { "ok" }))
    .fallback(move |ConnectInfo(peer): ConnectInfo<SocketAddr>, req: Request| {
        let gateway = handle.clone();
        async move { gateway.serve(req, Some(peer)).await }
    })
    .into_make_service_with_connect_info::<SocketAddr>();
axum::serve(listener, app).await?;
broker.stop().await?;
```

Every setting of the routes works as before. The connections are your server's: the port, TLS, HTTP/2, header timeouts and what happens to open connections on stop are set there. Until the broker has started, and after it has stopped, the answer is a 503.

## Compression

Responses are sent as they are unless compression is set, on the gateway, a route or the static files:

```rust,ignore
use moleculer_rs::web::{Compression, RouteConfig, Settings};

let settings = Settings::default()
    .compression(Compression::default()) // br, gzip or deflate, from 1024 bytes
    .route(RouteConfig::new("/auth").compression(Compression::off()));
```

It does what Express `compression` does: compressible types only; not for `HEAD`, `206`, `Cache-Control: no-transform` or a response with its own `Content-Encoding`; stream replies are flushed chunk by chunk, so server-sent events are not held back. For static files, `app.js.br` or `app.js.gz` next to `app.js` (not older than it) is sent as it is. A JSON route takes `"compression": true`, `false` or `{ "threshold", "brotliQuality", "gzipLevel" }`. Leave it off behind a proxy that compresses, and on routes whose responses hold a secret next to text the requester chose (BREACH).

## Alias paths

As in moleculer-web, the alias `GET health` does not answer `HEAD`. Declare `HEAD health` too where a client or a probe needs it:

```rust,ignore
use moleculer_rs::web::RouteConfig;

let route = RouteConfig::new("/api")
    .alias("GET health", "health.check")
    .alias("HEAD health", "health.check");
```

Alias paths ignore letter case, as in moleculer-web. A route's `pathToRegexpOptions` changes that:

```rust,ignore
use moleculer_rs::web::{PathToRegexpOptions, RouteConfig};

// `/api/V1/Health` answers 404.
let route = RouteConfig::new("/api")
    .alias("GET v1/health", "health.check")
    .path_to_regexp_options(PathToRegexpOptions {
        sensitive: true,
        ..Default::default()
    });
```

The options are `sensitive` (default false) and `trailing` (default true), the names of path-to-regexp 8; the `strict` of moleculer-web 0.10 is not read. As in moleculer-web, one trailing slash of a request URL is removed before matching, so `/api/v1/health/` reaches the alias either way and `trailing: false` only refuses `/api/v1/health//`. A JSON route (`addRoute`) takes the same object under `pathToRegexpOptions`.

Also: alias forms next to the string aliases (`RouteConfig::alias_spec("POST up", AliasSpec::action("file.save").kind(AliasKind::Multipart).busboy_config(cfg))`, `AliasSpec::rest("users").only(["list", "get"])`, and `AliasSpec::action("svc.secret").hook(mw)` for the array form: hooks run in order after authorization, each may continue, answer or fail, keeping the response headers as route middlewares do); `ApiGateway::handle()` for `add_route(route, to_bottom)` and `remove_route(name_or_path)` while the gateway runs (the `addRoute` action reads every plain-data option of a JSON route and fails on any other key); the params, body, alias and custom action props in `Request` for `on_before_call`, authentication, authorization, `on_after_call`, function aliases and alias hooks; `verify` on the body parsers; `RateLimit::store` for shared counters (`RateLimitStore`, `MemoryStore` is the default); `Settings::qs_options`; and the error constants and constructors of moleculer-web in `errors`. An unknown or unpublished action answers 404 (503 behind a defined alias) before any hook runs. Paths path-to-regexp 8 rejects (`?`, `+`, `(`, `[`, `!` and so on) fail the start of the broker with its error text, or `add_route`. A raw body is a Node.js Buffer: `{"type":"Buffer","data":[..]}` as the `body` param with `merge_params` off, spread as `"0"`, `"1"`, ... with it on.

Limits: a request head is at most 64 KiB (Node's default is 16 KiB) and must arrive within 60 s (`headersTimeout`; on HTTP/2 the first request of a connection, see `Settings::http_server_timeout`); the header block of a multipart part is at most 256 KiB, and the fields kept in memory 16 MiB. A JSON body with a lone surrogate escape (a cut emoji) is read with U+FFFD in its place.

As in moleculer-web, a route replaces an earlier one with the same `name`, or, when either has no name, with the same path, and the earlier route's aliases go with it (their URLs answer 404). To keep two routes under one path, give each its own name (`route.name = Some("webhooks".into())`). At start the gateway logs a warning for a route of the settings replaced this way; `addRoute` replaces without one.

A `stream:` alias gets only what the body parsers of its route leave. A parser that matches the `Content-Type` reads the whole body first (the JSON parser is on by default), and the stream is then empty. For an action that needs the body as sent, such as a webhook signed over its raw bytes, turn the parsers of that route off:

```rust,ignore
let mut hooks = RouteConfig::new("/hooks").alias("POST payment", "stream:payments.notify");
hooks.name = Some("hooks".into());
hooks.body_parsers = BodyParsers::none();
```

Move large files as streams, in both directions: send them with `ctx.reply_stream` and receive them with a `stream:` alias. A Node.js Buffer in JSON (`{"type": "Buffer", "data": [...]}`, as an action may return it, or as the raw parser puts it in the params) holds one `Value` for each byte, which costs many times the size of the file in memory.

Differences from moleculer-web that make the gateway safer:
- A raw `"`, `<` or `>` in the query string is answered 400 with an empty body by the HTTP parser, before any hook, `on_error` included; Node.js accepts them.
- No route serves the internal `$` actions (`$node.list` and the like) or `listAliases` by name or through `auto_aliases`: they describe the nodes, settings and routes of the system. To serve one, name it in an alias on a route with `authentication` or `authorization`: `.alias("GET health", "$node.health")`.
- No `OPTIONS` request on a route calls an action or runs its authentication, authorization or call hooks: it is answered with 204, with the CORS headers when CORS is set. This differs from moleculer-web, which calls the action of the `GET` alias for an `OPTIONS` without `Access-Control-Request-Method`. Route middlewares (`use_fn`) still run. CORS origins are compared whole: a string may list several, comma separated, and `*` globs work; `example.com` no longer matches `https://example.com`. `Vary` is appended to. A request with an `Origin` that is not listed is answered 403, as Moleculer Web does; browsers send `Origin` on same-origin `POST`s too, so list the site's own address, or set no CORS when the page and the API share it.
- The default rate-limit key is the last `X-Forwarded-For` entry when it is a valid IP address, else the client address. A gateway that clients reach directly, without a reverse proxy, must set `RateLimit::trust_forwarded_for` to false (JSON `trustForwardedFor`), or a client can pick its own key.
- Multipart fields never override path or query params. Without a `busboy_config` the limits are 10 files, 100 fields, 200 parts and 10 MiB per file; extra files and fields are skipped and a larger file answers 413.
- Route paths nest at most 32 `{` groups; a route built from a peer's `rest` aliases has at most 2,000 aliases, and a peer's `fullPath` outside the route path is ignored.
- A handler panic shows the client "Internal Server Error"; the reason stays in the log.
- `addRoute` and `removeRoute` are `Protected`: only services on the gateway's own node (and `ApiGateway::handle()`) can call them, because a peer that can would replace a route with one without its authentication, or remove it. A service on another node that registers its routes with `broker.call("api.addRoute", ...)` needs `Settings::remote_route_actions(true)`; a route in the settings with an alias to its actions, or `autoAliases`, needs neither. Even then one call reaches one gateway only, so with several gateways add the route on each.


Extension that moleculer-web does not have: a route can have its own time to receive a request. `Settings::request_timeout` (default 300 s) is one number for the whole gateway, and raising it for large uploads raises it for every route. `RouteConfig::request_timeout` (JSON key `requestTimeout`, in milliseconds) sets it for one route: not set, the gateway's number; `Duration::ZERO`, no limit for that route even when the gateway has one; any other value, that long, counted from the same start as the gateway's. It covers what the gateway's does, the body parsers and the `multipart:` and `stream:` aliases (a body that is late answers 408), and nothing else: the 60 s limit on the request head stays, and so do `call_options` `timeout` and the timeout of the action, which also bind the action that reads an upload, so give it room too. A reverse proxy has limits of its own (for nginx `client_body_timeout`, `proxy_read_timeout`, `client_max_body_size`) that must be raised as well.

```rust,ignore
// A video takes minutes to upload; the other routes keep the gateway's limit.
let files = RouteConfig::new("/files")
    .alias("PUT :name", "stream:files.content")
    .request_timeout(Duration::from_secs(30 * 60));
```

JSON object keys are always sorted, so the ETag of a body can differ from the one a moleculer-web gateway makes for the same data.

Not supported: WebSockets (moleculer-web has none either; that is moleculer-io).

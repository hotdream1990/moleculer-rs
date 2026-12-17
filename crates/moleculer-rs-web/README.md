# moleculer-rs-web

HTTP API gateway for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs), ported from
[moleculer-web](https://github.com/moleculerjs/moleculer-web) 0.11. Enable it with the `web`
feature of the `moleculer-rs` crate.

```rust,ignore
use moleculer_rs::web::{ApiGateway, RouteConfig, Settings};

let route = RouteConfig::new("/api").alias("GET /hello/:name", "greeter.hello").alias("REST users", "users");
let settings = Settings::default().port(3000).route(route);
broker.add_service(ApiGateway::new(settings)).await?;
```

Supported: routes, aliases (`REST`, `:param`), whitelist and blacklist, mapping policy, merged
params, JSON and urlencoded body parsers, call options, CORS, rate limit, `before`, `after`,
authentication and authorization hooks, `$statusCode`, `$statusMessage`, `$responseType`,
`$responseHeaders` and `$location` meta, uploads (`"PUT upload": "stream:svc.save"` sends the body to the action as a stream, `"POST upload": "multipart:svc.save"` one stream per file; limits in `RouteConfig::busboy_config`), and static files (`Settings::assets(Assets::new("public"))`).

Not supported: urlencoded forms on `multipart:` aliases, HTTPS and HTTP/2, ETag, WebSockets, function
aliases, auto aliases, `listAliases`, request body decompression.

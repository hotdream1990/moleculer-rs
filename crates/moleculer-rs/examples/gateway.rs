//! The Rust side of `interop/gateway.js`: the routes moleculer-web serves there, served by
//! moleculer-rs on another port, so both can be sent the same requests. Driven by
//! `interop/run.sh`; run with `cargo run --example gateway --features web -- nats://127.0.0.1:4222 3101`.

use std::{sync::Arc, time::Duration};

use moleculer_rs::{
    nats::Nats,
    prelude::*,
    web::{
        ApiGateway, Assets, BusboyLimits, Cors, Etag, Https, MappingPolicy, RateLimit, RouteConfig,
        Settings, UrlencodedOptions,
    },
};
use tokio::sync::Notify;

/// Keep in step with `routes` in gateway.js.
fn routes() -> Vec<RouteConfig> {
    let mut api = RouteConfig::new("/api")
        .alias("GET hi", "gw.hello")
        .alias("POST add", "gw.add")
        .alias("REST items", "gw")
        .alias("GET items/:id/raw", "gw.echo")
        .alias("PUT upload", "stream:gw.upload")
        .alias("POST upload", "multipart:gw.upload")
        // A function alias, as `"GET fn"(req, res)` in gateway.js.
        .alias_fn("GET fn", |_ctx, req, _params| async move {
            Ok(json!({ "fn": true, "url": req.url }))
        });
    api.mapping_policy = Some(MappingPolicy::All);
    api.whitelist = Some(vec!["gw.*".into()]);
    api.cors = Some(
        Cors::new()
            .origin("*")
            .methods(["GET", "POST"])
            .exposed_headers(["X-Custom"])
            .max_age(60),
    );
    api.body_parsers.urlencoded = Some(UrlencodedOptions {
        extended: true,
        ..Default::default()
    });
    let mut strict = RouteConfig::new("/strict").alias("GET ping", "gw.hello");
    strict.mapping_policy = Some(MappingPolicy::Restrict);
    let mut limited = RouteConfig::new("/limited");
    limited.whitelist = Some(vec!["gw.hello".into()]);
    limited.rate_limit = Some(RateLimit {
        window: Duration::from_secs(60),
        limit: 2,
        headers: true,
        ..Default::default()
    });
    let mut plain = RouteConfig::new("/plain");
    plain.merge_params = false;
    let mut form = RouteConfig::new("/form").alias("POST upload", "multipart:gw.upload");
    form.busboy_config.empty = true;
    let mut limits = RouteConfig::new("/limits").alias("POST upload", "multipart:gw.upload");
    limits.busboy_config.limits = BusboyLimits {
        files: Some(1),
        file_size: Some(5),
        fields: Some(1),
        ..Default::default()
    };
    let mut auto = RouteConfig::new("/auto");
    auto.auto_aliases = true;
    auto.whitelist = Some(vec!["auto.*".into(), "autors.*".into()]);
    let mut tagged = RouteConfig::new("/tagged").etag(Etag::Weak);
    tagged.whitelist = Some(vec!["gw.*".into()]);
    vec![api, strict, limited, plain, form, limits, auto, tagged]
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
        .init();
    let mut args = std::env::args().skip(1);
    let url = args
        .next()
        .unwrap_or_else(|| "nats://127.0.0.1:4222".into());
    let port = args.next().and_then(|p| p.parse().ok()).unwrap_or(3101);
    let settings = routes()
        .into_iter()
        .fold(Settings::default().name("rust-api"), Settings::route)
        .port(port)
        .ip("127.0.0.1")
        // The same folder gateway.js serves; run.sh runs both in interop/.
        .assets(Assets::new("gateway-assets"));
    // GATEWAY_TLS=cert.pem,key.pem serves HTTPS, GATEWAY_HTTP2=1 HTTP/2 too.
    let settings = match std::env::var("GATEWAY_TLS").ok() {
        Some(tls) => {
            let (cert, key) = tls.split_once(',').unwrap_or((&tls, ""));
            let http2 = std::env::var_os("GATEWAY_HTTP2").is_some_and(|v| !v.is_empty());
            settings.https(Https::new(cert, key)).http2(http2)
        }
        None => settings,
    };
    // gateway.js broadcasts `gateway.done` once it has compared every answer.
    let done = Arc::new(Notify::new());
    let watch = Service::new("rust-gw-watch").event(Event::new("gateway.done", {
        let done = done.clone();
        move |_ctx: Context| {
            let done = done.clone();
            async move {
                done.notify_one();
                Ok(())
            }
        }
    }));
    // A Rust action with a `rest` route: both gateways' `autoAliases` must find it.
    let autors = Service::new("autors")
        .settings(json!({ "rest": "/rs" }))
        .action(Action::new("hi", |_ctx: Context| async { Ok("rust rest") }).rest("GET /hi"));
    let broker = ServiceBroker::builder()
        .node_id("rust-gw")
        .transporter(Nats::new(url))
        .service(ApiGateway::new(settings))
        .service(autors)
        .service(watch)
        .build();
    broker.start().await?;
    let _ = tokio::time::timeout(Duration::from_secs(60), done.notified()).await;
    broker.stop().await
}

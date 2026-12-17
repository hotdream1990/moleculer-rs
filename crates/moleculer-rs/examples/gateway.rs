//! The Rust side of `interop/gateway.js`: the routes moleculer-web serves there, served by
//! moleculer-rs on another port, so both can be sent the same requests. Driven by
//! `interop/run.sh`; run with `cargo run --example gateway --features web -- nats://127.0.0.1:4222 3101`.

use std::{sync::Arc, time::Duration};

use moleculer_rs::{
    nats::Nats,
    prelude::*,
    web::{
        ApiGateway, Assets, BusboyLimits, Cors, MappingPolicy, RateLimit, RouteConfig, Settings,
        UrlencodedOptions,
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
        .alias("POST upload", "multipart:gw.upload");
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
        key: None,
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
    vec![api, strict, limited, plain, form, limits]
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
    let settings = Settings {
        name: "rust-api".into(),
        routes: routes(),
        ..Settings::default()
    }
    .port(port)
    .ip("127.0.0.1")
    // The same folder gateway.js serves; run.sh runs both in interop/.
    .assets(Assets::new("gateway-assets"));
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
    let broker = ServiceBroker::builder()
        .node_id("rust-gw")
        .transporter(Nats::new(url))
        .service(ApiGateway::new(settings))
        .service(watch)
        .build();
    broker.start().await?;
    let _ = tokio::time::timeout(Duration::from_secs(60), done.notified()).await;
    broker.stop().await
}

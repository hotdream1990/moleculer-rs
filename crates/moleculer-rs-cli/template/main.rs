//! A greeter service, an HTTP gateway and the page in `public`.

use moleculer_rs::{
    prelude::*,
    web::{ApiGateway, Assets, RouteConfig, Settings},
};

struct Greeter;

#[service(name = "greeter")]
impl Greeter {
    /// `GET /api/greeter/hello`
    #[action(rest = "GET /hello")]
    async fn hello(&self) -> Result<&'static str> {
        Ok("Hello from moleculer-rs")
    }

    /// `GET /api/greeter/welcome/Ann`: an argument is the param of its name.
    #[action(rest = "GET /welcome/:name")]
    async fn welcome(&self, name: String) -> Result<String> {
        Ok(format!("Welcome, {name}!"))
    }

    /// `GET /api/greeter/add?a=1&b=2`; other services call it with
    /// `ctx.call("greeter.add", json!({ "a": 1, "b": 2 }))`.
    #[action(rest = "GET /add")]
    async fn add(&self, a: f64, b: f64) -> Result<f64> {
        Ok(a + b)
    }
}

/// HTTP: the actions that have a `rest` under `/api`, and the files of `public`.
fn gateway() -> ApiGateway {
    let mut settings = Settings::default()
        .route(RouteConfig::new("/api").auto_aliases(true))
        .assets(Assets::new("public"));
    // What public/index.html shows: only to this machine, and not in a release build.
    if cfg!(debug_assertions) {
        settings = settings.route(RouteConfig::node_info("/~node"));
    }
    ApiGateway::new(settings)
}

#[tokio::main]
async fn main() -> Result<()> {
    init_logging()?;
    BrokerBuilder::from_env()?
        .service(Greeter)
        .service(gateway())
        .run()
        .await
}

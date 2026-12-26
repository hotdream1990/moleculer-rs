//! An OpenAPI 3.1 document of the HTTP API of a Moleculer cluster, built while it runs.
//!
//! The document lists what the gateways really serve: the aliases of every service with a
//! `listAliases` action (moleculer-web and `moleculer-rs-web`) that point at `published`
//! actions, on Rust and Node.js nodes alike. What it says about an operation comes from the
//! action's `params` and from `openapi` objects with the names and the precedence of
//! `@spailybot/moleculer-auto-openapi`.
//!
//! ```ignore
//! broker.add_service(OpenApi::new().info(json!({ "title": "Shop", "version": "1.0.0" }))).await?;
//! // With `autoAliases` on a route: GET /openapi/openapi.json and GET /openapi/ui.
//! ```

mod document;
mod merge;
mod params;
mod routes;

use std::sync::Arc;

use moleculer_rs_core::{Action, Context, Result, Service, ServiceBroker, Value, json};

const UI_ASSETS: &str = "https://unpkg.com/swagger-ui-dist@5.36.0";
/// Hashes of the two files of [`UI_ASSETS`]; change them with the version.
const CSS_HASH: &str = "sha384-z/AtSaOHGn5MJ5auAHXUypohywlIWLBZo1jeGmhdpVIbCnFhxAH92cwdV41oyINc";
const JS_HASH: &str = "sha384-fUpRgC19yPykTqzdrUbdAg8NTiu16NEKf9U12J+IJWCg8/1mEI8f2+PEIz60Wyd+";

/// The `openapi` service, and the settings of the document.
#[derive(Debug, Clone)]
pub struct OpenApi {
    name: String,
    path: String,
    document: Value,
    default_responses: bool,
    ui_assets: String,
}

impl Default for OpenApi {
    fn default() -> Self {
        Self {
            name: "openapi".into(),
            path: "/openapi".into(),
            document: json!({ "info": { "title": "API docs", "version": "0.0.1" } }),
            default_responses: true,
            ui_assets: UI_ASSETS.into(),
        }
    }
}

impl OpenApi {
    /// The service `openapi`, serving under `/openapi`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Name of the service.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Base path of the REST routes (`settings.rest`).
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    /// The `info` object of the document.
    pub fn info(mut self, info: Value) -> Self {
        self.document["info"] = info;
        self
    }

    /// Root of the document: `info`, `servers`, `security`, `components`, `tags` and the like.
    /// `responses`, if given, are added to every operation, as `settings.openapi` of the
    /// Node.js package does.
    pub fn document(mut self, root: Value) -> Self {
        if let (Value::Object(into), Value::Object(from)) = (&mut self.document, root) {
            into.extend(from);
        }
        self
    }

    /// Whether every operation lists the answers 200, 401, 422 and `default` (the default is
    /// yes).
    pub fn default_responses(mut self, on: bool) -> Self {
        self.default_responses = on;
        self
    }

    /// Where the UI page loads `swagger-ui-dist` from. The default is one version on
    /// unpkg.com, checked against its hashes.
    pub fn ui_assets(mut self, url: impl Into<String>) -> Self {
        self.ui_assets = url.into();
        self
    }

    /// The document for the services `broker` knows now.
    pub async fn generate(&self, broker: &ServiceBroker) -> Result<Value> {
        document::generate(self, broker).await
    }

    /// The service to add to a broker; same as `Service::from`.
    pub fn service(self) -> Service {
        let (name, path) = (self.name.clone(), self.path.clone());
        let page = ui_page(&self.ui_assets);
        let options = Arc::new(self);
        let docs = Action::new("generateDocs", move |ctx: Context| {
            let options = options.clone();
            async move { options.generate(&ctx.broker).await }
        })
        .rest("GET /openapi.json");
        // `openapi: false`: the documentation does not document its own page.
        let ui = Action::new("ui", move |_: Context| {
            let page = page.clone();
            async move { Ok(Value::from(&*page)) }
        })
        .rest("GET /ui")
        .prop("responseType", "text/html; charset=utf-8")
        .prop("openapi", false);
        Service::new(name)
            .settings(json!({ "rest": path }))
            .action(docs.prop("openapi", false))
            .action(ui)
    }
}

impl From<OpenApi> for Service {
    fn from(options: OpenApi) -> Self {
        options.service()
    }
}

/// Swagger UI reading `openapi.json` next to the page, so any base path works.
fn ui_page(assets: &str) -> Arc<str> {
    let assets = assets.trim_end_matches('/').replace('"', "%22");
    let check = |hash: &str| match assets == UI_ASSETS {
        true => format!(r#" integrity="{hash}" crossorigin="anonymous""#),
        false => String::new(),
    };
    let (css, js) = (check(CSS_HASH), check(JS_HASH));
    format!(
        r##"<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>API docs</title>
<link rel="stylesheet" href="{assets}/swagger-ui.css"{css}></head>
<body><div id="swagger-ui"></div>
<script src="{assets}/swagger-ui-bundle.js"{js}></script>
<script>SwaggerUIBundle({{ url: "openapi.json", dom_id: "#swagger-ui", deepLinking: true }});</script>
</body></html>"##
    )
    .into()
}

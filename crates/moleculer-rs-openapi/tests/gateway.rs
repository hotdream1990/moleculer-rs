//! The document of a broker with the Rust gateway.

use moleculer_rs_core::{Action, Context, Result, Service, ServiceBroker, Visibility, json};
use moleculer_rs_openapi::OpenApi;
use moleculer_rs_web::{ApiGateway, RouteConfig, Settings};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn action(name: &str) -> Action {
    Action::new(name, |_: Context| async { Ok(json!(1)) })
}

#[tokio::test]
async fn the_document_lists_what_the_gateway_serves() -> Result<()> {
    let users = Service::new("users")
        .action(
            action("get")
                .rest("GET /:id")
                .params(json!({ "id": "number|integer|positive", "full": "boolean|optional" })),
        )
        .action(
            action("create")
                .rest("POST /")
                .params(json!({ "name": "string|min:2" }))
                .prop(
                    "openapi",
                    json!({ "summary": "Add a user", "tags": ["people"] }),
                ),
        )
        .action(action("secret").rest("GET /secret").prop("openapi", false))
        .action(
            action("inner")
                .rest("GET /inner")
                .visibility(Visibility::Public),
        );

    let mut route = RouteConfig::new("/api");
    route.auto_aliases = true;
    let mut settings = Settings::default();
    // A port nobody uses now, to know where to ask.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap()
        .port();
    settings.port = port;
    settings.ip = "127.0.0.1".into();
    settings.routes = vec![route];
    let gateway = ApiGateway::new(settings);

    let broker = ServiceBroker::builder().build();
    broker.add_service(users).await?;
    broker.add_service(OpenApi::new()).await?;
    broker.add_service(gateway.service()).await?;
    broker.start().await?;

    let doc = broker.call("openapi.generateDocs", json!({})).await?;
    let paths: Vec<_> = doc["paths"].as_object().unwrap().keys().cloned().collect();
    assert!(paths.contains(&"/api/users/{id}".to_owned()), "{paths:?}");
    assert!(
        !paths
            .iter()
            .any(|p| p.contains("secret") || p.contains("inner")),
        "{paths:?}"
    );
    assert!(!paths.iter().any(|p| p.contains("openapi")), "{paths:?}");
    let get = &doc["paths"]["/api/users/{id}"]["get"];
    assert_eq!(get["parameters"][0]["schema"]["type"], "integer");
    assert_eq!(get["parameters"][1]["name"], "full");
    assert_eq!(get["tags"], json!(["users"]));
    let post = &doc["paths"]["/api/users"]["post"];
    assert_eq!(post["summary"], "Add a user");
    assert_eq!(post["tags"], json!(["people"]));
    let body = &post["requestBody"]["content"]["application/json"]["schema"];
    assert_eq!(body["required"], json!(["name"]));
    assert_eq!(body["properties"]["name"]["minLength"], 2);
    let page = fetch(port, "/api/openapi/ui").await;
    assert!(page.contains("text/html"), "{page}");
    assert!(
        page.contains("SwaggerUIBundle({ url: \"openapi.json\""),
        "{page}"
    );
    let served = fetch(port, "/api/openapi/openapi.json").await;
    assert!(served.contains("\"openapi\":\"3.1.0\""), "{served}");
    broker.stop().await
}

async fn fetch(port: u16, path: &str) -> String {
    let mut socket = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n");
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    socket.read_to_string(&mut answer).await.unwrap();
    answer
}

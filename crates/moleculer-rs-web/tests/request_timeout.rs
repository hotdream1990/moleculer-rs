//! `RouteConfig::request_timeout`: the time to receive a request, per route. The gateway's window
//! is 600 ms; a slow client sends half of its body, waits, and sends the rest.
use std::time::{Duration, Instant};

use moleculer_rs_core::{Action, Chunk, Context, Service, ServiceBroker, json};
use moleculer_rs_web::{ApiGateway, RouteConfig, Settings};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const GATEWAY: Duration = Duration::from_millis(600);
const SLOW: Duration = Duration::from_millis(1000);

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A request that sends `body` in two halves with `pause` between; the status and when it came.
async fn slow(port: u16, method: &str, path: &str, body: &str, pause: Duration) -> (u16, Duration) {
    let kind = match method {
        "PUT" => "application/octet-stream",
        _ => "application/json",
    };
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    let (first, second) = body.split_at(body.len() / 2);
    let start = Instant::now();
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(first.as_bytes()).await.unwrap();
    // The server may answer 408 and close before the rest is sent.
    let mut got = Vec::new();
    let mut buf = [0u8; 4096];
    let early = tokio::time::timeout(pause, stream.read(&mut buf)).await;
    if let Ok(Ok(n)) = early {
        got.extend_from_slice(&buf[..n]);
    } else {
        let _ = stream.write_all(second.as_bytes()).await;
    }
    let mut answered = start.elapsed();
    while let Ok(Ok(n)) = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf)).await
    {
        if n == 0 {
            break;
        }
        if got.is_empty() {
            answered = start.elapsed();
        }
        got.extend_from_slice(&buf[..n]);
    }
    let text = String::from_utf8_lossy(&got);
    let status = text.split(' ').nth(1).unwrap_or("0").parse().unwrap_or(0);
    (status, answered)
}

fn echo() -> Service {
    Service::new("t")
        .action(Action::new(
            "echo",
            |ctx: Context| async move { Ok(ctx.params) },
        ))
        .action(Action::new("up", |ctx: Context| async move {
            let mut size = 0;
            if let Some(stream) = ctx.stream.clone() {
                while let Some(chunk) = stream.next().await {
                    if let Chunk::Bytes(bytes) = chunk? {
                        size += bytes.len();
                    }
                }
            }
            Ok(json!({ "size": size }))
        }))
}

/// Four routes, each with an `echo` (JSON body parser) and an `up` (`stream:`) alias.
fn route(path: &str, window: Option<Duration>) -> RouteConfig {
    let mut route = RouteConfig::new(path)
        .alias("POST echo", "t.echo")
        .alias("PUT up", "stream:t.up");
    route.request_timeout = window;
    route
}

async fn start(routes: Vec<RouteConfig>) -> (ServiceBroker, u16) {
    let port = free_port();
    let settings = routes.into_iter().fold(
        Settings::default()
            .name("api")
            .port(port)
            .ip("127.0.0.1")
            .request_timeout(GATEWAY),
        Settings::route,
    );
    let broker = ServiceBroker::builder()
        .node_id("rt")
        .service(ApiGateway::new(settings))
        .service(echo())
        .build();
    broker.start().await.unwrap();
    (broker, port)
}

#[tokio::test]
async fn a_route_without_a_timeout_of_its_own_is_cut_at_the_gateways() {
    let (broker, port) = start(vec![route("/plain", None)]).await;
    let body = r#"{"a":"1234567890"}"#;
    let (status, at) = slow(port, "POST", "/plain/echo", body, SLOW).await;
    assert_eq!(status, 408, "a body parser");
    assert!(at >= GATEWAY && at < SLOW, "{at:?}");
    let (status, at) = slow(port, "PUT", "/plain/up", &"x".repeat(64), SLOW).await;
    assert_eq!(status, 408, "a stream");
    assert!(at >= GATEWAY && at < SLOW, "{at:?}");
    // In time, it is answered.
    let (status, _) = slow(port, "POST", "/plain/echo", body, Duration::from_millis(50)).await;
    assert_eq!(status, 200);
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn a_longer_route_takes_a_slow_request_while_another_route_of_the_gateway_is_cut() {
    let (broker, port) = start(vec![
        route("/plain", None),
        route("/long", Some(Duration::from_secs(5))),
    ])
    .await;
    let body = r#"{"a":"1234567890"}"#;
    assert_eq!(slow(port, "POST", "/long/echo", body, SLOW).await.0, 200);
    assert_eq!(
        slow(port, "PUT", "/long/up", &"x".repeat(64), SLOW).await.0,
        200
    );
    assert_eq!(slow(port, "POST", "/plain/echo", body, SLOW).await.0, 408);
    assert_eq!(
        slow(port, "PUT", "/plain/up", &"x".repeat(64), SLOW)
            .await
            .0,
        408
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn a_route_with_zero_has_no_limit() {
    let (broker, port) = start(vec![
        route("/plain", None),
        route("/free", Some(Duration::ZERO)),
    ])
    .await;
    let body = r#"{"a":"1234567890"}"#;
    assert_eq!(slow(port, "POST", "/free/echo", body, SLOW).await.0, 200);
    assert_eq!(
        slow(port, "PUT", "/free/up", &"x".repeat(64), SLOW).await.0,
        200
    );
    assert_eq!(slow(port, "POST", "/plain/echo", body, SLOW).await.0, 408);
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn a_shorter_route_is_cut_before_the_gateways_window() {
    let (broker, port) = start(vec![route("/short", Some(Duration::from_millis(150)))]).await;
    let body = r#"{"a":"1234567890"}"#;
    let (status, at) = slow(port, "POST", "/short/echo", body, SLOW).await;
    assert_eq!(status, 408);
    assert!(
        at >= Duration::from_millis(150) && at < Duration::from_millis(450),
        "{at:?}"
    );
    let (status, at) = slow(port, "PUT", "/short/up", &"x".repeat(64), SLOW).await;
    assert_eq!(status, 408);
    assert!(
        at >= Duration::from_millis(150) && at < Duration::from_millis(450),
        "{at:?}"
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn a_route_added_as_json_reads_request_timeout_in_milliseconds() {
    let (broker, port) = start(vec![route("/plain", None)]).await;
    let add = |window: moleculer_rs_core::Value| {
        let params = json!({ "route": {
            "path": "/json",
            "aliases": { "POST echo": "t.echo" },
            "requestTimeout": window,
        } });
        let broker = broker.clone();
        async move { broker.call("api.addRoute", params).await }
    };
    add(json!(5000)).await.unwrap();
    let body = r#"{"a":"1234567890"}"#;
    assert_eq!(slow(port, "POST", "/json/echo", body, SLOW).await.0, 200);
    assert_eq!(slow(port, "POST", "/plain/echo", body, SLOW).await.0, 408);
    // Replaced by a route that takes the gateway's window.
    broker
        .call(
            "api.addRoute",
            json!({ "route": { "path": "/json", "aliases": { "POST echo": "t.echo" } } }),
        )
        .await
        .unwrap();
    assert_eq!(slow(port, "POST", "/json/echo", body, SLOW).await.0, 408);
    // Zero is no limit; a whole number given as a float is taken.
    add(json!(0)).await.unwrap();
    assert_eq!(slow(port, "POST", "/json/echo", body, SLOW).await.0, 200);
    add(json!(5000.0)).await.unwrap();
    // As for every key, null is as good as missing: the gateway's window.
    add(json!(null)).await.unwrap();
    assert_eq!(slow(port, "POST", "/json/echo", body, SLOW).await.0, 408);
    for wrong in [
        json!("5000"),
        json!(-1),
        json!(1.5),
        json!(true),
        json!([5000]),
    ] {
        let Err(err) = add(wrong.clone()).await else {
            panic!("{wrong} was accepted");
        };
        let data = format!("{:?}", err.data);
        assert!(data.contains("route.requestTimeout"), "{wrong}: {data}");
    }
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn a_gateway_without_a_limit_still_gives_a_route_its_own() {
    let port = free_port();
    let settings = Settings::default()
        .name("api")
        .port(port)
        .ip("127.0.0.1")
        .request_timeout(Duration::ZERO)
        .route(route("/free", None))
        .route(route("/short", Some(Duration::from_millis(300))));
    let broker = ServiceBroker::builder()
        .node_id("rt0")
        .service(ApiGateway::new(settings))
        .service(echo())
        .build();
    broker.start().await.unwrap();
    let body = r#"{"a":"1234567890"}"#;
    assert_eq!(slow(port, "POST", "/free/echo", body, SLOW).await.0, 200);
    assert_eq!(slow(port, "POST", "/short/echo", body, SLOW).await.0, 408);
    broker.stop().await.unwrap();
}

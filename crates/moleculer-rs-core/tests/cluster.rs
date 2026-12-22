//! Several brokers in one process over the `Fake` transporter.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use moleculer_rs_core::{
    Action, BoxFuture, BrokerBuilder, CallOptions, Chunk, CircuitBreaker, Context, Error, Event,
    Fake, Incoming, LatencyOptions, Result, RetryPolicy, Service, ServiceBroker, Strategy, Stream,
    Subscription, Transporter, Value, json,
};

mod common;
use common::eventually;

type Log = Arc<Mutex<Vec<Value>>>;

/// A broker in its own namespace with fast heartbeats.
fn node(ns: &str, id: &str) -> BrokerBuilder {
    ServiceBroker::builder()
        .namespace(ns)
        .node_id(id)
        .transporter(Fake::new())
        .heartbeat_interval(Duration::from_millis(100))
        .heartbeat_timeout(Duration::from_millis(300))
}

/// Waits until `client` knows `service` on every one of `nodes`.
async fn known_on(client: &ServiceBroker, service: &str, nodes: &[&str]) {
    let name = format!("\"name\":\"{service}\"");
    eventually(&format!("{service} known on {nodes:?}"), || async {
        let params = json!({ "onlyAvailable": true, "withServices": true });
        let list = client.call("$node.list", params).await.unwrap();
        let list = list.as_array().cloned().unwrap_or_default();
        nodes.iter().all(|id| {
            list.iter()
                .any(|n| n["id"] == json!(id) && n["services"].to_string().contains(&name))
        })
    })
    .await;
}

fn recorder(log: &Log, name: &str, tag: &'static str) -> Event {
    let log = log.clone();
    Event::new(name, move |ctx: Context| {
        let log = log.clone();
        async move {
            log.lock().unwrap().push(json!([tag, ctx.params]));
            Ok(())
        }
    })
}

fn echo() -> Service {
    Service::new("echo")
        .action(Action::new("who", |ctx: Context| async move {
            Ok(json!({ "node": ctx.broker.node_id(), "caller": ctx.node_id, "params": ctx.params }))
        }))
        .action(Action::new("upper", |ctx: Context| async move {
            let text = ctx
                .stream
                .as_ref()
                .ok_or_else(|| Error::client("no stream", "NO"))?;
            let bytes = text.bytes().await?;
            let out = String::from_utf8_lossy(&bytes).to_uppercase();
            ctx.reply_stream(Stream::from_chunks([Chunk::from(out.as_str())], false));
            Ok(Value::Null)
        }))
}

#[tokio::test]
async fn remote_calls_events_and_streams() {
    let (log, node_events) = (Log::default(), Log::default());
    let server = node("t-remote", "server")
        .service(echo().event(recorder(&log, "user.*", "server")))
        .build();
    let watcher = Service::new("watch")
        .event(recorder(&node_events, "$node.connected", "connected"))
        .event(recorder(&node_events, "$node.disconnected", "disconnected"));
    let client = node("t-remote", "client")
        .service(Service::new("other").event(recorder(&log, "user.created", "client")))
        .service(watcher)
        .build();
    client.start().await.unwrap();
    server.start().await.unwrap();
    client
        .wait_for_services(&["echo"], Duration::from_secs(2))
        .await
        .unwrap();

    let res = client.call("echo.who", json!({ "x": 1 })).await.unwrap();
    assert_eq!(
        res,
        json!({ "node": "server", "caller": "client", "params": { "x": 1 } })
    );
    let opts = CallOptions::default().stream(Stream::from_chunks(
        [Chunk::from("ab"), Chunk::from("cd")],
        false,
    ));
    let out = client
        .call_stream("echo.upper", json!({}), opts)
        .await
        .unwrap();
    assert_eq!(out.bytes().await.unwrap(), b"ABCD");

    client.emit("user.created", json!(1)).await.unwrap();
    client.broadcast("user.created", json!(2)).await.unwrap();
    eventually("the four deliveries", || async {
        log.lock().unwrap().len() >= 4
    })
    .await;
    // A fifth one would be a bug: give it a moment to show.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut seen: Vec<String> = log.lock().unwrap().iter().map(Value::to_string).collect();
    seen.sort();
    let expected = [
        r#"["client",1]"#,
        r#"["client",2]"#,
        r#"["server",1]"#,
        r#"["server",2]"#,
    ];
    assert_eq!(
        seen, expected,
        "one handler per group on emit, all on broadcast"
    );

    let pong = client.ping("server", Duration::from_secs(1)).await.unwrap();
    assert_eq!(pong["nodeID"], json!("server"));
    server.stop().await.unwrap();
    eventually("connected and disconnected", || async {
        node_events.lock().unwrap().len() >= 2
    })
    .await;
    let events = node_events.lock().unwrap().clone();
    assert_eq!(events[0][0], json!("connected"));
    assert_eq!(events[0][1]["node"]["id"], json!("server"));
    assert_eq!(events[1][1]["unexpected"], json!(false));
    // As in Moleculer: the action stays known, with no endpoint left.
    let gone = client.call("echo.who", json!({})).await.unwrap_err();
    assert_eq!(gone.name, "ServiceNotAvailableError");
}

#[tokio::test]
async fn silent_node_expires_after_heartbeat_timeout() {
    let log = Log::default();
    let watcher = Service::new("watch").event(recorder(&log, "$node.disconnected", "gone"));
    let client = node("t-expire", "client").service(watcher).build();
    let server = node("t-expire", "server").service(echo()).build();
    client.start().await.unwrap();
    server.start().await.unwrap();
    client
        .wait_for_services(&["echo"], Duration::from_secs(2))
        .await
        .unwrap();
    drop(server); // no DISCONNECT, heartbeats stop
    eventually("the silent node expires", || async {
        !log.lock().unwrap().is_empty()
    })
    .await;
    // Once only: a second event would come within another heartbeat timeout.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let events = log.lock().unwrap().clone();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0][1]["unexpected"], json!(true));
    assert!(client.call("echo.who", json!({})).await.is_err());
}

#[tokio::test]
async fn balancing_retry_and_remote_errors() {
    let calls = Arc::new(AtomicU32::new(0));
    let flaky = |calls: &Arc<AtomicU32>| {
        let calls = calls.clone();
        Service::new("flaky").action(Action::new("run", move |ctx: Context| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if n < 2 {
                    return Err(Error::server("busy").with_kind("BUSY").retryable());
                }
                Ok(json!(ctx.broker.node_id()))
            }
        }))
    };
    let a = node("t-balance", "a").service(flaky(&calls)).build();
    let b = node("t-balance", "b").service(flaky(&calls)).build();
    let retry = RetryPolicy::default().delay(Duration::from_millis(10));
    let client = node("t-balance", "client").retry_policy(retry).build();
    for broker in [&a, &b, &client] {
        broker.start().await.unwrap();
    }
    client
        .wait_for_services(&["flaky"], Duration::from_secs(2))
        .await
        .unwrap();
    known_on(&client, "flaky", &["a", "b"]).await;
    let res = client.call("flaky.run", json!({})).await.unwrap();
    assert!(res == json!("a") || res == json!("b"));
    assert_eq!(calls.load(Ordering::SeqCst), 3, "two retries");
    let mut nodes = Vec::new();
    for _ in 0..4 {
        nodes.push(client.call("flaky.run", json!({})).await.unwrap());
    }
    assert!(
        nodes.contains(&json!("a")) && nodes.contains(&json!("b")),
        "round robin"
    );
    let opts = CallOptions::default().node_id("b");
    let err = client
        .call_with("nope.run", json!({}), opts)
        .await
        .unwrap_err();
    assert_eq!(err.name, "ServiceNotFoundError");
}

#[tokio::test]
async fn circuit_breaker_skips_failing_node() {
    let log = Log::default();
    let service = |fail: bool| {
        Service::new("svc").action(Action::new("run", move |ctx: Context| async move {
            match fail {
                true => Err(Error::server("down")),
                false => Ok(json!(ctx.broker.node_id())),
            }
        }))
    };
    let breaker = CircuitBreaker::default().min_request_count(2);
    let watcher = Service::new("watch").event(recorder(&log, "$circuit-breaker.opened", "open"));
    let client = node("t-breaker", "client")
        .circuit_breaker(breaker)
        .service(watcher)
        .build();
    let bad = node("t-breaker", "bad").service(service(true)).build();
    let good = node("t-breaker", "good").service(service(false)).build();
    for broker in [&client, &bad, &good] {
        broker.start().await.unwrap();
    }
    client
        .wait_for_services(&["svc"], Duration::from_secs(2))
        .await
        .unwrap();
    known_on(&client, "svc", &["bad", "good"]).await;
    for _ in 0..6 {
        let _ = client.call("svc.run", json!({})).await;
    }
    for _ in 0..5 {
        let res = client.call("svc.run", json!({})).await;
        assert_eq!(res.unwrap(), json!("good"), "open circuit is skipped");
    }
    eventually("the breaker opened", || async {
        !log.lock().unwrap().is_empty()
    })
    .await;
    let events = log.lock().unwrap().clone();
    assert_eq!(events[0][1]["nodeID"], json!("bad"));
}

/// The `Fake` transporter, counting the `PING` packets it sends.
struct CountPings(Fake, Arc<AtomicU32>);

impl Transporter for CountPings {
    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        self.0.connect(subscriptions, incoming)
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        if topic.contains(".PING.") {
            self.1.fetch_add(1, Ordering::Relaxed);
        }
        self.0.publish(topic, data)
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        self.0.disconnect()
    }
}

#[tokio::test]
async fn latency_strategy_of_a_remote_action_pings_its_hosts() {
    let ns = "latency-per-action";
    let pings = Arc::new(AtomicU32::new(0));
    let client = node(ns, "client")
        .transporter(CountPings(Fake::new(), pings.clone()))
        .build();
    client.start().await.unwrap();
    assert_eq!(pings.load(Ordering::Relaxed), 0);

    // Joins after the client, so only its INFO tells the client about the strategy.
    let server = node(ns, "server").build();
    let mut options = LatencyOptions::default();
    options.ping_interval = Duration::from_millis(100);
    let who = Action::new("who", |_| async { Ok(json!(1)) }).strategy(Strategy::Latency(options));
    server
        .add_service(Service::new("fast").action(who))
        .await
        .unwrap();
    server.start().await.unwrap();
    eventually("the client pings", || async {
        pings.load(Ordering::Relaxed) > 2
    })
    .await;
    client.stop().await.unwrap();
    server.stop().await.unwrap();
}

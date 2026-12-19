//! Joins a NATS cluster next to a Moleculer (Node.js) node and checks both talk.
//! Driven by `interop/run.sh`.
//!
//! Run with `cargo run --example interop -- nats://127.0.0.1:4222`.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use moleculer_rs::{
    ActionLogger, BoxFuture, Bulkhead, CallHandler, CallRequest, Chunk, EventExporter,
    EventExporterOptions, Middleware, ProtocolVersion, RetryPolicy, Serializer, Stream, Tracing,
    TransitLogger,
    amqp::Amqp,
    amqp10::Amqp10,
    etcd::EtcdDiscoverer,
    kafka::Kafka,
    metrics::EventReporter,
    mqtt::Mqtt,
    nats::Nats,
    prelude::*,
    redis::{Redis, RedisDiscoverer},
    tcp::{Tcp, TcpOptions},
    transmit::{Compression, CompressionMethod, Encryption},
};
use serde::Deserialize;
use tokio::sync::Notify;

mod interop_parity;

static FAILURES: AtomicUsize = AtomicUsize::new(0);
static FLAKY_CALLS: AtomicUsize = AtomicUsize::new(0);
static CHECKED_EVENTS: AtomicUsize = AtomicUsize::new(0);
static STARTED_HOOK: AtomicBool = AtomicBool::new(false);

fn check(name: &str, ok: bool, detail: impl std::fmt::Debug) {
    if ok {
        println!("PASS [rust] {name}");
    } else {
        println!("FAIL [rust] {name}: {detail:?}");
        FAILURES.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Deserialize)]
struct AddParams {
    a: i64,
    b: i64,
}

struct Greeter {
    done: Arc<Notify>,
}

moleculer_rs::error_class!(NotFoundError, client, 404, "NOT_FOUND");

#[service(name = "rust-greeter")]
impl Greeter {
    #[action]
    async fn hello(&self, ctx: Context) -> Result<String> {
        Ok(format!("Hello from Rust, called by {}", ctx.node_id))
    }

    #[action]
    async fn add(&self, _ctx: Context, p: AddParams) -> Result<i64> {
        Ok(p.a + p.b)
    }

    /// Removes `rust-late`, the service added at run time.
    #[action]
    async fn drop_late(&self, ctx: Context) -> Result<bool> {
        ctx.broker.remove_service("rust-late").await?;
        Ok(true)
    }

    /// Only this node may call it: the JS node must not register it.
    #[action(visibility = "protected")]
    async fn internal(&self, _ctx: Context) -> Result<bool> {
        Ok(true)
    }

    #[action(params = r#"{ "name": "string|min:3" }"#)]
    async fn checked(&self, ctx: Context) -> Result<Value> {
        Ok(ctx.params["name"].clone())
    }

    /// Answers with its params: the JSONExt pass checks how JS types arrive.
    #[action]
    async fn echo(&self, ctx: Context) -> Result<Value> {
        Ok(ctx.params)
    }

    #[action]
    async fn status(&self, ctx: Context) -> Result<Value> {
        ctx.meta.insert("$statusCode", 201);
        Ok(json!({ "user": ctx.meta.get("user") }))
    }

    #[action]
    async fn fail(&self, _ctx: Context) -> Result<()> {
        Err(Error::client("Rust says no", "RUST_NO"))
    }

    #[action]
    async fn gone(&self, _ctx: Context) -> Result<()> {
        Err(NotFoundError::new("Rust says gone").with_data(json!({ "id": 7 })))
    }

    /// Nested calls into Node.js; meta set there must come back here.
    #[action]
    async fn chain(&self, ctx: Context) -> Result<Value> {
        let sum = ctx.call("js-math.add", json!({ "a": 20, "b": 22 })).await?;
        let meta = Map::from_iter([("user".to_owned(), json!("chain"))]);
        let opts = CallOptions {
            meta: Some(meta),
            ..Default::default()
        };
        let user = ctx.call_with("js-math.meta", json!({}), opts).await?;
        Ok(json!({ "sum": sum, "user": user, "fromJs": ctx.meta.get("fromJs") }))
    }

    /// Reads the request stream sent by Node.js.
    #[action]
    async fn upload(&self, ctx: Context) -> Result<Value> {
        let stream = ctx.stream.clone();
        let bytes = match stream {
            Some(stream) => stream.bytes().await?,
            None => return Err(Error::client("No stream", "NO_STREAM")),
        };
        let text = String::from_utf8_lossy(&bytes);
        Ok(json!({ "name": ctx.params["name"], "size": bytes.len(), "text": text }))
    }

    /// Answers with a stream.
    #[action]
    async fn download(&self, ctx: Context) -> Result<()> {
        let chunks = ["x", "y", "z"].map(Chunk::from);
        ctx.reply_stream(Stream::from_chunks(chunks, false));
        Ok(())
    }

    #[event("js.hello")]
    async fn js_hello(&self, ctx: Context) -> Result<()> {
        let ok = ctx.params["from"] == "js" && &*ctx.node_id == "js-node";
        check("event js.hello received", ok, &ctx.params);
        Ok(())
    }

    /// Request headers and a local from the `before` hook; answers with a response header.
    #[action]
    async fn headers(&self, ctx: Context) -> Result<Value> {
        ctx.set_response_header("x-rust", 1);
        Ok(json!({ "headers": ctx.headers(), "local": ctx.local("seen") }))
    }

    #[event("js.headers")]
    async fn js_headers(&self, ctx: Context) -> Result<()> {
        let ok = v4() || no_version_check() || ctx.header("h") == Some(json!("js"));
        check("event headers from js", ok, ctx.headers());
        Ok(())
    }

    /// Fails once with a retryable error; its own retry policy makes callers try again.
    #[action(
        retry_policy = RetryPolicy { retries: 3, delay: Duration::from_millis(10), ..Default::default() },
        tracing = false
    )]
    async fn once(&self, _ctx: Context) -> Result<Value> {
        match FLAKY_CALLS.fetch_add(1, Ordering::Relaxed) {
            0 => Err(Error::server("flaky")),
            n => Ok(json!(n + 1)),
        }
    }

    /// Payloads that fail the schema never reach the handler.
    #[event(
        "js.checked",
        params = r#"{ "n": "number" }"#,
        bulkhead = Bulkhead { concurrency: 1, ..Default::default() }
    )]
    async fn js_checked(&self, _ctx: Context) -> Result<()> {
        CHECKED_EVENTS.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    #[event("js.done")]
    async fn js_done(&self, _ctx: Context) -> Result<()> {
        self.done.notify_one();
        Ok(())
    }
}

fn typed_service() -> Service {
    // The same schema as `typedSchema` in node.js: its errors must match fastest-validator's.
    let typed = Action::new("typed", |_ctx: Context| async { Ok(true) }).params(json!({
        "tags": { "type": "record", "value": "number" },
        "pair": { "type": "tuple", "items": ["string", "number"] },
        "mac": "mac",
        "card": "luhn",
        "price": "currency",
    }));
    Service::new("rust-typed").action(typed)
}

/// Named as Moleculer names them: `rust-plain` despite version 2, and a bare `rust-bare-hi`.
fn naming_services() -> [Service; 3] {
    let plain = Service::new("rust-plain")
        .version(2u32)
        .settings(json!({ "$noVersionPrefix": true }))
        .action(Action::new("hi", |_ctx: Context| async { Ok("plain") }));
    let bare = Service::new("rust-bare")
        .settings(json!({ "$noServiceNamePrefix": true }))
        .action(Action::new("rust-bare-hi", |_ctx: Context| async {
            Ok("bare")
        }));
    // Options other nodes must see: the action timeout and a custom property.
    let slow = Action::new("slow", |_ctx: Context| async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        Ok("late")
    });
    let compat = Service::new("rust-compat")
        .action(slow.timeout(Duration::from_millis(50)))
        .action(
            Action::new("props", |_ctx: Context| async { Ok(true) })
                .prop("openapi", json!({ "summary": "props" })),
        );
    [plain, bare, compat]
}

/// Tags every outgoing call through the middleware `call` hook.
struct TagCalls;

impl Middleware for TagCalls {
    fn call(&self, next: CallHandler) -> CallHandler {
        Arc::new(move |mut req: CallRequest| {
            let meta = req.opts.meta.get_or_insert_with(Map::new);
            meta.insert("viaHook".into(), true.into());
            next(req)
        })
    }

    fn started(&self, _broker: &ServiceBroker) -> BoxFuture<Result<()>> {
        STARTED_HOOK.store(true, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }
}

fn tls_ca() -> Option<String> {
    std::env::var("TLS_CA").ok().filter(|ca| !ca.is_empty())
}

/// Protocol version 4 (Moleculer 0.14) has no request or event headers.
fn v4() -> bool {
    std::env::var("PROTOCOL_VERSION").as_deref() == Ok("4")
}

/// DISABLE_VERSION_CHECK: the two nodes speak different versions with the version check off, so no
/// headers cross between them.
fn no_version_check() -> bool {
    std::env::var_os("DISABLE_VERSION_CHECK").is_some()
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing_subscriber::filter::LevelFilter::INFO)
        .init();
    let url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "nats://127.0.0.1:4222".into());
    let serializer = match std::env::var("SERIALIZER").as_deref() {
        Ok("MsgPack" | "Notepack") => Serializer::MsgPack,
        Ok("CBOR") => Serializer::Cbor,
        Ok("JSONExt") => Serializer::JsonExt,
        _ => Serializer::Json,
    };
    let done = Arc::new(Notify::new());
    let builder = ServiceBroker::builder()
        .namespace(std::env::var("NAMESPACE").unwrap_or_default())
        .disable_balancer(std::env::var_os("DISABLE_BALANCER").is_some_and(|v| !v.is_empty()))
        .node_id("rust-node")
        .serializer(serializer)
        .request_timeout(Duration::from_secs(5))
        .disable_version_check(no_version_check())
        // PROTOCOL_VERSION=4: the other node is Moleculer 0.14.
        .protocol_version(if v4() {
            ProtocolVersion::V4
        } else {
            ProtocolVersion::V5
        })
        // `rust-chain.deep` calls itself until this stops it.
        .max_call_level(4)
        .metadata(Map::from_iter([("region".to_owned(), json!("test"))]))
        .metrics_reporter(EventReporter::new().interval(Duration::from_millis(300)))
        // The JS node reads these spans in its tracing check.
        .tracing(
            Tracing::default().exporter(EventExporter::new(EventExporterOptions {
                interval: Duration::from_millis(200),
                ..Default::default()
            })),
        )
        .middleware(ActionLogger::new().whitelist(vec!["rust-greeter.*".into()]))
        .middleware(TagCalls)
        // Context, event and ping IDs `rs-1`, `rs-2`...: the JS node checks an event ID.
        .uid_generator({
            let next = Arc::new(AtomicU64::new(0));
            move || format!("rs-{}", next.fetch_add(1, Ordering::Relaxed) + 1)
        })
        // Marks errors from other nodes, so "error from js" sees it ran.
        .error_regenerator(|mut err| {
            if let Some(Value::Object(data)) = &mut err.data {
                data.insert("regenerated".into(), true.into());
            }
            err
        })
        .service(
            Service::from(Greeter { done: done.clone() })
                .settings(json!({ "greeting": "hi", "secret": "x", "$secureSettings": ["secret"] }))
                .metadata(json!({ "lang": "rust" }))
                .before("headers", |ctx: Context| async move {
                    ctx.set_local("seen", true);
                    Ok(ctx)
                }),
        )
        .service(typed_service());
    let builder = naming_services()
        .into_iter()
        .chain(interop_parity::services())
        .fold(builder, |b, svc| b.service(svc));
    // The discoverers read their keys once per heartbeat, and the first round can come before
    // the other node has written its keys: keep it short, as node.js does.
    let builder = match std::env::var("DISCOVERER").is_ok_and(|d| !d.is_empty()) {
        true => builder
            .heartbeat_interval(Duration::from_secs(2))
            .heartbeat_timeout(Duration::from_secs(6)),
        false => builder,
    };
    let broker = match std::env::var("TRANSPORTER").as_deref() {
        Ok("TCP") => builder.transporter(Tcp::new(TcpOptions {
            port: 6100,
            urls: vec!["127.0.0.1:6101/js-node".into()],
            udp_discovery: false,
            ..Default::default()
        })),
        Ok("TCP-UDP") => builder.transporter(Tcp::new(TcpOptions {
            port: 6100,
            udp_discovery: true,
            udp_port: 4455,
            ..Default::default()
        })),
        // TLS_CA: a test CA for servers that only speak TLS (rediss://, mqtts://, amqps://, kafkas://).
        Ok("Redis") => match tls_ca() {
            Some(ca) => {
                let mut redis = Redis::new(url).tls_ca_file(ca);
                // TLS_CLIENT_CERT and TLS_CLIENT_KEY: for a server that asks for a client certificate.
                if let (Ok(cert), Ok(key)) = (
                    std::env::var("TLS_CLIENT_CERT"),
                    std::env::var("TLS_CLIENT_KEY"),
                ) {
                    redis = redis.tls_client_cert(cert).tls_client_key(key);
                }
                builder.transporter(redis)
            }
            None => builder.transporter(Redis::new(url)),
        },
        Ok("MQTT") => match tls_ca() {
            Some(ca) => builder.transporter(Mqtt::new(url).tls_ca_file(ca)),
            None => builder.transporter(Mqtt::new(url)),
        },
        Ok("AMQP") => match tls_ca() {
            Some(ca) => builder.transporter(Amqp::new(url).tls_ca_file(ca)),
            None => builder.transporter(Amqp::new(url)),
        },
        Ok("AMQP10") => match tls_ca() {
            Some(ca) => builder.transporter(Amqp10::new(url).tls_ca_file(ca)),
            None => builder.transporter(Amqp10::new(url)),
        },
        Ok("Kafka") => match tls_ca() {
            Some(ca) => builder.transporter(Kafka::new(url).tls_ca_file(ca)),
            None => builder.transporter(Kafka::new(url)),
        },
        _ if std::env::var_os("TRANSMIT").is_some() => {
            let packed = Compression::new(Nats::new(url), CompressionMethod::Deflate, Some(0));
            builder.transporter(
                Encryption::new(
                    packed,
                    "0123456789abcdef0123456789abcdef",
                    "fedcba9876543210",
                )
                .expect("valid key and iv"),
            )
        }
        // Nodes find each other through Redis or etcd keys; packets still go over NATS.
        _ if std::env::var("DISCOVERER").is_ok_and(|d| d.starts_with("etcd3://")) => {
            let etcd = std::env::var("DISCOVERER").unwrap_or_default();
            builder.transporter(EtcdDiscoverer::new(Nats::new(url), etcd))
        }
        _ if std::env::var("DISCOVERER").is_ok_and(|d| !d.is_empty()) => {
            let redis = std::env::var("DISCOVERER").unwrap_or_default();
            builder.transporter(RedisDiscoverer::new(Nats::new(url), redis))
        }
        // The namespace pass also logs every packet through TransitLogger.
        _ if std::env::var("NAMESPACE").is_ok_and(|ns| !ns.is_empty()) => {
            builder.transporter(TransitLogger::new(Nats::new(url)))
        }
        _ => builder.transporter(Nats::new(url)),
    }
    .build();
    broker.start().await?;
    broker
        .wait_for_services(
            &["js-math", "js-plain", "v3.js-ver", "beta.js-ver", "js-feat"],
            Duration::from_secs(10),
        )
        .await?;
    // A service added at run time; the JS node removes it through `drop_late`.
    let late =
        Service::new("rust-late").action(Action::new("hi", |_ctx: Context| async { Ok("late") }));
    broker.add_service(late).await?;
    // Without the balancer, Moleculer joins its REQB queues only when it broadcasts INFO,
    // which can come just after an INFO answer to our DISCOVER listed the services.
    if broker.options().disable_balancer {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    let (tx, upload) = Stream::channel(4, false);
    tokio::spawn(async move {
        for part in ["hello ", "rust"] {
            let _ = tx.send(part).await;
        }
    });
    let opts = CallOptions {
        stream: Some(upload),
        ..Default::default()
    };
    let echo = match broker.call_stream("js-math.echo", json!({}), opts).await {
        Ok(stream) => stream.bytes().await,
        Err(err) => Err(err),
    };
    let echo = echo.map(|b| String::from_utf8_lossy(&b).into_owned());
    check(
        "stream to js and back",
        echo.as_deref().ok() == Some("HELLO RUST"),
        &echo,
    );

    check(
        "middleware started hook",
        STARTED_HOOK.load(Ordering::Relaxed),
        "",
    );
    let headers = Map::from_iter([("h".to_owned(), json!("rs"))]);
    let opts = CallOptions {
        headers: Some(headers.clone()),
        ..Default::default()
    };
    let echoed = broker.call_with("js-math.headers", json!({}), opts).await;
    let ok = echoed.as_ref().is_ok_and(|v| {
        (v4() || no_version_check() || v["headers"]["h"] == "rs") && v["viaHook"] == true
    });
    check("headers to js, meta from call hook", ok, &echoed);
    let named = broker
        .mcall([("js-plain.hi", json!({})), ("js-bare-hi", json!({}))])
        .await;
    let ok = named.as_ref().ok() == Some(&vec![json!("plain"), json!("bare")]);
    check("JS $noVersionPrefix and $noServiceNamePrefix", ok, &named);
    let flaky = broker.call("js-math.flaky", ()).await;
    check(
        "retry by the JS action's policy",
        flaky.as_ref().ok() == Some(&json!(2)),
        &flaky,
    );
    let opts = EventOptions {
        headers: Some(headers),
        ..Default::default()
    };
    broker.emit_with("rust.headers", json!({}), opts).await?;

    let sum = broker.call("js-math.add", json!({ "a": 1, "b": 2 })).await;
    check(
        "call js-math.add",
        sum.as_ref().ok() == Some(&json!(3)),
        &sum,
    );

    match broker.call("js-math.fail", ()).await {
        Ok(res) => check("error from js", false, res),
        Err(err) => {
            let ok = err.name == "MoleculerClientError"
                && err.code == 418
                && err.kind == "JS_NO"
                && err.node_id.as_deref() == Some("js-node")
                && err.data == Some(json!({ "why": "test", "regenerated": true }));
            check("error from js", ok, &err);
        }
    }

    // Moleculer lets a handler throw anything: the message of the error is the thrown value.
    match broker.call("js-math.throwObject", ()).await {
        Ok(res) => check("non-error thrown by js", false, res),
        Err(err) => {
            let ok = err.name == "MoleculerError" && err.message == r#"{"a":1}"# && err.code == 500;
            check("non-error thrown by js", ok, &err);
        }
    }

    let local = broker.call("rust-greeter.internal", ()).await;
    check("protected action called locally", local.is_ok(), &local);
    let hidden = broker.call("js-math.secret", ()).await;
    let ok = matches!(&hidden, Err(err) if err.name == "ServiceNotFoundError");
    check("protected JS action not registered", ok, &hidden);

    let pong = broker.ping("js-node", Duration::from_secs(2)).await;
    let ok = pong.as_ref().is_some_and(|p| p["nodeID"] == "js-node");
    check("ping js node", ok, &pong);

    let opts = CallOptions {
        node_id: Some("js-node".into()),
        ..Default::default()
    };
    let health = broker.call_with("$node.health", json!({}), opts).await;
    let ok = health
        .as_ref()
        .is_ok_and(|h| h["client"]["type"] == "nodejs" && h["cpu"]["cores"].as_u64() > Some(0));
    check("$node.health on js", ok, &health);

    let calls = [
        ("js-math.add", json!({ "a": 1, "b": 1 })),
        ("js-math.add", json!({ "a": 2, "b": 2 })),
    ];
    let both = broker.mcall(calls).await;
    check(
        "mcall to js",
        both.as_ref().ok() == Some(&vec![json!(2), json!(4)]),
        &both,
    );

    let missing = broker.call("js-math.nothing", ()).await;
    let ok = matches!(&missing, Err(err) if err.name == "ServiceNotFoundError");
    check("unknown action", ok, &missing);

    // `utils.match` quirk: `quirk*` matches `quirk.x`, so the JS subscriber gets it.
    broker.emit("quirk.x", json!({})).await?;
    let slow = broker.call("js-math.slow", ()).await;
    let ok = matches!(&slow, Err(err) if err.name == "RequestTimeoutError");
    check("JS action timeout from INFO", ok, &slow);

    broker.emit("rust.ping", json!({ "from": "rust" })).await?;
    broker
        .broadcast("rust.broadcast", json!({ "from": "rust" }))
        .await?;

    interop_parity::checks(&broker).await;

    let finished = tokio::time::timeout(Duration::from_secs(20), done.notified()).await;
    check("node.js finished its checks", finished.is_ok(), "timed out");
    let checked = CHECKED_EVENTS.load(Ordering::Relaxed);
    check("event params checked", checked == 1, checked);
    broker.stop().await?;
    std::process::exit(i32::from(FAILURES.load(Ordering::Relaxed) > 0));
}

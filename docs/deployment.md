# Deployment

## Stopping

`broker.run()` starts the broker and stops it on Ctrl+C or SIGTERM: it tells the other nodes, runs the
`stopped` hooks and disconnects. A second signal makes `run` return without waiting for the rest. Do not wait for `ctrl_c()` yourself; Docker and Kubernetes send SIGTERM.

```rust,ignore
let broker = ServiceBroker::builder()
    .tracking(Duration::from_secs(5)) // stop waits up to 5 s for running requests
    .service(Math)
    .build();
broker.run().await
```

Streams that never end, such as server-sent events, hold the stop for that long. End them from a `stopped`
hook: see [Stopping](../crates/moleculer-rs-web/README.md#stopping) in the gateway's README.

`tracking` does not bound the whole stop: a `stopped` hook that hangs keeps the process alive. Add a
deadline of your own, below the grace period of the platform (10 s in Docker, 30 s in Kubernetes):

```rust,ignore
use tokio::signal::unix::{SignalKind, signal};

let mut term = signal(SignalKind::terminate())?; // tokio features `signal` and `time`
tokio::spawn(async move {
    term.recv().await;
    tokio::time::sleep(Duration::from_secs(8)).await;
    std::process::exit(1);
});
broker.run().await
```

(`?` here needs a `main` whose error type takes `std::io::Error`, such as `Box<dyn std::error::Error>`.)

## A gateway node

The HTTP gateway can run on nodes of its own, with no other service. It finds the actions of the cluster
through the transporter, so services come and go without a change to it, and only these nodes need a public
port:

```rust,ignore
let mut api = RouteConfig::new("/api");
api.auto_aliases = true;                                 // the `rest` paths of the actions
api.whitelist = Some(vec!["users.*".into(), "orders.*".into()]);

let broker = BrokerBuilder::from_env()?.build();         // TRANSPORTER=nats://nats:4222
broker.add_service(ApiGateway::new(Settings::default().port(3000).route(api))).await?;
broker.run().await
```

Run two or more behind a load balancer. List what is public in `whitelist`: without one, a route serves every
published action of the cluster.

## Node ID

Every node needs its own node ID within its namespace. **Two nodes with one ID stop each other**, the one
already running too, and `run` returns a `NODEID_CONFLICT` error. The default, `<hostname>-<pid>`, is
different in every container. If you set `NODEID`, set it per instance, never per service or deployment.

## Configuration

`BrokerBuilder::from_env()` builds the broker from the [environment variables](environment-variables.md).
A setter called after it wins over the variable. To set a default in code that a variable can change, set
it first and apply the environment over it with `with_env()`:

```rust,ignore
// NODEID and TRANSPORTER cannot change these:
let fixed = BrokerBuilder::from_env()?.node_id("api");

// NODEID replaces "api" when it is set:
let default = BrokerBuilder::default().node_id("api").with_env()?;
```

## Logs and health

Nothing is printed without a `tracing` subscriber: enable the `logging` feature and call `init_logging()`.

For an HTTP probe, add an action that checks what the service needs, and alias it in the gateway for `GET`
and `HEAD`:

```rust,ignore
let health = Service::new("health")
    .action(Action::new("check", |_ctx: Context| async { Ok(json!({ "ok": true })) }));
let route = RouteConfig::new("/")
    .alias("GET health", "health.check")
    .alias("HEAD health", "health.check");
```

Without a gateway, ask the node from the cluster: `$node.health` (for example with the
[`mol` CLI](../crates/moleculer-rs-cli/README.md)).

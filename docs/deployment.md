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

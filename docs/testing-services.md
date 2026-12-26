# Testing services

## One broker, no transporter

A broker without a transporter runs everything in the process. Start it, call, assert. The `#[tokio::test]`
attribute needs `tokio` with the `macros` and `rt` features.

```rust,ignore
#[tokio::test]
async fn adds() -> Result<()> {
    let broker = ServiceBroker::builder().service(Math).build();
    broker.start().await?;

    assert_eq!(broker.call("math.add", json!({ "a": 1, "b": 2 })).await?, json!(3));

    let err = broker.call("math.add", json!({})).await.unwrap_err();
    assert_eq!(err.code, 422);

    broker.stop().await
}
```

## Mocking the services yours calls

Add a small service under the real name, and record what reaches it. `emit` returns after the local
handlers have run, so there is nothing to wait for.

```rust,ignore
let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

let spy = Service::new("spy").event(Event::new("user.created", move |ctx: Context| {
    let tx = tx.clone();
    async move {
        let _ = tx.send(ctx.params);
        Ok(())
    }
}));
let mail = Service::new("mail").action(Action::new("send", |_ctx: Context| async { Ok(true) }));

let broker = ServiceBroker::builder().service(Users).service(mail).service(spy).build();
broker.start().await?;
broker.call("users.create", json!({ "name": "Ann" })).await?;
assert_eq!(rx.recv().await.unwrap()["name"], "Ann");
```

## Two nodes in one process

`Fake` is a transporter in memory, so packets, serialization and balancing are real. Give each broker its
own node ID (the default is the same within a process) and each test its own namespace (tests run in
parallel on one bus).

```rust,ignore
use std::time::Duration;
use moleculer_rs::Fake;

let node = |id: &str| {
    ServiceBroker::builder()
        .node_id(id)
        .namespace("test-remote-add")
        .transporter(Fake::new())
};
let server = node("server").service(Math).build();
let client = node("client").build();
server.start().await?;
client.start().await?;
client.wait_for_services(&["math"], Duration::from_secs(2)).await?;

assert_eq!(client.call("math.add", json!({ "a": 1, "b": 2 })).await?, json!(3));
client.stop().await?;
server.stop().await?;
```

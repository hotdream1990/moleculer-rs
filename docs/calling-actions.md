# Calling actions

## Params and results as types

A handler can take its params as a struct and return one. Params that do not fit are refused with a 422
`ValidationError` before the handler runs. Add `serde` with the `derive` feature.

```rust,ignore
#[derive(Deserialize)]
struct GetUser { id: u64 }

#[derive(Serialize, Deserialize)]
struct User { id: u64, name: String }

#[action]
async fn get(&self, ctx: Context, p: GetUser) -> Result<User> { /* .. */ }
```

The calling side works on JSON (`Value`): build the params with `json!` and decode the result yourself.

```rust,ignore
use moleculer_rs::serde_json;

let res = ctx.call("users.get", json!({ "id": 1 })).await?;
let user: User = serde_json::from_value(res)?;
ctx.emit("user.seen", serde_json::to_value(&user)?).await?;
```

Inside a handler use `ctx.call`, not `ctx.broker.call`: only `ctx.call` passes meta, the request ID, the
call level and the timeout on.

## Timeout and retries

```rust,ignore
let broker = ServiceBroker::builder()
    .request_timeout(Duration::from_secs(5))           // default: no timeout
    .retry_policy(RetryPolicy::default().retries(3));  // default: no retries

let opts = CallOptions::default()
    .timeout(Duration::from_secs(2))
    .retries(1)                                        // only with a retry policy
    .fallback(Fallback::value(json!([])));
let res = broker.call_with("users.list", json!({}), opts).await?;
```

A retry policy repeats errors marked `retryable` (see [errors.md](errors.md)). Retry only actions that
are safe to run twice. `#[action(timeout = 2000)]` sets the timeout of one action, in milliseconds.

## Meta

`ctx.meta` travels with the call and into nested calls, and changes made by the called action flow back.
It is not a map: use `get` (returns `Option<Value>`), `insert`, `remove` and `to_map`.

```rust,ignore
let tenant = ctx.meta.get("tenant").and_then(|v| v.as_str().map(str::to_owned));
ctx.meta.insert("seen", true);

let mut meta = Map::new();
meta.insert("tenant".into(), "acme".into());
broker.call_with("users.list", json!({}), CallOptions::default().meta(meta)).await?;
```

A key can be there and hold `null`: the gateway sets `meta.user` to `null` when `authentication` returns
no user. Check the value (`is_some_and(|u| !u.is_null())`), not only that the key exists.

## Streams

Send one with the call, and answer with one:

```rust,ignore
let (tx, stream) = Stream::channel(16, false);
tokio::spawn(async move { tx.send("hello".as_bytes()).await });
let opts = CallOptions::default().stream(stream);
let (_res, reply) = ctx.call_with_stream("files.echo", json!({}), opts).await?;

// in files.echo
if let Some(input) = ctx.stream.clone() {
    ctx.reply_stream(input);
}
```

`stream.next().await` reads it chunk by chunk, `stream.bytes().await` reads all of it.

Uploads through the gateway arrive the same way, in `ctx.stream`. With a `multipart:` alias each file is
one call, and `ctx.params` (not meta) holds `$fieldname`, `$filename`, `$encoding` and `$mimetype` next
to the form fields. With a `stream:` alias `ctx.params` holds the path and query params.

## Cache

`#[action(cache = true)]` does nothing, without a warning, unless the broker has a cacher
(`.cacher(MemoryCacher::new())`). After a write, clean it through the context, so a service needs no
handle of its own:

```rust,ignore
if let Some(cacher) = ctx.broker.cacher() {
    cacher.clean(&["users.**"]).await?;
}
```

A memory cacher is per node; see [cleaning after a write](features-in-detail.md#cleaning-after-a-write).

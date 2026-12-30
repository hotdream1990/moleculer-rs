# Calling actions

## Params and results as types

An argument of an action is the param of its name. One that is missing or does not fit is refused with a
422 `ValidationError` before the handler runs; `Option` is for a param that may be missing. The text of a
path or a query is read as the number or boolean that the argument needs.

```rust,ignore
#[action(rest = "GET /:id")]
async fn get(&self, id: u64, lang: Option<String>) -> Result<User> { /* .. */ }
```

The names and types are published as the `params` of the action, for OpenAPI and other nodes. Put `ctx: Context`
first when the handler needs it. For many params, or names in camel case, take one struct that derives
`Deserialize` (add `serde` with the `derive` feature); it is read from all the params. In a handler that
takes only `ctx`, `ctx.param::<u64>("id")?` reads one.

```rust,ignore
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NewUser { first_name: String, last_name: String }

#[action]
async fn create(&self, ctx: Context, user: NewUser) -> Result<User> { /* .. */ }
```

`call_as` gives the reply as a type, `call` as JSON (`Value`):

```rust,ignore
let user: User = ctx.call_as("users.get", json!({ "id": 1 })).await?;
let res = ctx.call("users.get", json!({ "id": 1 })).await?;
```

Inside a handler use `ctx.call`, not `ctx.broker.call`: only `ctx.call` passes meta, the request ID, the
call level and the timeout on.

## A client the compiler checks

`client = MathClient` makes a type with one method for each action of the block. A wrong action name, a
missing param or a wrong type then does not compile:

```rust,ignore
#[service(name = "math", client = MathClient)]
impl Math {
    #[action]
    async fn add(&self, a: i64, b: i64) -> Result<i64> { Ok(a + b) }
}

// in a handler of any service
let sum = Math::client(&ctx).add(1, 2).await?;

// outside a handler, and with options
let opts = CallOptions::default().timeout(Duration::from_secs(2));
let sum = Math::client(&broker).with_options(opts).add(1, 2).await?;
```

It is a normal call of `math.add`: balanced over the nodes, with meta, timeout, retries and cache. The node
that calls needs only the type, not the service, so a service that other binaries call belongs in a library
crate they share. String calls keep working next to it, and are the way to call services in other languages.

- A struct among the params needs `Serialize` too, and one in the reply `Deserialize`.
- `None` is sent as a missing param. An action that takes only `ctx` gets a method that takes JSON.
- The reply is read as the type that the method returns: an `after` hook that changes its shape makes the call
  fail with `INVALID_REPLY`.
- Not covered: actions of mixins, services with type parameters, replies that are streams, and the settings
  `$noVersionPrefix` and `$noServiceNamePrefix`.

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

Between nodes, use the `MsgPack` [serializer](serializers.md) for many or large streams of bytes: it sends them
as they are. JSON writes each byte as a number, which takes about four times the size and much more CPU, and the
other answers of the node wait behind those packets.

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

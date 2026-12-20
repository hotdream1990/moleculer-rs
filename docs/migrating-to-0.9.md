# Migrating from 0.8 to 0.9

0.9 changes the shape of the API so that later releases do not break your code: the options structs, the data structs and the enums that may grow are `#[non_exhaustive]`, and each options struct has chained setters. Behavior, defaults, error names, metric names and the wire format are the same.

The crates that change are `moleculer-rs-core`, `moleculer-rs-web`, `moleculer-rs-transporter-tcp`, `moleculer-rs-transmit` and `moleculer-rs` (0.9.0). The other crates need no change; a plugin that builds one of the types below needs the same edit.

## Options structs: a literal becomes setters

A struct literal and `..Default::default()` do not compile outside the crate that defines a `#[non_exhaustive]` struct. Start from `Type::default()` and call the setters, which are named like the fields. A setter of an `Option<T>` field takes a `T`; to put a `None` back, assign the field (`o.timeout = None;`, fields stay public). A `Vec<String>` field takes any iterator of strings.

| Before | After |
|---|---|
| `CallOptions { timeout: Some(d), node_id: Some("b".into()), ..Default::default() }` | `CallOptions::default().timeout(d).node_id("b")` |
| `EventOptions { groups: vec!["g".into()], ..Default::default() }` | `EventOptions::default().groups(["g"])` |
| `RetryPolicy { enabled: true, retries: 3, ..Default::default() }` | `RetryPolicy::default().enabled(true).retries(3)` |
| `CircuitBreaker { threshold: 0.3, ..Default::default() }` | `CircuitBreaker::default().threshold(0.3)` |
| `Bulkhead { enabled: true, concurrency: 4, ..Default::default() }` | `Bulkhead::default().enabled(true).concurrency(4)` |
| `BodyParsers { json: Some(JsonOptions { limit: 1 << 20, ..Default::default() }), ..BodyParsers::none() }` | `BodyParsers::none().json(JsonOptions::default().limit(1 << 20))` |
| `BusboyConfig { limits: BusboyLimits { files: Some(1), ..Default::default() }, ..Default::default() }` | `BusboyConfig::default().limits(BusboyLimits::default().files(1))` |
| `BusboyConfig { on_file_size_limit: Some(Callback(Arc::new(f))), ..Default::default() }` | `BusboyConfig::default().on_file_size_limit(f)` |
| `RateLimit { limit: 5, window: d, store: Some(factory), ..Default::default() }` | `RateLimit::default().limit(5).window(d).store(factory)` |
| `TcpOptions { udp_discovery: false, urls, ..Default::default() }` | `TcpOptions::default().udp_discovery(false).urls(urls)` |

The same goes for `EventExporterOptions`, `LockOptions`, `Sampling`, `MetricsOptions`, `MetricFilter`, `CpuUsageOptions`, `LatencyOptions`, `ShardOptions` (core), `UrlencodedOptions`, `RawOptions`, `TextOptions`, `QsOptions`, `AssetsOptions` (web). `BrokerOptions`, `CacheOptions`, `BulkheadOptions`, `CircuitBreakerOptions`, `RetryOptions`, `MetricOptions`, `SpanOptions`, `Tracing`, `TagFields`, `Cors`, `Https`, `Assets` and `ErrorReply` already had their builders (`BrokerBuilder` for `BrokerOptions`); they only became `#[non_exhaustive]`, and a few setters were added (`CacheOptions::enabled`, `SpanOptions::{id, kind, service, sampled, priority}`, `Assets::options`).

## Data the library gives you

`ActionDef`, `EventDef`, `ServiceDef`, `ServiceInfo`, `ServiceStatus`, `EventInfo`, `EventListener`, `McallDef`, `CallRequest`, `EventRequest`, `ErrorDetails`, `ErrorInfo`, `ClusterNode`, `SpanData`, `SpanLog`, `SpanService`, `MetricSnapshot`, `SeriesSnapshot`, `HistogramSnapshot`, `Quantiles` (core) and `Request`, `MiddlewareCall`, `AssetServe`, `Usage` (web) are `#[non_exhaustive]`. You read their fields as before; you cannot build one with a literal. A `let Request { a, b, .. } = req;` pattern needs the `..`.

## Enums: a `match` needs a `_` arm

`Strategy`, `Serializer`, `ProtocolVersion`, `PacketType`, `Fallback`, `HandlerTracing`, `Fields`, `SeriesValue` (core), `AliasKind`, `Etag`, `Origin`, `Flow`, `Mask` (web) and `CompressionMethod` (transmit) may get variants, so a `match` on one ends with `_ => ..`. Building a value (`Strategy::RoundRobin`) is the same. `Chunk`, `Visibility`, `Version`, `EventType`, `MetricKind`, `LabelValue`, `MappingPolicy` and `Dotfiles` stay exhaustive.

## Other changes

| Before | After |
|---|---|
| `Callback(Arc::new(f))` | `Callback::new(Arc::new(f))`, or the setter that takes the closure (`on_file_size_limit(f)`, `before_serve(f)`) |
| `moleculer_rs_web::errors::ERR_ORIGIN_NOT_FOUND` | removed: moleculer-web exports it but never throws it |
| `moleculer_rs_core::flatten_tags` | removed; it is 15 lines (`{"a": {"b": 1}}` to `{"a.b": 1}`), copy it if you use it |
| the type aliases `ErrorHandler`, `ErrorRegenerator`, `UidGenerator`, `BeforeHook`, `AfterHook`, `ErrorHook`, `Hook` (core) and `AfterCall`, `AliasFn`, `Authenticate`, `Authorize`, `BeforeCall`, `Middleware`, `OnError` (web) | no longer public; they named closure types that no signature of the API uses, pass a closure to the builder method instead |
| `impl BrokerBuilderEnv for MyBuilder` | the trait is sealed: only `BrokerBuilder` implements it |
| `Compression::new(t, method, Some(1024))` | `Compression::new(t, method)` (1024 is the default) |
| `Compression::new(t, method, Some(n))` | `Compression::new(t, method).threshold(n)` |
| `Compression::new(t, method, Some(0))` or `None` | `Compression::new(t, method).threshold(0)`: every packet is compressed |
| `Compression::with_max_inflated(n)` | `Compression::max_inflated_size(n)` (same default, 8 MiB) |
| `impl Codec for MyCodec` with `Result<Vec<u8>, String>` | `Result<Vec<u8>, CodecError>`: `CodecError::Failed(message)` takes the old string |
| `Encryption::new(t, key, iv)` returning `Result<_, String>` | `Result<_, CodecError>`: `InvalidKey` or `InvalidIv`, with the same message in `to_string()` |

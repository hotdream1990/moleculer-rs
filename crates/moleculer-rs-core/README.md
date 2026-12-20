# moleculer-rs-core

Core of moleculer-rs: broker, services, registry and transit.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

## Options types

Options and settings structs (`CallOptions`, `EventOptions`, `RetryPolicy`, `CircuitBreaker`, `Bulkhead`, `CacheOptions`, `Tracing`, `MetricsOptions` and the like) are `#[non_exhaustive]`, so a new field is never a breaking change. Build them with `Type::default()` (or `Type::new()`) and the chained setters, or assign a public field on a value. A struct literal, or `..Default::default()`, does not compile outside this crate.

```rust
use std::time::Duration;
use moleculer_rs_core::{CallOptions, CircuitBreaker, RetryPolicy};

let call = CallOptions::default().timeout(Duration::from_secs(2)).retries(3);
let retry = RetryPolicy::default().delay(Duration::from_millis(50));
let mut breaker = CircuitBreaker::default().threshold(0.3);
breaker.min_request_count = 10;
```

Data structs that the library produces (`EventInfo`, `SpanData`, `ClusterNode`, `MetricSnapshot`, ...) and the enums `Strategy`, `Serializer`, `ProtocolVersion`, `PacketType`, `Fallback`, `HandlerTracing`, `Fields` and `SeriesValue` are `#[non_exhaustive]` too: read their fields, and end a `match` on one with a `_` arm.

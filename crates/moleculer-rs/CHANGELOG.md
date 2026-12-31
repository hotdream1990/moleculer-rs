# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org).

## [Unreleased]

## [1.8.1](https://github.com/hotdream1990/moleculer-rs/compare/v1.8.0...v1.8.1) - 2026-12-31

### Other

- updated the following local packages: moleculer-rs-web

## [1.8.0](https://github.com/hotdream1990/moleculer-rs/compare/v1.7.1...v1.8.0) - 2026-12-30

### Added

- *(macros)* typed client of a service with `client = MathClient`

### Other

- compare the serializers, with a benchmark
- gRPC services behind actions, and gateway nodes

## [1.7.1](https://github.com/hotdream1990/moleculer-rs/compare/v1.7.0...v1.7.1) - 2026-12-28

### Fixed

- *(moleculer-rs)* document when strategy options are warned about
- *(moleculer-rs)* warn about plain variables spelt as after MOL_
- *(moleculer-rs)* apply strategy options to the current strategy, warn when cacher options have no effect

### Other

- add the changelog sections of moleculer-rs 1.7.0, core 1.5.0 and cli 0.13.0
- drop the affiliation note
- how to move from 0.12 or 0.13 to 1.x

## [1.7.0](https://github.com/hotdream1990/moleculer-rs/compare/v1.6.0...v1.7.0) - 2026-12-26

### Added

- *(core)* publish the version of moleculer-rs and the protocol of each node

### Other

- ask for core 1.5 inside the workspace

## [1.6.0](https://github.com/hotdream1990/moleculer-rs/compare/v1.5.0...v1.6.0) - 2026-12-26

### Changed

- the AMQP transporters of `from_env` are at 0.9: a request is acknowledged after its handler, and a node handles one request of a queue at a time by default

## [1.5.0](https://github.com/hotdream1990/moleculer-rs/compare/v1.4.0...v1.5.0) - 2026-12-26

### Added

- shorter handlers and start: the arguments of a handler are the params of their names, `ctx` is optional, and `BrokerBuilder::run` starts the broker and waits

## [1.4.0](https://github.com/hotdream1990/moleculer-rs/compare/v1.3.1...v1.4.0) - 2026-12-26

### Added

- *(moleculer-rs)* implement Debug for AnyTransporter

### Fixed

- *(moleculer-rs)* keep options set in code when variables change one field

### Other

- trace IDs across nodes, CI badge and TLS of the TRANSPORTER variable
- *(moleculer-rs)* show the signatures of the methods of #[service]
- add a quick start without a server and how-to pages
- how a producer learns that a stream is not read
- a changelog in every crate

## [1.3.1](https://github.com/hotdream1990/moleculer-rs/compare/v1.3.0...v1.3.1) - 2026-12-24

### Fixed

- export BrokerBuilder and BrokerBuilderEnv from the prelude

### Other

- Python services next to Rust with moleculerpy ([#71](https://github.com/hotdream1990/moleculer-rs/pull/71))
- event name wildcards and cache cleaning ([#68](https://github.com/hotdream1990/moleculer-rs/pull/68))

## [1.3.0](https://github.com/hotdream1990/moleculer-rs/compare/v1.2.0...v1.3.0) - 2026-12-23

### Added

- *(macros)* cache conditions, keygen and lock options, default visibility of a service

### Other

- cache hits skip hooks and handler; 1.x status line ([#63](https://github.com/hotdream1990/moleculer-rs/pull/63))

## [1.2.0](https://github.com/hotdream1990/moleculer-rs/compare/v1.1.0...v1.2.0) - 2026-12-23

### Added

- configure the plugins of from_env as Moleculer does ([#61](https://github.com/hotdream1990/moleculer-rs/pull/61))

### Other

- update the plugin crate docs to the generalised APIs

## [1.1.0](https://github.com/hotdream1990/moleculer-rs/compare/v1.0.0...v1.1.0) - 2026-12-22

### Added

- *(openapi)* OpenAPI 3.1 document and Swagger UI of the gateways' HTTP API ([#47](https://github.com/hotdream1990/moleculer-rs/pull/47))

### Other

- restore the README that the openapi merge replaced with a link target

## [1.0.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.13.1...v1.0.0) - 2026-12-22

### Added

- [**breaking**] release moleculer-rs as 1.0 with only the 1.0 crates: every other plugin is a crate of its own. See [Migrating to 1.x](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/migrating-to-1.md)

## [0.13.1](https://github.com/hotdream1990/moleculer-rs/compare/v0.13.0...v0.13.1) - 2026-12-22

### Added

- *(macros)* settings, metadata and mixins on #[service], openapi on #[action]

## [0.13.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.12.0...v0.13.0) - 2026-12-22

### Added

- *(web)* [**breaking**] release moleculer-rs-web as 1.0

## [0.12.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.11.0...v0.12.0) - 2026-12-21

### Added

- [**breaking**] move the other crates to moleculer-rs-core 1
- [**breaking**] release the core, macros, transmit and the NATS, Redis and TCP transporters as 1.0

### Other

- name the Moleculer versions, 0.14 and 0.15, before the protocol versions

### Changed

- [**breaking**] `moleculer-rs-core`, `moleculer-rs-macros`, `moleculer-rs-transmit`, `moleculer-rs-transporter-nats`, `moleculer-rs-transporter-redis` and `moleculer-rs-transporter-tcp` are 1.0.0 and follow semantic versioning from here: a change that breaks their API takes a new major version. The API, defaults, error names, metric names and wire format are those of the previous release, nothing changes in behavior. The other crates depend on `moleculer-rs-core = "1"` and are released again with it; they stay 0.x.

## [0.11.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.10.0...v0.11.0) - 2026-12-21

### Added

- *(sqlx)* [**breaking**] move to sqlx 0.9

### Changed

- *(sqlx)* [**breaking**] Move to sqlx 0.9 (0.9.1). `moleculer_rs_sqlx::sqlx` (and `moleculer_rs::sqlx`) is sqlx 0.9, so a library that shares the pool with it, such as SeaORM 2, must be on the same major; the types of a `Pool` and a `PoolConn` in queries are the ones of sqlx 0.9. Needs Rust 1.94: `moleculer-rs-sqlx`, `moleculer-rs-cron-sqlx`, `moleculer-rs-outbox-sqlx`, `moleculer-rs-jobs-sqlx`, `moleculer-rs-rate-limit-sqlx` and the features of `moleculer-rs` with `sqlx` in their name declare `rust-version = "1.94"`; the rest of the workspace stays on 1.91 (CI checks both). In your code: sqlx 0.9 takes only a literal as SQL text, so text built at run time goes in as `sqlx::AssertSqlSafe(text)` (this includes the `String` that `Filter::build` returns, whose `head` and `tail` you wrote); `TransactionManager` is no longer re-exported by sqlx. The pool is not changed: sqlx 0.9.1 still pings every connection on release, so `Pool` stays. Behavior, defaults, error names and metric names do not change.

## [0.10.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.9.1...v0.10.0) - 2026-12-21

### Fixed

- *(moleculer-rs)* [**breaking**] raise the facade to 0.10 for the sqlx pool change that 0.9.1 carried as a patch

### Changed

- *(moleculer-rs)* [**breaking**] 0.9.1 carried the one-pool change of `moleculer-rs-sqlx` 0.3 under a patch version, although it breaks code that uses the `sqlx` feature: `Pg::pool()` gives a `Pool`, and `Pg::fast_pool()`, `Pg::lease()` and `sqlx::PgPool` are gone (the details are under 0.9.1). 0.10.0 is the same code under a version that says so. A crate that does not use the `sqlx` feature changes nothing but the version: ask for `moleculer-rs = "0.10"`. The plugins and every other crate are unchanged.

## [0.9.1](https://github.com/hotdream1990/moleculer-rs/compare/v0.9.0...v0.9.1) - 2026-12-21

### Other

- updated the following local packages: moleculer-rs-sqlx, moleculer-rs-cron-sqlx, moleculer-rs-jobs-sqlx, moleculer-rs-outbox-sqlx, moleculer-rs-rate-limit-sqlx

### Changed

- *(sqlx)* [**breaking**] One pool. `Pg::pool()` gives a `Pool` that does not ping a connection when it goes back after a query that ended normally, and `Pg::acquire()` gives a `PoolConn`; sqlx's `PgPool` is no longer offered. sqlx pings every connection on release and no option turns that off, so a short query cost two round trips; on short queries the pool gave twice the requests per second (8,400 to 16,600 with one query per request, 2,760 to 5,490 with three, on a Mac with Postgres in Docker). A connection that may be in a state nobody knows (a query dropped half way, an error, a stream not read to its end, a transaction left open) is rolled back and pinged before it is used again. `&Pool` takes the place of `&PgPool` in `fetch_all`, `fetch_one`, `fetch_optional`, `fetch`, `execute`, `prepare` and `describe`; `begin()` makes transactions with savepoints as in sqlx; a `PoolConn` derefs to `PgConnection`, so `sqlx::migrate!().run(&mut *pg.acquire().await?)` works. It keeps `max_connections`, `min_connections`, `acquire_timeout`, `idle_timeout`, `test_before_acquire`, `test_after_idle`, the `$pg.*` events and the `moleculer.pg.*` metrics. `Pg::fast_pool()` and `Pg::lease()` of `moleculer-rs-sqlx` 0.2.2, which offered it next to the pool of sqlx, are gone: `pool()` and `acquire()` do the same. No `sqlx::Acquire` for the pool: a function that took `&mut Transaction<'_, Postgres>` takes `&mut PgConnection`, and `Tx::commit` returns this crate's `Error`, not `sqlx::Error`. The cron, jobs, outbox and rate-limit plugins use it. It is a stopgap until a sqlx release can skip that ping ([transact-rs/sqlx#4469](https://github.com/transact-rs/sqlx/issues/4469)); `pool()` then gives `PgPool` again under the same name `Pool`. Known limits (a query the caller gave up keeps its place until the server is done, `execute(&db)` of `BEGIN`, no `sqlx::Acquire`) are in the README of the crate. New dependency: `async-stream`.
- *(sqlx)* The pool logs a warning when it opens with a `PgOptions::test_after_idle` at or above `min(idle_timeout, max_lifetime)`: the pool's upkeep closes a connection idle for that long, so such a threshold hardly ever pings and each connection the server closed fails one query. Docs of `test_after_idle` and `idle_timeout` say so: use 1 to 5 s, raise `idle_timeout` above a higher threshold, or use `None`.

## [0.9.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.8.3...v0.9.0) - 2026-12-20

### Added

- *(transmit)* [**breaking**] give codec failures a type and Compression a threshold setter
- [**breaking**] move the facade, the CLI and the plugins to the 0.9 API, seal BrokerBuilderEnv

### Other

- document the transporter surface of Cluster and the macros and facade pairing

The API changes shape so that later releases do not break it: the options structs, the data structs and the enums that may grow are `#[non_exhaustive]`, and every options struct has chained setters. Behavior, defaults, error names, metric names and the wire format do not change. `moleculer-rs-core`, `moleculer-rs-web`, `moleculer-rs-transporter-tcp`, `moleculer-rs-transmit` and `moleculer-rs` (0.9.0) take a new minor version; [docs/migrating-to-0.9.md](docs/migrating-to-0.9.md) lists the old and the new form of each change.

### Added

- *(core)* Setters, named like the fields, on `CallOptions`, `EventOptions`, `RetryPolicy`, `CircuitBreaker`, `Bulkhead`, `LockOptions`, `Sampling`, `CpuUsageOptions`, `LatencyOptions`, `ShardOptions`, `EventExporterOptions`, `MetricsOptions` and `MetricFilter`, so `CallOptions::default().timeout(d).node_id("b")` replaces a struct literal; also `CacheOptions::enabled` and `SpanOptions::{id, kind, service, sampled, priority}`.
- *(web)* Setters on `BodyParsers`, `JsonOptions`, `UrlencodedOptions`, `RawOptions`, `TextOptions`, `QsOptions`, `RateLimit`, `BusboyConfig`, `BusboyLimits` and `AssetsOptions`, and `Assets::options`. A hook is given as a closure (`BusboyConfig::on_file_size_limit(|meta| ..)`, `RateLimit::ctx_key(..)`).
- *(tcp)* Setters on `TcpOptions`.
- *(transmit)* `CodecError` and `Compression::threshold`.
- *(core)* The docs of `Cluster` group its methods for transporter authors and say they are stable from 1.0.
- *(moleculer-rs)* A test checks that every `::moleculer_rs::` path the `#[service]` macro writes is exported by the crate, and the docs of `moleculer-rs-macros` say to use it through `moleculer-rs`.

### Changed

- *(core, web, tcp)* **Breaking**: these structs are `#[non_exhaustive]`, so a struct literal and `..Default::default()` of them no longer compile outside their crate (use `Type::default()` and the setters, or assign a field of a value): in core `CallOptions`, `EventOptions`, `BrokerOptions`, `RetryPolicy`, `CircuitBreaker`, `Bulkhead`, `LockOptions`, `Sampling`, `CpuUsageOptions`, `LatencyOptions`, `ShardOptions`, `EventExporterOptions`, `MetricsOptions`, `MetricFilter`, `CacheOptions`, `BulkheadOptions`, `CircuitBreakerOptions`, `RetryOptions`, `MetricOptions`, `SpanOptions`, `Tracing`, `TagFields`; in web `BodyParsers`, `JsonOptions`, `UrlencodedOptions`, `RawOptions`, `TextOptions`, `QsOptions`, `RateLimit`, `BusboyConfig`, `BusboyLimits`, `AssetsOptions`, `Cors`, `Https`, `Assets`, `ErrorReply`; in tcp `TcpOptions`.
- *(core, web)* **Breaking**: the structs that the library builds and you read are `#[non_exhaustive]` (they cannot be built with a literal, and a `let` pattern needs `..`): `ActionDef`, `EventDef`, `ServiceDef`, `ServiceInfo`, `ServiceStatus`, `EventInfo`, `EventListener`, `McallDef`, `CallRequest`, `EventRequest`, `ErrorDetails`, `ErrorInfo`, `ClusterNode`, `SpanData`, `SpanLog`, `SpanService`, `MetricSnapshot`, `SeriesSnapshot`, `HistogramSnapshot`, `Quantiles`, and in web `Request`, `MiddlewareCall`, `AssetServe`, `Usage`.
- *(core, web, transmit)* **Breaking**: these enums are `#[non_exhaustive]`, so a `match` on one needs a `_` arm: `Strategy`, `Serializer`, `ProtocolVersion`, `PacketType`, `Fallback`, `HandlerTracing`, `Fields`, `SeriesValue`, `AliasKind`, `Etag`, `Origin`, `Flow`, `Mask`, `CompressionMethod`.
- *(web)* **Breaking**: `Callback` has a private field, built with `Callback::new(Arc::new(..))`; `errors::ERR_ORIGIN_NOT_FOUND` is removed (moleculer-web exports it and never throws it).
- *(core, web)* **Breaking**: the type aliases that no signature of the API uses are no longer public: `ErrorHandler`, `ErrorRegenerator`, `UidGenerator`, `BeforeHook`, `AfterHook`, `ErrorHook` and `Hook` in core, `AfterCall`, `AliasFn`, `Authenticate`, `Authorize`, `BeforeCall`, `Middleware` and `OnError` in web.
- *(core)* **Breaking**: `flatten_tags` is no longer exported (only `moleculer-rs-otel` used it, and it keeps its own copy).
- *(moleculer-rs)* **Breaking**: `BrokerBuilderEnv` is sealed (only `BrokerBuilder` implements it), so a method can be added to it without breaking an implementation.
- *(transmit)* **Breaking**: `Codec::encode`, `Codec::decode` and `Encryption::new` return the new `CodecError` (`#[non_exhaustive]`, implements `std::error::Error`; the texts of the messages and the `TRANSMIT_ENCODE_ERROR` of a failed send are the same) instead of a `String`. `Compression::new(inner, method)` no longer takes the threshold: the default is 1024 bytes as in Moleculer, and `.threshold(n)` sets it (`0` compresses every packet; it was `Some(0)`, and `None` is gone). `Compression::with_max_inflated` is `max_inflated_size`.

## [0.8.3](https://github.com/hotdream1990/moleculer-rs/compare/v0.8.2...v0.8.3) - 2026-12-20

### Other

- updated the following local packages: moleculer-rs-sqlx

### Added

- *(sqlx)* `PgOptions::test_after_idle` makes the pool ping only a connection that was idle at least that long (the pool already tests a connection when a query gives it back). After a ping fails, or a call could not reach the database, every idle connection is pinged for 5 s, so a restart does not fail one query per connection. Measured on a pool of 20 in Docker: where a round trip takes about 1 ms it gave 1.9 to 2.4 times the queries per second of a ping before every query (the same as no ping), on the same host no change in speed and a fourth less CPU per query; while the database restarted under load a median of 10 queries failed (6 with a ping before every query, 9 with none).
- *(sqlx)* `Pg::service()` sends the local events `$pg.connected` (when the pool opens and when the database is back, with `wasReconnect`) and `$pg.disconnected` (with the `error`) when the state changes, with `host`, `port` and `database` in the payload and never the password; with metrics on in the broker it keeps `moleculer.pg.connected`, `moleculer.pg.pool.{size,idle,active}`, `moleculer.pg.pool.acquire.time` and `.acquire.timeout.total`, `moleculer.pg.ping.total` and `.ping.error.total` and `moleculer.pg.connection.error.total`, labelled with `host`, `port` and `database`.
- *(web)* `RouteConfig::request_timeout` (JSON `requestTimeout`, in milliseconds) gives one route its own time to receive a request, over `Settings::request_timeout`; an extension, moleculer-web has one `requestTimeout` for the whole service. Not set, the route takes the gateway's, as before and at no extra cost; `Duration::ZERO` removes the limit for that route; any other value is its window, counted from the same start. It covers the body parsers, `multipart:` and `stream:` aliases (a late body answers 408), not the 60 s limit on the request head, `call_options` `timeout` or the timeout of the action. For large uploads through the local store (`PUT stream:files.content`), which take minutes, without raising the limit of every other route.
- *(sqlx)* `PgOptions::health_interval` checks the database with a connection of its own at that interval, so the events and metrics follow a service nobody calls; off by default. `Pg::acquire()` is `pool().acquire()` with its wait in the metrics.

### Changed

- *(sqlx)* The default of `PgOptions::test_after_idle` is 1 s, so a connection that was used within the last second is no longer pinged before a query; set it to `None` for a ping before every query as before. A query can fail once with 503 where the server went away within that second and nothing had noticed yet.

## [0.8.2](https://github.com/hotdream1990/moleculer-rs/compare/v0.8.1...v0.8.2) - 2026-12-20

### Added

- *(moleculer-rs)* LOGFORMAT and LOGCOLORS for init_logging

### Added

- *(mail)* `SmtpOptions::root_certificate(pem)` trusts a private CA (or a self-signed certificate) next to the public roots, for a relay with its own certificate: it takes a PEM or a bundle, can be called more than once, and a PEM without a valid certificate fails `Smtp::new` with `MAIL_INVALID`. The certificate and the server name are still verified, unless `danger_skip_cert_verification(true)` is set: it accepts any certificate for any name, so that whoever is on the path can read the SMTP password and the mails (for a trusted internal relay or a test environment; off by default, logs a warning when the sender is built, and wins over `root_certificate`).
- *(moleculer-rs)* `init_logging` reads `LOGFORMAT` (`full`, the default, or `json`: one JSON object per line) and `LOGCOLORS` (`true`, `false`, `auto`: colors only on a terminal); `NO_COLOR` is honored. Without them the output is as before. The feature `logging` now enables the `json` feature of `tracing-subscriber`, which adds `tracing-serde`.

## [0.8.1](https://github.com/hotdream1990/moleculer-rs/compare/v0.8.0...v0.8.1) - 2026-12-19

`moleculer-rs-outbox-sqlx` takes 0.3.0 because `Delivery` has a new variant, `Blank` (semver-checks counts that as breaking), so a `match` on a `Delivery` with no wildcard arm needs one; a handler that only returns a `Delivery` is not affected. `moleculer-rs` 0.8.1 asks for it. Nothing else breaks.

### Added

- *(outbox-sqlx)* `Worker::default_topic(handler)` takes every topic that has no handler of its own. A message of a topic nobody takes stays `pending` as before, and now the worker says so in the log every 10 minutes; `Worker::unhandled_topics()` lists those topics with their counts, for a health check.
- *(outbox-sqlx)* `Delivery::sent()`, `skip(reason)` and `fail(reason)` take `.blank([columns])`, which empties text columns in the same `UPDATE` that marks the message (a new variant, `Delivery::Blank`); `Worker::blank_on_skip` stays the default for a skipped message.
- *(outbox-sqlx)* `Worker::claim_where("o.tenant_id IS NOT NULL")` takes only the rows that match a condition (a `&'static str`, so it cannot carry data of a user); the other rows stay as they were, attempts included. `Worker::no_sweep()` keeps `sent` and `skipped` messages for ever.
- *(outbox-sqlx)* `Outbox::requeue_where(Requeue)` puts messages back by more than id and topic: `Requeue::within(d).filter("o.tenant_id = $1::uuid", [tenant])` with text parameters, and `include_pending_tried()` for the `pending` messages that were tried. `Outbox::requeue` is as it was.
- *(jobs)* The docs of `Jobs` say what `fail_jobs_of_lost_nodes` cannot do: with one node that restarts under another id, the old jobs stay `running` until they expire; give each node a fixed id.

## [0.8.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.7.0...v0.8.0) - 2026-12-19

`moleculer-rs` takes a new minor version (0.8.0) because it re-exports `moleculer-rs-jobs`, `moleculer-rs-jobs-sqlx` and `moleculer-rs-outbox-sqlx` 0.2, which break their 0.1 API (they were published a day before, with 0.7.0). Plugin crates that change: `moleculer-rs-jobs`, `moleculer-rs-jobs-sqlx` and `moleculer-rs-outbox-sqlx` take a new minor version (0.2.0) because of the breaking changes below; `moleculer-rs-cron` and `moleculer-rs-mail` only add.

### Added

- *(cron)* A job can take a `Shutdown` (`Job::every_with_shutdown`, `Job::at_with_shutdown`) and end early when the service stops, instead of the stop waiting for it up to `stop_timeout`. Jobs that take only the broker work as before.
- *(mail)* A connection that cannot be secured (the `Security` does not match the port, a server without STARTTLS, a refused certificate) fails with its own kind, `MAIL_TLS` (502, not retryable), where it was `MAIL_UNAVAILABLE` (retryable).
- *(jobs)* `Jobs::running_count(kind, owner)` and `Jobs::peek(kind, owner, limits)` read the limits without starting a job. `Jobs::start_with_meta` keeps data of the app with a job, and `on_orphans` gets it back in `Job::meta`. The nodes that stay mark the jobs of a node that left the cluster failed (`JOB_NODE_STOPPED`, from `$node.disconnected`); `Jobs::fail_jobs_of_lost_nodes(false)` turns it off.
- *(outbox-sqlx)* `Outbox::columns(Columns)` uses a table that exists already: other column names, a `uuid` or `text` id (`IdType`), a column set only when a message is sent (`sent_at`), or no payload column, so that the handler gets the whole row (`row_as_payload`). `Worker::blank_on_skip` empties text columns of a skipped message.

### Changed

- *(jobs)* **Breaking**: `JobStore` has a new required method `count_running`, and `Job` and `NewJob` have a new public field `meta`. `moleculer-rs-jobs-sqlx` adds a `meta jsonb` column to its table when the service starts (a table made by a migration needs the column).
- *(outbox-sqlx)* **Breaking**: ids are text: `Message::id` is a `String`, `Outbox::enqueue` and `enqueue_after` return the id as a `String`, and `Outbox::requeue` takes `Option<&str>`.

## [0.7.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.6.0...v0.7.0) - 2026-12-19

Each crate has its own version now, and only a crate that changed is published again: `moleculer-rs-core` 0.6.1, `moleculer-rs-web` 0.7.0 and `moleculer-rs` 0.7.0 (the other crates stay at 0.6.0 and work with them). `moleculer-rs-web` and `moleculer-rs` take a new minor version because `RateLimit`, `RouteConfig` and `BusboyLimits` have new public fields, which breaks a struct literal. The ten plugin crates below are new, each at 0.1.0.

### Added

- *(core)* `moleculer_rs::VERSION` is the version of the `moleculer-rs` crate; `mol init` writes it into the `Cargo.toml` it generates.
- *(plugins)* `moleculer-rs-sqlx` (Postgres pool tied to the service life cycle, `PgOptions::test_before_acquire` to skip the ping of an idle connection, transactions with after-commit hooks, a dynamic `WHERE`, database errors as Moleculer errors), `moleculer-rs-rate-limit-sqlx` (rate limit counters shared by all nodes), `moleculer-rs-cron` and `moleculer-rs-cron-sqlx` (scheduled jobs, run once in a cluster), `moleculer-rs-outbox-sqlx` (a queue written in the same transaction as the data), `moleculer-rs-mail` (SMTP), `moleculer-rs-storage` and `moleculer-rs-storage-s3` (files in a directory or an S3 bucket; needs Rust 1.94.1), `moleculer-rs-jobs` and `moleculer-rs-jobs-sqlx` (background jobs with an id and a status that any node can read). Each is a feature of `moleculer-rs`; see `docs/features-in-detail.md`.
- *(web)* `RateLimit::ctx_key` counts a hit by a key taken from the context after `authenticate` and `authorize` (a user, a tenant), `RateLimit::retry_after` sends `Retry-After`, `RouteConfig::rate_limits` adds more limits to a route, and `RateLimiter` counts a hit of any key from an action.
- *(web)* `Assets::before_serve` runs a hook before a file is served, and `BusboyLimits::body_size` caps the whole multipart body.

### Changed

- *(web)* **Breaking**: `RateLimit`, `RouteConfig` and `BusboyLimits` have new public fields, so a struct literal needs `..Default::default()`. When several limits of a route are over, the `X-Rate-Limit-*` and `Retry-After` headers are those of the first one, as the 429 is.

### Fixed

- *(core)* The `Fake` transporter delivers a message when the future of `publish` is polled, as the other transporters do; the `Transporter` docs now say that nothing may leave before then.
- *(cli)* `mol init` writes the version of `moleculer-rs` into the project it creates, not the version of the command line tool.

### Performance

- *(core)* A request is answered on the task that read it when the handler does not wait; many cores no longer cost more than one.

## [0.6.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.5.0...v0.6.0) - 2026-12-19

Only `moleculer-rs-core`, `moleculer-rs-macros` and `moleculer-rs` have code changes; the other crates share the workspace version and are republished at 0.6.0 unchanged, so every crate of a release depends on the same core.

### Added

- *(core)* `error_class!(NotFoundError, client, 404, "NOT_FOUND")` declares an error class: its errors reach a Moleculer JS node with that name, code and type. `Error::named` and `Error::with_code` set the name and the code of a client error.
- *(core)* `object!` builds a JSON object by moving its values in, where `json!` copies each one.

### Performance

- *(core, macros)* `#[action]` no longer copies the `Value` a handler returns (it used `serde_json::to_value`, which rebuilt the whole tree): in the service tests a handler that returns a 12-row `Value` used 24 to 29 percent less CPU, and 9 to 13 percent less when it also waits on a database. The bytes on the wire are the same.

### Documentation

- `docs/tuning.md` (Tokio runtime by deployment, allocator, building replies without copies) and `docs/replacing-a-js-service.md` (what to check when a Rust node takes the place of a Moleculer JS service); a "Tuning a service" section in the README.
- *(bench)* The numbers are measured again, the table has the CPU per 10,000 remote calls, and `BENCH_SERVER_THREADS` runs the server on N Tokio workers to compare with one thread.

## [0.5.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.4.0...v0.5.0) - 2026-12-18

### Security

This release hardens the crates against hostile peers on the transporter, HTTP clients and unvalidated input. A few defaults change; the ones that can affect a running system are marked **default**.

- *(core)* A peer's INFO is bounded in services, actions and events, and name length. `BrokerOptions::max_nodes` (default 1000, zero turns it off) caps the nodes available at once, and a node's INFO that changes its services is applied in a burst of 10, then one per second (the newest one is held back, not lost).
- *(core)* The registry hashes the names a peer chooses with a randomly seeded foldhash, so colliding names cannot be planned.
- *(core)* `protected` actions refuse calls from other nodes. Inbound streams are bounded (256 chunks, 16 MiB, 1024 streams), a response is accepted only from the node that was asked, an out-of-range TTL or timeout no longer panics, and the cluster node lookup no longer scans every node.
- *(core)* The validator stops at 100 errors (**default**), fills error messages in one pass, and bounds regex scanning and back-reference compares.
- *(core)* Metrics no longer export argv, USER and HOME (**default**), and a metric keeps at most 1,000 label sets. Prometheus connections are capped and a bearer token is optional.
- *(transmit)* The inflated size is capped: `Compression::with_max_inflated`, 8 MiB by default (**default**, it was 256 MiB). Encryption has no integrity; the docs say so.
- *(transporters)* NATS, MQTT, AMQP, AMQP 1.0, Kafka and Redis cap incoming packets and records, 16 MiB by default (**default**), and refuse stray TLS options (**default**: Redis `#insecure` URLs, `ssl://` without TLS). The Redis and etcd discoverers are hardened; etcd takes credentials.
- *(tcp)* New `TcpOptions`: `bind_address`, `max_nodes` (4096), `read_timeout` (60 s) and `max_incoming_connections` (1024). Discovery, gossip and the reader are hardened (**default**: a peer must say hello within the read timeout).
- *(web)* CORS origins are compared whole, a preflight never runs an action, and the default route hides `$` internal actions (**default**). `api.addRoute` and `api.removeRoute` are protected by default (**default**). The rate limit keys on the last forwarded address, with a `trust_forwarded_for` option (**default**). Multipart uploads have limits and request params win over fields (**default**). Backslash and drive names are refused in assets, peer auto aliases are capped, and panic text and query strings stay out of responses and logs.
- *(tracing, reporters)* The span queue, span tags and the console exporter are bounded, Zipkin ids from packets are validated, and StatsD, CSV and console output is sanitised.
- *(cli, env)* Credentials stay out of help, info, env errors and transporter errors; bad values and non-UTF-8 input no longer panic.
- A threat model in `SECURITY.md`, and a weekly check of advisories in CI.

Struct literals of `BrokerOptions`, `TcpOptions` and the gateway options need `..Default::default()` for the new fields.

### Other

- *(bench)* publish the numbers after the security fixes
- *(bench)* correct the size figures and add the Node.js runtime
- *(interop)* name the mixed-version switch after the option it turns on
- describe protocol versions 5 and 4 and clusters that mix them
- *(interop)* check a cluster that mixes Moleculer 0.14 and 0.15 nodes

## [0.4.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.3.0...v0.4.0) - 2026-12-18

### Added

- *(core)* speak protocol version 4 to join a Moleculer 0.14 cluster

### Other

- *(bench)* publish the numbers of the new setup
- *(interop)* run the interop suite against Moleculer 0.14

## [0.3.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.2.0...v0.3.0) - 2026-12-18

### Added

- *(env)* read options from a JSON config file and select the Redis cacher by env
- *(env)* start only the services that SERVICES names

### Other

- *(core)* remove the preserve-order feature
- *(interop)* present a client certificate to a Redis TLS server that asks for one

## [0.2.0](https://github.com/hotdream1990/moleculer-rs/compare/v0.1.0...v0.2.0) - 2026-12-18

### Added

- *(env)* read CACHER and SKIPPROCESSEVENTREGISTRATION, ignore variables that are not UTF-8

### Fixed

- *(debugging)* log only the calls made on this node, as Moleculer's ActionLogger does
- *(core)* make start and stop idempotent, start services added during start, add a switch for signals, list services of all nodes

### Other

- *(core)* collapse a nested if, allow one complex return type, format the interop example
- *(interop)* check tracing across nodes, odd throws, huge timeouts, node options, qs parsing and dotted namespaces
- *(interop)* add a chaos check for a mixed Rust and Moleculer cluster
- *(readme)* note that the etcd feature needs protoc to build

### Added

- Workspace with the `moleculer-rs`, `moleculer-rs-core`, `moleculer-rs-macros` and `moleculer-rs-transporter-nats` crates.
- `ServiceBroker` with builder, lifecycle (`start`, `stop`, `run`), `call`, `emit`, `broadcast` and `broadcast_local`.
- Services with actions, events (wildcards, groups) and `started`/`stopped` hooks; versioned names.
- `Context` with typed params, meta, call level, request ID, parent ID, caller and nested calls.
- Round-robin and random strategies, preferring local endpoints.
- `Middleware` trait and a built-in timeout with distributed deadlines.
- Moleculer-compatible errors.
- Fault tolerance: `RetryPolicy` (exponential backoff, per-call `retries`), `CircuitBreaker` (broadcasts `$circuit-breaker.*` events), `Bulkhead` and fallbacks (per action, or a per-call fallback response).
- `#[service]` macro with `#[action]` (`timeout`, `fallback`), `#[event]`, `#[started]` and `#[stopped]`.
- Transit over Moleculer protocol v5: discovery, `INFO`, heartbeats, node expiry, remote calls and events, `PING`/`PONG`, graceful `DISCONNECT`.
- `Transporter` trait and the NATS transporter (`nats` feature).
- TCP transporter (`tcp` feature): nodes connect directly and find each other by gossip, from static `urls` or UDP multicast. No message broker needed.
- Redis, MQTT, AMQP and Kafka transporters (`redis`, `mqtt`, `amqp`, `kafka` features), all pure Rust.
- JSON serializer, and MessagePack (`msgpack` feature).
- Cachers: `MemoryCacher`, `MemoryLruCacher` and `RedisCacher` (`redis-cacher` feature), with cache keys that match Moleculer's. Actions opt in with `Action::cache` or `#[action(cache = ...)]`.
- CPU usage, latency and shard strategies. Shard picks the same node as Moleculer for the same key. Heartbeats carry the measured CPU usage (Linux; `null` elsewhere).
- Streams, wire-compatible with Moleculer 0.15: send one with `CallOptions::stream`, read it from `Context::stream`, answer with `Context::reply_stream` and receive it with `ServiceBroker::call_stream`. Bytes or object mode.
- Metrics: request and event metrics named as in Moleculer, custom metrics, and a Prometheus reporter (`prometheus` feature).
- Tracing: spans with sampling that continue across nodes, custom spans, event and console exporters, and an OpenTelemetry bridge (`otel` feature).
- Benchmarks against Moleculer (Node.js) on the same machine: `bench/run.sh`.
- `preserve-order` feature: keep JSON object keys in arrival order, for cache keys shared with Moleculer JS.
- Shared `Meta`: changes made by a handler flow back to the caller, also across nodes.
- `wait_for_services`.
- `$node` internal service: `list`, `services`, `actions`, `events`.
- Interop check against Moleculer 0.15 (Node.js) over NATS with both serializers, TCP (static and UDP discovery), Redis, MQTT, AMQP and Kafka: `interop/run.sh`.
- Action hooks: `before`, `after` and `error`, per service (`*`, names, `a|b`) and per action, run in Moleculer's order. `#[before]`, `#[after]` and `#[error]` in the macro.
- Mixins (`Service::mixin`), service `settings` (with `$secureSettings`), `metadata` and `dependencies`, all published in `INFO`.
- Params validation with Moleculer's validator schemas (`Action::params`, `#[action(params = ...)]`): the common fastest-validator rules and its error format.
- Internal events: `$broker.started`, `$broker.stopped`, `$node.connected`, `$node.updated`, `$node.disconnected`, `$node.pong`, `$services.changed`, `$transporter.connected` and `$transporter.disconnected`.
- `ServiceBroker::ping`, `ping_all`, `mcall` and `mcall_settled`; `$node.health` and `$node.options`.
- Context tracking: `BrokerBuilder::tracking` makes `stop` wait for running requests and events.
- Event `debounce` and `throttle`.
- Cache lock with stale-time refresh, `get_with_ttl` and custom key generators.
- Compression and encryption transporter wrappers (`compression`, `encryption` features), wire-compatible with Moleculer's transmit middlewares.
- TLS for the Redis, MQTT, AMQP and Kafka transporters (`redis-tls`, `mqtt-tls`, `amqp-tls`, `kafka-tls`); NATS takes `tls://` URLs.
- Metrics: rates, event emit counters, transit and transporter packet metrics, broker and registry gauges, process and OS metrics.
- `Fake` transporter: brokers in one process talk without a server, for tests.
- NestJS microservices as a third benchmark subject.
- Releases with release-plz and crates.io Trusted Publishing.
- `CACHER` and `SKIPPROCESSEVENTREGISTRATION` environment variables, and `CacheOptions::enabled_if`, the function form of `cache.enabled`.
- Client certificates for the Redis (and its discoverer), MQTT, AMQP and AMQP 1.0 transporters, and several cluster URLs for AMQP.
- `INFO` of services added or removed is debounced as in Moleculer.
- `interop/chaos.sh`: a mixed Rust and Moleculer cluster under node restarts, for every wire format.

### Changed

- `ServiceBroker::call` and `call_with` pick the endpoint when called and return the request future, which keeps local calls fast.
- Minimum Rust version is 1.91.
- Services start as in Moleculer: each waits for its dependencies, runs `started`, then registers. `stop` unregisters services last.
- Service `on_started` and `on_stopped` can be called more than once; hooks run in order.
- Faster metrics (series cached per handler), event routing and node discovery in large clusters, and cheaper NATS publishes.
- The gateway parses query strings and urlencoded bodies as qs 6.17 does.

### Fixed

- Sub-second heartbeat intervals no longer fire every millisecond or miss the timeout.
- Packets from other nodes with deep, huge, dated or oddly typed values, lone surrogates or JS-truthy flags no longer drop the packet or panic; a panic in an action answers an error, not a timeout.
- Rust nodes survive broker loss: the Redis and etcd discoverers, NATS, AMQP, AMQP 1.0 and Kafka reconnect or rebuild, and the TCP transporter never leaves half a packet on a connection.
- The params validator compiles and matches like fastest-validator and JS regexes; event patterns, aliases and CORS origins match in bounded time.
- Cache keys for dotted meta keys, big numbers and array shard keys match Moleculer; the memory cacher deletes by key and sweeps by size.
- Tracing: spans of cancelled calls finish, an event is never sampled when its sender did not trace it, Datadog traces group by map.
- Metrics reporters keep the label order of the metric; StatsD reaches `localhost` over IPv4.
- Mixins merge hooks and events in Moleculer's order; `start` and `stop` are idempotent.
- Gateway: static files, folder redirects, multipart names, repeated `X-Forwarded-For` and rate-limit keys behave as in moleculer-web.

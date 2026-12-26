# Migrating from 0.12 or 0.13 to 1.x

`moleculer-rs` 1.0 holds only the crates that are at 1.0: the broker, the macros, the NATS, Redis and TCP transporters, transmit and the API gateway. Their API did not break between 0.12 and 1.0. What needs an edit is the plugins: each is a crate of its own now, and the ones that are 0.x changed on the way.

Coming from 0.8 or earlier, read [Migrating from 0.8 to 0.9](migrating-to-0.9.md) too.

## Features that became crates

Drop the feature, add the crate, and change the path.

| Feature of 0.12 | Crate | Path before | Path now |
|---|---|---|---|
| `mqtt`, `amqp`, `amqp10`, `kafka` | `moleculer-rs-transporter-mqtt`, `-amqp`, `-amqp10`, `-kafka` | `moleculer_rs::kafka` | `moleculer_rs_transporter_kafka` |
| `redis-cacher` | `moleculer-rs-cacher-redis` | `moleculer_rs::redis_cacher` | `moleculer_rs_cacher_redis` |
| `etcd` | `moleculer-rs-discoverer-etcd` | `moleculer_rs::etcd` | `moleculer_rs_discoverer_etcd` |
| `prometheus` | `moleculer-rs-metrics-prometheus` | `moleculer_rs::prometheus` | `moleculer_rs_metrics_prometheus` |
| `metrics-reporters`, `metrics-datadog`, `metrics-datadog-tls` | `moleculer-rs-metrics-reporters`, features `datadog`, `datadog-tls` | `moleculer_rs::reporters` | `moleculer_rs_metrics_reporters` |
| `tracing-exporters`, `tracing-exporters-tls` | `moleculer-rs-tracing-exporters`, feature `tls` | `moleculer_rs::tracing_exporters` | `moleculer_rs_tracing_exporters` |
| `otel` | `moleculer-rs-otel` | `moleculer_rs::otel` | `moleculer_rs_otel` |
| `sqlx`, `sqlx-uuid`, `sqlx-chrono`, `sqlx-json`, `sqlx-tls-rustls` | `moleculer-rs-sqlx`, features `uuid`, `chrono`, `json`, `tls-rustls` | `moleculer_rs::sqlx` | `moleculer_rs_sqlx` |
| `rate-limit-sqlx` | `moleculer-rs-rate-limit-sqlx` | `moleculer_rs::rate_limit_sqlx` | `moleculer_rs_rate_limit_sqlx` |
| `cron`, `cron-sqlx` | `moleculer-rs-cron`, `moleculer-rs-cron-sqlx` | `moleculer_rs::cron` | `moleculer_rs_cron` |
| `outbox-sqlx` | `moleculer-rs-outbox-sqlx` | `moleculer_rs::outbox_sqlx` | `moleculer_rs_outbox_sqlx` |
| `mail` | `moleculer-rs-mail` | `moleculer_rs::mail` | `moleculer_rs_mail` |
| `jobs`, `jobs-sqlx` | `moleculer-rs-jobs`, `moleculer-rs-jobs-sqlx` | `moleculer_rs::jobs` | `moleculer_rs_jobs` |
| `storage`, `storage-s3` | `moleculer-rs-storage`, `moleculer-rs-storage-s3` | `moleculer_rs::storage` | `moleculer_rs_storage` |

`mqtt`, `amqp`, `amqp10`, `kafka` (each with `-tls`), `redis-cacher`, `etcd`, `prometheus`, `metrics-reporters` and `tracing-exporters` are features of `moleculer-rs` again since 1.2, but only so that `BrokerBuilder::from_env()` can use the plugin. To name a type of the plugin in code, add its crate.

## Before you deploy: the database

- **`moleculer-rs-jobs-sqlx` 0.6** changes its table when the service starts: it adds the column `progress` and lets `owner` be null. Existing rows stay as they are. The database user has to own the table; if it does not, make the change in a migration first, and the service then leaves the table alone:

  ```sql
  ALTER TABLE jobs ADD COLUMN IF NOT EXISTS meta jsonb;
  ALTER TABLE jobs ADD COLUMN IF NOT EXISTS progress jsonb;
  ALTER TABLE jobs ALTER COLUMN owner DROP NOT NULL;
  ```

- **`moleculer-rs-outbox-sqlx` 0.7.1** has a second index, which `Outbox::ensure_table` creates. That blocks writes to the table while it is built, so on a large table create it beforehand:

  ```sql
  CREATE INDEX CONCURRENTLY outbox_sending ON outbox (next_attempt_at) WHERE status = 'sending';
  ```

- **`moleculer-rs-outbox-sqlx` 0.7** with a cron lock: the worker of a table other than `outbox` claims its runs as `outbox:<table>`, no longer as `outbox`. Nodes of the old and the new version do not share that lock during a rolling upgrade.

## `moleculer-rs-jobs` 0.4

| Before | After |
|---|---|
| `jobs.start(&broker, "report", "user-1", limits, \|id\| work(id))` | `jobs.start(&broker, NewJob::new("report").owner("user-1"), limits, \|job\| work(job.id().to_owned()))` |
| `jobs.start_with_meta(&broker, "report", "user-1", meta, limits, \|id\| work(id))` | the same `start`, with `NewJob::new("report").owner("user-1").meta(meta)` |
| `jobs.peek("report", "user-1", limits)` | `jobs.peek("report", Some("user-1"), limits)` |
| `Limits { per_owner: Some(1), per_kind: None }` | `Limits::new().per_owner(1)` |
| `job.owner` is a `String` | an `Option<String>`: a job may have no owner |
| `match job.status` with three arms | also `Status::Cancelled`, and a `_` arm |
| `impl JobStore`: `NewJob::ttl` | `NewJob::lease`: how long the job is there without a `heartbeat` |

The meaning of `Jobs::ttl` changed: it counts from the end of a job, not from its start. A running job no longer expires while its node renews it, so a `ttl` made long only to cover the longest job can be shorter.

## `moleculer-rs-outbox-sqlx` 0.7

`Delivery::blank` and `Worker::blank_on_skip` set the columns to `''`. They are now `Delivery::clear` and `Worker::clear_on_skip`, and you say what each column is left with. Choose by the column:

| Column | Use |
|---|---|
| `text NOT NULL`, what `blank` was for | `Clear::to("body", "''")` |
| nullable, of any type | `Clear::null("body")` |
| has a `DEFAULT`, such as `payload` | `Clear::default_value("payload")` |

`Clear::null` on a `NOT NULL` column compiles and then fails in the database: the message is marked all the same, the column keeps its value, and an error is logged. Look for that when the column holds something that must not be kept.

`Delivery` is a struct: `Delivery::Sent`, `Skip` and `Fail` are `Delivery::sent()`, `skip(reason)` and `fail(reason)`. In tests, build a message with `Message::new(id, topic, payload)`.

## The other crates

| Crate | Before | After |
|---|---|---|
| `moleculer-rs-sqlx` 0.6 | `PgOptions { max_connections: 20, ..PgOptions::new(url) }` | `PgOptions::new(url).max_connections(20)` |
| `moleculer-rs-storage` 0.3 | `ObjectOptions { content_type: Some(t), ..Default::default() }` | `ObjectOptions::new().content_type(t)` |
| | `LocalStorage::new(root, url)` keeps `.upload` and `.part` keys below `.staging/` | it does so only with `.staging_suffixes([".upload", ".part"])`; add it to go on finding uploads that were not finished |
| | `storage.url(&encoded_key)` | `storage.url(key)`: `url` percent-encodes the key itself, so a key you encoded would be encoded twice |
| `moleculer-rs-mail` 0.3 | a `Mail { .. }` literal | `Mail::new(..)` and the setters |
| `moleculer-rs-cron` 0.3, `moleculer-rs-rate-limit-sqlx` 0.7 | | no edit needed |
| `moleculer-rs-transporter-amqp` and `-amqp10` 0.9 | a request is acknowledged when it arrives | after its handler, as Moleculer JS does. `prefetch` (default 1) then bounds how many requests a node works on at once: raise it for actions that wait on something |

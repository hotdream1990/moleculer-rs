# Features in detail

The full lists behind the short entries in the [README](../README.md). How-to pages: [calling actions](calling-actions.md), [errors](errors.md), [hooks and middlewares](middleware-and-hooks.md), [testing](testing-services.md), [deployment](deployment.md), [differences from Moleculer JS](differences-from-moleculer-js.md).

## Services

Actions, events (wildcards, groups), versions, action visibility, settings, metadata, mixins, dependencies, lifecycle and action hooks (`before`, `after`, `error`), request and response headers, `ctx.locals`, custom action properties, `$noVersionPrefix`, `$noServiceNamePrefix`, `$secureSettings`, `$dependencyTimeout` and `$cache`, params validation for actions and events with Moleculer's schemas (fastest-validator's rules, options and messages; `equal` with `field` is checked after the other rules, as object keys are not kept in the order written). Services can be added and removed at run time.

With `#[service]`, the same is written on the attributes:

```rust,ignore
#[service(
    name = "users",
    settings = json!({ "pageSize": 20 }),
    metadata = json!({ "team": "core" }),
    mixins = [pg.service()]
)]
impl Users {
    #[action(rest = "GET /:id", openapi = json!({ "summary": "Get a user" }))]
    async fn get(&self, ctx: Context) -> Result<Value> { /* .. */ }
}
```

- `settings` and `metadata` take a JSON object (`json!`, or a function that returns a `Value`). A string literal does not compile, and any other value that is not an object is ignored, as with `Service::settings`.
- `visibility = "protected"` is the visibility of the actions of the block that do not set their own, so a service that only its own node may call says it once. The web gateway serves `published` actions only, as Moleculer Web does, so this is not for actions that HTTP clients call. Actions of mixins keep theirs.
- `mixins` take services, or values that turn into one. What the service declares wins over its mixins, and earlier mixins win over later ones.
- `openapi` is published to other nodes as the `openapi` property of the action (`Action::prop`). [`moleculer-rs-openapi`](#openapi) builds an OpenAPI document from it.
- The expressions run when the value turns into a `Service`, once for each service made.

## Configuration at run time

Every variable is listed in [environment-variables.md](environment-variables.md).

`BrokerBuilder::from_env()` reads the variables of `moleculer-runner` (`NODEID`, `NAMESPACE`, `TRANSPORTER` as a URL such as `nats://host:4222`, `SERIALIZER`, `CACHER`, `REQUESTTIMEOUT`, `CIRCUITBREAKER_ENABLED` and more), and `MOL_<PATH>` for any option, so one binary runs with another transporter, cacher or limits without a rebuild.

Plugins are picked the same way. The ones below need a cargo feature of `moleculer-rs`; without it the variable is an error that names the feature.

| Variable | Values | Feature |
| --- | --- | --- |
| `CACHER` | `true`, `Memory`, `MemoryLRU`; `Redis` or a `redis://` URL | `redis-cacher` for Redis |
| `TRANSPORTER` | `nats://`, `redis://`, `tcp://`; `mqtt://`, `amqp://`, `amqp10://`, `kafka://` (and their TLS forms) | `redis`, `tcp`, `mqtt`, `amqp`, `amqp10`, `kafka`, `mqtt-tls`… |
| `REGISTRY_DISCOVERER` (with `TRANSPORTER`) | `Local`, `Redis`, `Etcd3`, a `redis://` or `etcd3://` URL | `redis`, `etcd` |
| `METRICS_REPORTER` (with `METRICS_ENABLED=true`) | `Console`, `CSV`, `StatsD`, `Datadog`, `Prometheus`, comma separated | `metrics-reporters`, `prometheus` |
| `TRACING_EXPORTER` (with `TRACING_ENABLED=true`) | `Console`, `Event`, `Zipkin`, `Datadog`, `NewRelic`, comma separated | `tracing-exporters` for the last three |

Options follow the names of Moleculer:

```sh
NAMESPACE=prod
CACHER=redis://redis:6379
CACHER_OPTIONS_TTL=60
CACHER_OPTIONS_PREFIX=shop          # keys start with shop- instead of MOL-prod-
METRICS_ENABLED=true
METRICS_REPORTER=Prometheus
METRICS_REPORTER_OPTIONS_PORT=3030
TRACING_ENABLED=true
TRACING_EXPORTER=Zipkin
TRACING_EXPORTER_OPTIONS_BASEURL=http://zipkin:9411
TRACING_SAMPLING_RATE=0.1
```

Reporters or exporters of one list share their options. Logs are set up by `init_logging` (feature `logging`), which reads `LOGLEVEL`.

`MOLECULER_CONFIG=moleculer.config.json` (or `with_config_file`) loads the same options from a JSON file with the names of Moleculer, and the variables win over it.

`SERVICES=users,orders` starts only the services that match (`*` and `!name` work too), all of them when it is not set.

## Event names

A listener takes a pattern in place of a name, matched as Moleculer's `utils.match` does, so Rust and Node.js nodes pick the same subscribers:

| Pattern | Matches | Does not match |
| --- | --- | --- |
| `user.*` | `user.created` | `user.profile.updated` |
| `user.**` | `user.created`, `user.profile.updated` | `order.created` |
| `user.?at` | `user.cat` | `user.chat` |

```rust,ignore
#[event("user.**")]
async fn on_user(&self, ctx: Context) -> Result<()> { /* .. */ }
```

These are wildcards, not regular expressions. The quirks of Moleculer's matcher are kept: `user*`, with no dot before the star, matches `user.created` too. The same patterns select hooks, cache keys to clean and metrics to report.

## Caching

`#[action(cache(keys = ["id"], ttl = 30))]` keeps the answer of a local action in the cacher of the broker. As in Moleculer, the cacher runs outside the hooks: **a cache hit answers without running the `before` hooks or the handler**, so a permission check written there is skipped. Then either:

- check the permission before the action is reached (the `authorize` step of the gateway), and put everything that changes the answer in `keys`, meta too (`"#user.unit"`);
- or leave the action without `cache` and use the cacher in the handler, after the check: `ctx.broker.cacher()`, then `get`, `set` and `lock`.

To cache only some calls of the same action (by role, for example), give a condition; the calls it answers `false` to run without the cache:

```rust,ignore
#[action(cache(keys = ["id", "#user.unit"], ttl = 30, enabled = Reports::may_cache))]
async fn report(&self, ctx: Context) -> Result<Value> { /* .. */ }

// in a plain `impl Reports` block. Write `Reports::`, not `Self::`, in the attribute
fn may_cache(ctx: &Context) -> bool {
    ctx.meta.get("user").is_some_and(|u| u["role"] != "admin")
}
```

A caller can also skip the cache of one call with `meta.$cache = false`. `keygen` and `lock` take a `Keygen` and `LockOptions`.

A cacher does not see writes that other programs make to the same database: give such entries a short `ttl`.

### Cleaning after a write

A cached answer stays until its `ttl` unless something removes it, so clean it wherever the data changes. Keys start with the full name of the action (`users.get:1`, `v2.users.get:1`), and `clean` takes the patterns above:

```rust,ignore
if let Some(cacher) = ctx.broker.cacher() {
    cacher.clean(&["users.**"]).await?;
}
```

- A **Redis** cacher is shared: one `clean` covers every node with the same Redis and prefix. Write `**` in these patterns: a Redis key pattern lets `*` run across dots too.
- A **memory** cacher belongs to its node: `clean` leaves the others as they are. As in Moleculer, the writer broadcasts an event and each node cleans its own:

```rust,ignore
// where the data is written
ctx.broadcast("cache.clean.users", json!({})).await?;

// in the service that caches
#[event("cache.clean.users")]
async fn clean_users(&self, ctx: Context) -> Result<()> {
    if let Some(cacher) = ctx.broker.cacher() {
        cacher.clean(&["users.**"]).await?;
    }
    Ok(())
}
```

A broadcast is not acknowledged, so keep a `ttl` as the limit for a lost one. A memory cacher also empties itself when its transporter connects again.

An answer that holds rows of other tables has to be cleaned when those change too.

## API gateway

The `web` feature answers as moleculer-web does: routes (also added and removed at run time), aliases (`REST` too), whitelists, params from query, body and path, JSON, form, raw and text bodies, file uploads (`stream:` and `multipart:` aliases), streamed and binary responses, static files, `autoAliases` from the actions' `rest` property, ETag, CORS, rate limits, call hooks and `use` middlewares, HTTPS (client certificates too) and HTTP/2. A route can have its own time to receive a request (`RouteConfig::request_timeout`, JSON `requestTimeout` in milliseconds; an extension, moleculer-web has one for the whole service): not set, the gateway's; zero, no limit for that route; so a route for large uploads can wait minutes while the others keep their limit.

Common questions when porting an API, answered as moleculer-web does:

- **Authentication per action**: `authentication` and `authorization` are set on a route. To treat actions differently, read `req.action_props` (the custom properties of the action, such as `auth`) or `req.alias` in the hook, or use two routes.
- **The body apart from the params**: with `route.merge_params = false;` the action is called with `{ body, query, params }`. With merged params, `req.body` is there in `on_before_call`, which can put it in `ctx.meta`.
- **Client address and headers in an action**: `on_before_call` gets the request (`req.remote_addr`, `req.headers`); put what the action needs into `ctx.meta`. Behind a reverse proxy the client is the last entry of `X-Forwarded-For`.
- **Invalid JSON** answers 400 with the type `entity.parse.failed`; `on_error` can change the reply.
- **Numbers**: a whole `f64` is written as `1200`, not `1200.0`, as JavaScript writes it. A client that tells integers from floats has to convert.

## OpenAPI

The crate `moleculer-rs-openapi` adds a service that writes an OpenAPI 3.1 document of the HTTP API while the cluster runs, for Rust and Node.js nodes, behind a gateway of either kind.

```rust,ignore
use moleculer_rs_openapi::OpenApi;

broker.add_service(OpenApi::new().info(json!({ "title": "Shop", "version": "1.0.0" }))).await?;
// With auto aliases on a route: GET /openapi/openapi.json and GET /openapi/ui (Swagger UI).
```

See [the crate](../crates/moleculer-rs-openapi/README.md) for what goes into the document and what does not yet.

## Options types

The options and settings structs of the core, web and tcp crates (`CallOptions`, `RetryPolicy`, `BodyParsers`, `RateLimit`, `TcpOptions` and the like, except `PathToRegexpOptions`) are `#[non_exhaustive]`, so a field added in a later release never breaks your code. Build them with `Type::default()` (or `Type::new(..)`) and the chained setters, which are named like the fields; a field stays public, so `let mut o = Type::default(); o.field = value;` works too. A struct literal, and `..Default::default()`, do not compile outside the crate. The data the library hands you (`ActionDef`, `SpanData`, `ClusterNode`, `Request`...) and the enums that may get a variant (`Strategy`, `Serializer`, `PacketType`, `Etag`...) are `#[non_exhaustive]` too: read their fields, and end a `match` with a `_` arm. [Migrating from 0.8 to 0.9](migrating-to-0.9.md) lists the old and the new form of each.

## Postgres

The crate `moleculer-rs-sqlx` (Postgres only) gives a service its database. Turn on its `uuid`, `chrono`, `json` or `tls-rustls` feature for what your columns and connection need; `moleculer_rs_sqlx::sqlx` is the sqlx it was built with, so versions match.

```rust,ignore
use moleculer_rs_sqlx::{DbResultExt, Filter, Pg, PgOptions, sqlx};

let pg = Pg::new(PgOptions::new(url).max_connections(20));
// The mixin connects when the broker starts the service (it waits for the database) and
// closes the pool when the last service that mixes it in stops.
let users = Service::new("users").mixin(pg.service());
```

- **sqlx 0.9**: `moleculer_rs_sqlx::sqlx` is sqlx 0.9, and every crate with `sqlx` in its name needs Rust 1.94 where the rest needs 1.91. sqlx 0.9 takes only a literal as SQL text: text built at run time (a table name, the SQL that `Filter::build` returns) goes in as `sqlx::AssertSqlSafe(text)`, which says that you have seen what went into it; `TransactionManager` is no longer re-exported by sqlx.
- **Pool**: `pg.pool()` gives the `Pool` to hand to sqlx where a `&PgPool` goes (`fetch_all`, `fetch_one`, `fetch_optional`, `fetch`, `execute`, `query_as`, `query_scalar`); `pg.acquire()` gives a `PoolConn` for several statements on one connection, with its wait in the metrics (it derefs to `PgConnection`, so `sqlx::migrate!().run(&mut *pg.acquire().await?)` works); `pg.ping()` is a health check. There is one pool: every part of a service that needs the database takes it from the same `Pg`. The setters of `PgOptions` set the pool size, timeouts, `statement_timeout`, `application_name`, `test_before_acquire` and `test_after_idle`.
- **No ping on release**: sqlx pings every connection that goes back to its pool, a round trip while the connection is still held, and no option turns that off, so a short query costs two round trips. The `Pool` does not ping a connection whose last query ended normally and checks only one that may be in a state nobody knows (a query dropped half way by a timeout, an error, a stream not read to its end, a transaction left open). On short queries (a `SELECT` of 4 rows, a pool of 10, 32 tasks on 2 threads, a Mac with Postgres 16 in Docker) it gave 16,600 requests per second where the pool of sqlx gave 8,400 with one query per request, 5,490 where it gave 2,760 with three, and with the program limited to 2 CPUs 175k to 190k where it gave 94k; as fast as sqlx connections held by hand and never pinged. The gain is the round trip saved, so it fades as the query gets slower than a round trip. **It is a stopgap:** it goes when a sqlx release can skip that ping (sqlx issue 4469, pull request 4470); `pg.pool()` then gives sqlx's own `PgPool` under the same name `Pool`. Limits: a query the caller gave up (a timeout, a cancelled request) runs on until the server is done and keeps its place in the pool meanwhile, so set `statement_timeout`; `execute(&db)` of `BEGIN` leaves the connection inside the transaction, use `begin()`; `Pool` has no `sqlx::Acquire`, so a function that took `&mut Transaction<'_, Postgres>` takes `&mut PgConnection` and `Tx::commit` returns this crate's `Error`; a connection of `acquire()` is pinged when it is dropped; a pool dropped without `close()` does not tell the server; after upgrading sqlx run `tests/fast_pool.rs` and `tests/fast_pool_safety.rs`.
- **Ping before a query**: by default only a connection that was idle for a second is pinged (`test_after_idle`; `None` pings every one, `test_before_acquire: false` none): one used a moment ago is trusted, as a ping is one more round trip; a connection that came back after an error, a cancelled query or a transaction left open is always pinged first. Where a round trip took about 1 ms that doubled the queries per second; on the same host it saved a fourth of the CPU per query. A restart of the database under load fails about one query per connection that was busy at that moment (20 with a pool of 20 and 50 queries in flight, 10 with the pool of sqlx; `test_after_idle: None` 7, sqlx with a ping before every query 9); `idle_timeout` should be below the time after which the network drops idle connections. `test_after_idle` only works below `min(idle_timeout, max_lifetime)` (30 s with the defaults): the pool's upkeep closes a connection idle for that long, so a threshold at or above that hardly ever pings and each connection the server closed fails one query; use 1 to 5 s, raise `idle_timeout` above a higher threshold, or use `None`, and the pool logs a warning when it opens with a threshold it cannot reach.
- **Events and metrics**: the mixin `pg.service()` sends the local events `$pg.connected` (the pool opened, or the database is back: `wasReconnect: true`) and `$pg.disconnected` (it cannot be reached, with the `error`) when the state changes, as `$transporter.*` do; the payload has `host`, `port` and `database`, never the password. A service listens with `Event::new("$pg.disconnected", ..)`. `PgOptions::new(url).health_interval(Duration::from_secs(5))` checks the database with a connection of its own, so they also come while nobody uses it; without it only the calls of `pg.acquire()`, `begin()`, `transaction()` and `ping()` notice. With metrics on in the broker the pool is in the registry: `moleculer.pg.connected`, `moleculer.pg.pool.size`, `.idle` and `.active`, `moleculer.pg.pool.acquire.time` (only for `pg.acquire()`: a query run on `pg.pool()` is not timed) and `.acquire.timeout.total` (for `acquire()`, `begin()`, `transaction()` and `ping()`), `moleculer.pg.ping.total`, `.ping.error.total` and `moleculer.pg.connection.error.total`, with the labels `host`, `port` and `database`.
- **Transactions**: `pg.begin()` gives a `Tx` that works where sqlx wants an executor (`&mut *tx`); `tx.after_commit(async move { c.emit(..).await })` (with `let c = ctx.clone();` before) runs after the commit, so an event is sent only for data that is stored. A commit fails, and the hooks do not run, when an earlier statement of the transaction failed and its error was swallowed. Dropping a `Tx` rolls back and forgets the hooks. `pg.transaction(|tx| Box::pin(async move { .. }))` commits on `Ok` and rolls back on `Err`.
- **Dynamic `WHERE`**: `Filter` joins conditions with `AND`. The text of a condition is `&'static str` with `{}` for each value (every `{}` is the same value), so request data cannot get into the conditions; `and_opt` skips a `None`, and `and_with(value, |p| format!(..))` takes text that you build from the `$n` of the value. `build(head, tail)` does not check its text: keep request data out of it, a sort column must come from a list of yours.
- **Errors**: `.map_db()` turns a sqlx error into a Moleculer error: no row is 404 `NOT_FOUND`, a unique or foreign key violation 409, a not null or check violation 400, a value the database cannot read (a bad uuid, a number out of range) 400 `INVALID_VALUE`, a deadlock 409 `DB_CONFLICT` and a lost or full database 503 `DB_UNAVAILABLE` (both retryable), a statement timeout 504, anything else 500 `DB_ERROR`. The database's own text and the name of the constraint are logged, not sent.
- **Rate limits by business key**: `RateLimit::ctx_key` gives the key from the `Context` after `authenticate` and `authorize`, so a limit can be per user or per tenant; `RouteConfig::rate_limits` adds more limits to a route (all are counted); `retry_after` sends `Retry-After`. In an action, `RateLimiter::new(limit).check(key)` counts a hit of any key and fails with a 429; build the `RateLimiter` once and keep it in the state of the service (a new one has empty counters, and with Postgres its own cleanup counter). `moleculer-rs-rate-limit-sqlx` keeps the counters in Postgres (`RateLimit::default().store(PgRateLimit::new(pg).factory())`), so every node shares them; windows are slices of the clock, so all nodes agree on when one ends (a 15-minute window is not "15 minutes since the first hit": `retryAfter` is the time to the end of the slice, and a burst around the edge can count twice). Give each rule its own `.prefix("name")`: limits with the same prefix, window and key are one counter. If the database fails or takes more than `timeout` (1 s) the request goes on, unless `fail_closed()` is set.

## Background jobs

The crate `moleculer-rs-cron` runs jobs while a service is started and stops them with it:

```rust,ignore
use moleculer_rs_cron::{Cron, Job};

let cron = Cron::new()
    .job(Job::every("sweep", Duration::from_secs(30), |broker| async move { /* .. */ Ok(()) }))
    .job(Job::at("digest", "0 7 * * *", |broker| async move { Ok(()) })?)     // UTC; 6 fields add seconds
    .job(Job::at("report", "0 8 * * *", |broker| async move { Ok(()) })?
        .time_zone("Asia/Ho_Chi_Minh")?);
let users = Service::new("users").mixin(cron.service());
```

- A job gets the broker, so it can call actions and emit events. It never overlaps itself; a run that fails or panics is logged and the job goes on. `run_on_start()` also runs it once at start.
- When the broker stops, no new run starts (except one whose lock is being asked for at that moment) and the runs in progress are let finish, up to `stop_timeout` (30 s). A run that can be long takes a `Shutdown` (`Job::every_with_shutdown`, `Job::at_with_shutdown`) and ends early: `shutdown.is_stopping()` in a loop, or `shutdown.stopped()` in a `tokio::select!` next to the work.
- `time_zone(..)` takes an IANA name and applies to one `Job::at` job (`Job::every` has no time of day: it fails). With daylight saving time, a fixed time the clock skips runs right after the gap, and one it repeats runs once.
- On several nodes every node runs the job. `Cron::lock(..)` takes a `CronLock`; with `moleculer-rs-cron-sqlx`, `PgCronLock::new(pg)` gives each scheduled run to one node. A cron expression gives every node the same slot, so the run is exactly once; for an interval the slot comes from the epoch time divided by the period, so a run may be doubled or missed at the edge of a period. The `run_on_start` run goes to one node too: for a cron expression, the nodes that start within the same minute share it. `PgCronLock` keeps its claims in `cron_claims` (`table(..)` names another) for 24 h, and the latest one of each job always (`retention(..)`; it only has to outlast the clock differences and delays between nodes, and nodes that share the table should agree); `ensure_table()` creates the table.

## Outbox and mail

The crate `moleculer-rs-outbox-sqlx` is a transactional outbox in Postgres: a message is written in the same transaction as your data and delivered after the commit, with retries. `ctx.emit` does not survive a crash between the commit and the emit; the outbox does.

```rust,ignore
use moleculer_rs_outbox_sqlx::{Delivery, Outbox};
use moleculer_rs_sqlx::{Pg, PgOptions};

let pg = Pg::new(PgOptions::new(url));
let outbox = Outbox::new(pg.clone());          // table `outbox`; ensure_table() creates it
let worker = outbox.worker()
    .topic("mail", |message, broker| async move { /* send message.payload */ Ok(Delivery::sent()) })
    .emit_events();                            // other topics become events with the payload as params
let service = Service::new("outbox").mixin(worker.service());   // opens the pool, stops it last

let mut tx = pg.begin().await?;
// ... INSERTs on &mut *tx ...
outbox.enqueue(&mut *tx, "order.placed", json!({ "id": 1 })).await?;
tx.commit().await?;
```

- A handler returns `Delivery::sent()`, `Delivery::skip(reason)` (not an error; for example an expired link), `Delivery::fail(reason)` (no retry) or an error, which is retried after the next of `retry(..)` (default 30 s, 2 min, 10 min, 1 h, 6 h, then `failed`). A panic counts as an error.
- Several nodes can run the worker on one table: each message goes to one node (`FOR UPDATE SKIP LOCKED`). A message left `sending` by a node that died is put back after `stuck_after` (default 5 min; keep it above the longest handler). `sent` and `skipped` rows are deleted after `keep` (7 days); `failed` ones stay, and `Outbox::requeue(id, topic, within)` puts them back.
- `enqueue_after(.., delay)` delivers later. `Outbox::table("name")` uses another table. Ids are text (`Message.id`, the id `enqueue` returns).
- A worker takes only the topics it has a handler for; `default_topic(handler)` takes every other topic, and `emit_events()` turns it into an event. A message nobody takes stays `pending`: the worker says so in the log every 10 minutes, and `worker.unhandled_topics()` lists them (for a health check).
- `Delivery::clear([..])` empties columns in the same `UPDATE` that marks the message. Each `Clear` says what a column is left with: `Clear::null(column)`, `Clear::default_value(column)` (for `payload` of the default table, `{}`) or `Clear::to(column, "''")` for a `NOT NULL` column without a default. `Worker::clear_on_skip([..])` is what is always cleared of a skipped message. `Worker::claim_where("o.tenant_id IS NOT NULL")` takes only the rows that match (a `&'static str` on alias `o`; the rest stay untouched), `Worker::skip_where("o.expires_at <= now()", "expired")` marks the `pending` rows that match as `skipped` (the other half of `claim_where`, so a row it leaves does not wait for ever), and `Worker::no_sweep()` keeps `sent` and `skipped` rows for ever.
- The worker runs as a cron job named `outbox` for the table `outbox`, else `outbox:<table>`: a `CronLock` claims its runs by that name. Workers that share a table and a lock, such as two with different `claim_where` conditions, need a `Worker::name(..)` each.
- `Outbox::requeue_where(Requeue::within(d).filter("o.tenant_id = $1::uuid", [tenant]).include_pending_tried())` puts messages back by other columns too (the values are text parameters, numbered from `$1` in each filter) and can take the `pending` ones that were tried, so they go at once and not after their wait. `Requeue::any_age()` replaces `within` for a message that may be older than any window (name its `id`).
- A table that exists already, with its own column names or columns, is used with `Outbox::columns(Columns::new().id_type(IdType::Uuid).topic("kind").sent_at("sent_at").row_as_payload())`. With `row_as_payload` the handler gets the whole row as a JSON object and you write the rows with your own `INSERT` (in your transaction); `Worker::clear_on_skip([Clear::to("html_body", "''"), Clear::null("text_body")])` empties the columns of a skipped message. `sent_at(..)` names a column set only when a message is sent; `finished_at(..)` one set when it ends any way.

The crate `moleculer-rs-mail` sends over SMTP with `lettre`: `Smtp::new(SmtpOptions::new(host, from).security(Security::StartTls).credentials(..))`, then `smtp.send(&Mail::new(to, subject, html, text))`. A `Mail` is `Serialize`/`Deserialize`, so it goes in an outbox as the payload:

```rust,ignore
.topic("mail", move |message, _| { let smtp = smtp.clone(); async move {
    let mail: Mail = serde_json::from_value(message.payload).map_err(|e| Error::client(e.to_string(), "BAD_MAIL"))?;
    match smtp.send(&mail).await {
        Err(err) if !err.retryable => Ok(Delivery::Fail(err.message)),   // address refused for good
        other => other.map(|()| Delivery::sent()),
    }
}})
```

- Errors say whether to retry: `MAIL_INVALID` (400), `MAIL_REJECTED` (502, a 5xx from the server) and `MAIL_TLS` (502, the connection cannot be secured: the `Security` does not match the port, the server has no STARTTLS, the certificate is refused) are not retryable; `MAIL_UNAVAILABLE` (503, connection, timeout or 4xx) and `MAIL_AUTH` (502, the server does not accept the user or password) are, so mail that waits is not given up while a password is being fixed.
- `also_to(..)`, `cc(..)` and `bcc(..)` add one address each (`Ann <ann@example.org>` works), `from(..)` replaces the sender of `SmtpOptions` for one message, `header(name, value)` adds a header such as `List-Unsubscribe` (one that the mail or the SMTP options set, like `To` or `Content-Type`, is refused with `MAIL_INVALID`), and `attach(Attachment::new("invoice.pdf", bytes).content_type("application/pdf"))` adds a file; `.inline("logo")` makes it part of the HTML (`<img src="cid:logo">`). Attachments are serialized in base64, so they are part of an outbox payload.
- `timeout` (30 s) limits a whole send. STARTTLS is required unless you choose `Security::None`. Subject and names cannot inject headers.
- For a server that a user typed in, resolve the name yourself, refuse private addresses, and pass the address that passed to `connect_to(..)`; the TLS handshake still checks the certificate against `host`.

## Jobs

The crate `moleculer-rs-jobs` tracks work that runs longer than a request may: an action starts it, answers with its id, and the client asks for the status, progress and result of the id, or cancels it. It is a task store, **not a queue**: the work is a future that runs at once on the node that started it, a start over the limits is refused, nothing is retried, and a job whose node stops is not run again elsewhere. For queued, retried and distributed work use a queue (`moleculer-bull` in the Node.js ecosystem). `moleculer-rs-jobs-sqlx` keeps the jobs in Postgres, so any node can answer for a job that another node runs; the memory store (`MemoryJobStore`) is for one node.

```rust,ignore
let jobs = Jobs::new(Arc::new(PgJobStore::new(pg.clone())));       // the service creates the table if it is missing
let service = Service::new("reports").mixin(jobs.service()).mixin(pg.service());   // the database last

// the action that starts it: one running report per user, four on the whole cluster
let limits = Limits::new().per_owner(1).per_kind(4);
let report = NewJob::new("report").owner(user_id.clone());        // the owner is optional
match jobs.start(&broker, report, limits, |job| async move {
    job.progress(json!({ "percent": 50 })).await?;
    tokio::select! {
        _ = job.stopped() => Ok(json!(null)),                     // cancelled, or the node is stopping
        rows = build_report() => Ok(json!({ "rows": rows? })),
    }
}).await? {
    Start::Started(id) => /* answer { "jobId": id } */,
    Start::OwnerBusy => /* your 429 */,
    Start::AtCapacity => /* your 429 */,
}

// the action that answers the poll: only the owner sees the job
let status = jobs.status(&id, &user_id).await?.map(|job| job.status_json());
// running (+ progress) | done + result | failed + error | cancelled
let any = jobs.get(&id).await?;                  // whoever owns it, or nobody: for administration
jobs.cancel_owned(&id, &user_id).await?;         // or jobs.cancel(&id)

// before the work of reading a big body: would a job start now? Nothing is created.
if jobs.peek("report", Some(&user_id), limits).await? != Admission::Created { /* your 429 */ }
let running = jobs.running_count("report", None).await?;   // or Some(&user_id) for one owner
```

- The work gets a `JobContext` (`id()`, `progress(value)`, `stop_reason()`, `stopped()`) and returns a `Result<Value>`: an error fails the job with its `kind` as the code, a panic with `JOB_PANIC`.
- A running job stays in the store as long as its node renews its `lease` (60 s, renewed three times in that time). A job that is done, failed or cancelled is kept for `ttl` (30 minutes) from its end.
- `cancel` marks the job `cancelled` at once and frees its place in the limits. The task is never aborted: the work is told through `JobContext` (at once on its own node, within a third of the lease on another) and has to stop by itself.
- The limits are checked and the job recorded in one step, so two nodes cannot both take the last place (in Postgres, an advisory lock per kind).
- When a node stops, `stop_timeout` (30 s) lets the running jobs finish and the rest is marked failed; after a crash the other nodes mark them failed when they see the node leave the cluster (`fail_jobs_of_lost_nodes(false)` turns that off), or the node does when it starts again with the same node id. A single node that restarts under another id has nobody to see it leave, and its old jobs are gone when their lease runs out, never reported: give each node a fixed id (`NODEID`). `NewJob::meta(..)` keeps data of yours with the job, and `on_orphans(|jobs| ..)` gets the lost jobs with it, for example to give back a quota.
- The mixin added last starts first and stops last, so mix the database in after the jobs.

## Storage

The crate `moleculer-rs-storage` is one `Storage` trait for files, so a service picks where they live at start-up and the rest of the code does not care: `LocalStorage::new(dir, base_url)` here, a bucket with `storage-s3` (crate `moleculer-rs-storage-s3`, S3, Cloudflare R2 and other S3-compatible servers).

```rust,ignore
let local = LocalStorage::new("public/media", "/media").staging_suffixes([".upload"]);
let storage: Arc<dyn Storage> = Arc::new(local);
storage.put("library/a.png.upload", bytes, &ObjectOptions::default()).await?;      // a new upload waits...
let options = ObjectOptions::new()
    .content_type("image/png")
    .content_disposition(inline_disposition("a.png"));                             // also .cache_control(..)
storage.rename("library/a.png.upload", "library/a.png", &options).await?;          // ...until it is complete
let head = storage.head("library/a.png", 4096).await?;       // size and first bytes, None when missing

let page = storage.list("library/", &ListOptions::new().limit(100)).await?;       // page.objects, page.next
let first = storage.get_range("library/a.png", 0, 16).await?;
let reader = storage.get_reader("library/a.png").await?;                           // a stream (AsyncRead)
```

- Keys are the same everywhere: segments separated by `/`, no empty segment, no `.` or `..`, no leading `/`. Anything else is a 400 `STORAGE_INVALID_KEY`; a missing object is a 404 `STORAGE_NOT_FOUND`; a failure of the storage is `STORAGE_ERROR` (500), or `STORAGE_UNAVAILABLE` (503, retryable) when the server cannot be reached or is busy.
- `LocalStorage` writes through a temporary file, so a reader never sees half a file. It ignores `ObjectOptions`; the file server decides from the name. Staging is off by default: with `staging_suffixes([".upload", ".part"])`, keys that end with one of them are kept in `.staging/`, out of reach of the file server (`Assets` does not serve names that start with a dot), until they are renamed.
- `list(prefix, options)` gives pages of up to 1000 objects in the byte order of their keys; the prefix is plain text, so `a/b` also matches `a/bc`. Pass `page.next` to `ListOptions::cursor(..)` for the next page. `LocalStorage` reads and sorts the whole directory for every page, so it is for modest directories.
- `url(key)` percent-encodes the key: pass it as it is. `sign_get(key, ttl)` gives a temporary download address for a bucket that is not public; a directory fails with `STORAGE_UNSUPPORTED` (501).
- `copy(from, to, options)` keeps the source (a client can finish an upload again after a failure further on); `rename` is a copy and a delete on S3. `put_file(key, &path, options)` uploads a file as a stream, so a large file is not in memory.
- `sign_put(key, content_type, ttl)` gives a request that a browser can send to upload straight to the bucket, or `None` when the storage cannot (a directory).
- `S3Storage` adds multipart uploads for large files: `create_multipart`, `sign_part` (the browser uploads each part and keeps its `ETag`), `complete_multipart`, `abort_multipart`. `S3Options::new(endpoint, bucket, key_id, secret).region("auto").public_url(..)` takes an access key; for an IAM role or a session token, build an AWS client and give it to `S3Storage::from_client(client, bucket)`; checksums are only sent when required, which R2 and other servers than AWS expect.
- `storage-s3` needs Rust 1.94.1 (the AWS SDK does), newer than the 1.91 of the rest.

## Observability

- **Metrics** with Prometheus, Event (`$metrics.snapshot`), Console, CSV, StatsD and Datadog reporters.
- **Debugging**: `ActionLogger` and `TransitLogger`.
- **Tracing** with Console, Event, Zipkin, NewRelic and Datadog exporters and an OpenTelemetry bridge that gives a request the same trace ID on every node, taken from the Moleculer trace ID; parent links are exact inside a node only. Span tags are set per broker or per action and event.
- **Logs** go through `tracing`: set levels per module with `RUST_LOG`, as Moleculer's `logLevel` per module. `init_logging()` (feature `logging`) reads `LOGLEVEL`, `RUST_LOG` and `LOGGER`, and sets the format with `LOGFORMAT=json` (one JSON object per line, default `full`) and the colors with `LOGCOLORS=true|false|auto` (`auto`: only on a terminal; `NO_COLOR` is honored), so `docker logs` stays readable by a machine.

# moleculer-rs-sqlx

Postgres through sqlx for moleculer-rs: a pool tied to the service life cycle, transactions with
after-commit hooks and typed dynamic filters.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

## Pool

```rust,ignore
let pg = Pg::new(PgOptions { max_connections: 20, ..PgOptions::new(url) });
let users = Service::new("users").mixin(pg.service());   // opens on start, closes on stop
```

`pg.pool()` gives the sqlx `PgPool`; `pg.begin()` and `pg.transaction(..)` give transactions;
`pg.ping()` is a health check; `pg.acquire()` is `pool().acquire()` with its wait in the metrics.
`pg.fast_pool()` gives a pool that does not ping on release, twice the queries per second for short
queries (see below).

### Ping before a query

| Option | Default | |
|---|---|---|
| `test_before_acquire` | `true` | ping an idle connection before a query uses it and replace it when it is dead |
| `test_after_idle` | `Some(1 s)` | ping only a connection that was idle at least this long; `None` pings every one |

The pool of sqlx tests a connection when a query gives it back (it always pings it), so a ping
before a query that runs a moment later only adds a round trip. Where a round trip takes about 1 ms the default gave
twice the queries per second of a ping before every query; on the same host it saved a fourth of
the CPU per query. The price: when the server goes away (restart, failover) a query that finds a
connection used within the last second can fail once with 503 `DB_UNAVAILABLE`. After a failed
ping or a call that could not reach the database every idle connection is pinged for 5 s, so it
is a few queries, not one per connection (while the server restarted under load, about 4 more
failed than with a ping before every query).

- Keep the default for most services.
- `test_after_idle: None` pings before every query: for a service that must not lose a query to
  a restart and sits next to its database.
- `test_before_acquire: false` never pings: after a restart each dead connection fails one query.
- Keep `idle_timeout` below the time after which the network drops idle connections.
- `test_after_idle` only works below `min(idle_timeout, max_lifetime)` (30 s with the defaults):
  the pool's upkeep puts every idle connection back that often, which restarts its idle time, so
  a connection is never seen idle for longer. A threshold at or above that never pings, and each
  connection the server closed fails one query. Use 1 to 5 s; for a higher one raise
  `idle_timeout` above it, or use `None` to ping every time. The pool logs a warning when it opens
  with a threshold it cannot reach.

### A pool that does not ping on release

sqlx pings every connection that goes back to its pool, a round trip while the connection is
still held, and no option turns that off. A query costs two round trips: for a short query the
pool is half of its time. `pg.fast_pool()` gives a pool that does not ping a connection whose last
query ended normally; it checks only a connection that may be in a state nobody knows (a query
dropped half way by a timeout or a cancelled request, an error, a result not read to its end, a
transaction neither committed nor rolled back). It keeps the settings of `PgOptions`
(`max_connections`, `min_connections`, `acquire_timeout`, `idle_timeout`, `test_before_acquire`,
`test_after_idle`), the events and the metrics.

Change `pg.pool()?` into `pg.fast_pool()?` and `&PgPool` into `&FastPool`:

```rust,ignore
let db: FastPool = pg.fast_pool()?;                 // opened on the first call
let name: String = sqlx::query_scalar("SELECT name FROM users WHERE id = $1")
    .bind(id)
    .fetch_one(&db)                                 // fetch_all, fetch_optional, fetch, execute, ..
    .await
    .map_db()?;

let mut conn = db.acquire().await?;                 // several statements on one connection
sqlx::query("SELECT 1").execute(&mut *conn).await.map_db()?;
```

`pg.begin()`, `pg.transaction(..)` and `pg.ping()` use it from the first call of `fast_pool()` on,
and `pg.lease()` is `db.acquire()` with its wait in the metrics. A `begin()` inside a transaction
is a savepoint, as in sqlx.

Measured on short queries (a `SELECT` of 4 rows, a pool of 10, 32 tasks on 2 threads, 10 s, the mean
of 3 rounds run one after the other; a Mac, Postgres 16 in Docker on the same host; the second
pair of columns with the program limited to 2 CPUs and Postgres on others):

| | `pg.pool()` | `pg.fast_pool()` | `pg.pool()` in Docker | `pg.fast_pool()` in Docker |
|---|---|---|---|---|
| 1 query per request | 8,400 req/s, p50 3.7 ms | 16,600 req/s, p50 1.9 ms | 94k req/s, p50 0.31 ms | 175k to 190k req/s, p50 0.16 ms |
| 3 queries per request | 2,760 req/s | 5,490 req/s | 32k req/s | 63k req/s |

sqlx with its connections taken by hand and never pinged gave 16,600 req/s on the same host, so
the pool is as fast as that. The gain is the round trip that is saved: the shorter the query, the
more it is, and it fades as the query takes longer than the round trip. With the pool of sqlx,
taking one connection for the three queries of a request (`pool().acquire()`) gave 4,140 req/s on
the host; with this pool the same is `db.acquire()`, which is pinged once when it goes back.

Use `pg.pool()` when you need what only sqlx's own pool gives: `sqlx::Acquire` (a
`Transaction<'_, Postgres>`), a library that takes a `PgPool`. Use `pg.fast_pool()` for a service
that runs short queries. Take one of them: a service that takes both has two pools, up to
`max_connections` each.

Known limits:

- A query that the caller gave up (a timeout, a cancelled request) is still running on the server,
  and its connection is not free until the server has finished and the pool has checked it, as
  in sqlx. The place is held until then, so the server never has more than `max_connections`
  connections of the pool. Set `statement_timeout` in `PgOptions` so that a forgotten query ends;
  `close()` waits for these too.
- A transaction started by `execute(&db)` of `BEGIN` is not seen: that statement ended normally, so
  the connection goes back inside the transaction. Use `db.begin()` or `pg.begin()`.
- `FastPool` does not implement `sqlx::Acquire`: a `Transaction<'_, Postgres>` cannot own one of its
  connections. Use `begin()` for a transaction, `acquire()` for a connection.
  A function that took `&mut Transaction<'_, Postgres>` takes `&mut PgConnection` instead (a `Tx`
  dereferences to one), and `Tx::commit` returns this crate's `Error`, not `sqlx::Error`.
- A connection of `acquire()` or `lease()` is pinged when it is dropped, in a task of its own,
  because the pool cannot know what was done with it.
- A pool dropped without `close()` closes its connections without telling the server, which logs
  a lost client. Close it (`pg.close()`, or the mixin when the service stops).
- The pool relies on how sqlx 0.8 reads an answer and counts a transaction. When you upgrade sqlx,
  run `tests/fast_pool.rs` and `tests/fast_pool_safety.rs` (see `tests/README.md`).

## Events and metrics

The mixin `pg.service()` tells the broker how the database is doing, as the transporter does.

Local events, sent when the state changes (not repeated while it stays):

| Event | When | Payload |
|---|---|---|
| `$pg.connected` | the pool opened; the database is back after `$pg.disconnected` | `host`, `port`, `database`, `wasReconnect` (`false` at the start, `true` after a disconnect) |
| `$pg.disconnected` | the database cannot be reached (connection refused or lost, server going away or full) | `host`, `port`, `database`, `error` |

The password and the url are never in a payload. Listen in a service like for `$node.disconnected`:

```rust,ignore
let service = Service::new("users")
    .mixin(pg.service())
    .event(Event::new("$pg.disconnected", |ctx: Context| async move {
        eprintln!("database lost: {}", ctx.params["error"]);
        Ok(())
    }));
```

`PgOptions { health_interval: Some(Duration::from_secs(5)), .. }` checks the database every 5 s
with a connection of its own (opened, pinged and closed, outside the pool), so the events also
come while nobody uses the service. Without it only `pg.acquire()`, `begin()`, `transaction()`
and `ping()` notice a lost database; a query run directly on `pg.pool()` does not. It is off by
default.

With metrics on in the broker (`ServiceBroker::builder().metrics(true)`) the pool is in the
registry, labelled `host`, `port` and `database`:

| Metric | Type | |
|---|---|---|
| `moleculer.pg.connected` | gauge | 1 while the database answers |
| `moleculer.pg.pool.size`, `.idle`, `.active` | gauge | open, idle and used connections (read every second) |
| `moleculer.pg.pool.acquire.time` | histogram, ms | wait for a connection in `pg.acquire()` only |
| `moleculer.pg.pool.acquire.timeout.total` | counter | `acquire()`, `begin()`, `transaction()` or `ping()` that waited out `acquire_timeout` |
| `moleculer.pg.ping.total` | counter | pings of idle connections and of the health check |
| `moleculer.pg.ping.error.total` | counter | pings that failed |
| `moleculer.pg.connection.error.total` | counter | times the database could not be reached |

sqlx has no hook on a query run on `pg.pool()`, so such a query is not timed.

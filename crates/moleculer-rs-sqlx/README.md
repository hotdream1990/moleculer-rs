# moleculer-rs-sqlx

Postgres through sqlx for moleculer-rs: a pool tied to the service life cycle, transactions with
after-commit hooks and typed dynamic filters.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

It is on sqlx 0.9 and needs Rust 1.94 (the rest of the workspace needs 1.91). `moleculer_rs_sqlx::sqlx`
is that sqlx. The pool of this crate is its own type, not a `sqlx::PgPool`: a library that takes a
`PgPool` (SeaORM 2, a session or job store) needs a pool of its own, on the same major of sqlx:

```rust,ignore
let for_library = moleculer_rs_sqlx::sqlx::PgPool::connect(&url).await?;
let db = sea_orm::SqlxPostgresConnector::from_sqlx_postgres_pool(for_library);
```

sqlx 0.9 takes only a literal as SQL text; text built at run time (a table name from
your configuration, the SQL of a `Filter`) goes in as `sqlx::AssertSqlSafe(text)`, which says that
you have seen what went into it.

## Pool

```rust,ignore
let pg = Pg::new(PgOptions::new(url).max_connections(20));
let users = Service::new("users").mixin(pg.service());   // opens on start, closes on stop
```

There is one pool. `pg.pool()` gives the `Pool` to hand to sqlx where a `&PgPool` goes;
`pg.acquire()` gives a `PoolConn` for several statements on one connection, with its wait in the
metrics; `pg.begin()` and `pg.transaction(..)` give transactions; `pg.ping()` is a health check.
Every part of a service that needs the database takes it from the same `Pg`.

```rust,ignore
let db: Pool = pg.pool()?;
let name: String = sqlx::query_scalar("SELECT name FROM users WHERE id = $1")
    .bind(id)
    .fetch_one(&db)                                 // fetch_all, fetch_optional, fetch, execute, ..
    .await
    .map_db()?;

let mut conn = pg.acquire().await?;                 // several statements on one connection
sqlx::query("SELECT 1").execute(&mut *conn).await.map_db()?;
```

Migrations run on a connection of the pool (turn on the `migrate` and `macros` features of your own
`sqlx` dependency):

```rust,ignore
sqlx::migrate!().run(&mut *pg.acquire().await?).await?;
```

### No ping on release

sqlx pings every connection that goes back to its pool, a round trip while the connection is
still held, and no option turns that off. A query costs two round trips: for a short query the
pool is half of its time. This pool does not ping a connection whose last query ended normally; it
checks only a connection that may be in a state nobody knows (a query dropped half way by a timeout
or a cancelled request, an error, a result not read to its end, a transaction neither committed nor
rolled back). It keeps the settings of `PgOptions` (`max_connections`, `min_connections`,
`acquire_timeout`, `idle_timeout`, `test_before_acquire`, `test_after_idle`), the events and the
metrics. A `begin()` inside a transaction is a savepoint, as in sqlx.

**This pool is a stopgap.** sqlx 0.9.1 (and 0.8.6, and `main`, read on 2026-12-21) still ping in
`return_to_pool` (`sqlx-core/src/pool/connection.rs`, `self.raw.ping()`). The upstream issue
[transact-rs/sqlx#4469](https://github.com/transact-rs/sqlx/issues/4469) and pull request
[#4470](https://github.com/transact-rs/sqlx/pull/4470) would skip the ping when the connection is
idle, the same condition as here. When a sqlx release has it, this pool goes and `pg.pool()` gives
sqlx's own `PgPool` again under the same name `Pool` (and `PoolConn` for `pg.acquire()`), so the
code of a service does not change.

Measured on short queries (a `SELECT` of 4 rows, a pool of 10, 32 tasks on 2 threads, 10 s, the mean
of 3 rounds run one after the other; a Mac, Postgres 16 in Docker on the same host; the second
pair of columns with the program limited to 2 CPUs and Postgres on others), against the pool of
sqlx:

| | sqlx pool | this pool | sqlx pool in Docker | this pool in Docker |
|---|---|---|---|---|
| 1 query per request | 8,400 req/s, p50 3.7 ms | 16,600 req/s, p50 1.9 ms | 94k req/s, p50 0.31 ms | 175k to 190k req/s, p50 0.16 ms |
| 3 queries per request | 2,760 req/s | 5,490 req/s | 32k req/s | 63k req/s |

sqlx with its connections taken by hand and never pinged gave 16,600 req/s on the same host, so
the pool is as fast as that. The gain is the round trip that is saved: the shorter the query, the
more it is, and it fades as the query takes longer than the round trip. With the pool of sqlx,
taking one connection for the three queries of a request gave 4,140 req/s on the host; with this
pool the same is `pg.acquire()`, which is pinged once when it goes back.

Known limits:

- A query that the caller gave up (a timeout, a cancelled request) is still running on the server,
  and its connection is not free until the server has finished and the pool has checked it, as
  in sqlx. The place is held until then, so the server never has more than `max_connections`
  connections of the pool. Set `statement_timeout` in `PgOptions` so that a forgotten query ends;
  `close()` waits for these too.
- A transaction started by `execute(&db)` of `BEGIN` is not seen: that statement ended normally, so
  the connection goes back inside the transaction. Use `db.begin()` or `pg.begin()`.
- `Pool` does not implement `sqlx::Acquire`: a `Transaction<'_, Postgres>` cannot own one of its
  connections. Use `begin()` for a transaction, `acquire()` for a connection.
  A function that took `&mut Transaction<'_, Postgres>` takes `&mut PgConnection` instead (a `Tx`
  dereferences to one), and `Tx::commit` returns this crate's `Error`, not `sqlx::Error`.
- A connection of `acquire()` is pinged when it is dropped, in a task of its own, because the pool
  cannot know what was done with it.
- A pool dropped without `close()` closes its connections without telling the server, which logs
  a lost client. Close it (`pg.close()`, or the mixin when the service stops).
- The pool relies on how sqlx 0.9 reads an answer and counts a transaction. When you upgrade sqlx,
  run `tests/fast_pool.rs` and `tests/fast_pool_safety.rs` (see `tests/README.md`).

### Ping before a query

| Option | Default | |
|---|---|---|
| `test_before_acquire` | `true` | ping an idle connection before a query uses it and replace it when it is dead |
| `test_after_idle` | `Some(1 s)` | ping only a connection that was idle at least this long; `None` pings every one |

A connection used a moment ago is trusted: a ping before a query that runs right after the last
one only adds a round trip. Where a round trip takes about 1 ms the default gave twice the queries
per second of a ping before every query; on the same host it saved a fourth of the CPU per query.
The price: when the server goes away (restart, failover) a query that finds a connection used
within the last second can fail once with 503 `DB_UNAVAILABLE`. After a failed ping or a call that
could not reach the database every idle connection is pinged for 5 s. A restart under load still
fails about one query per connection that was busy at that moment. A connection that came back
after an error, a cancelled query or a transaction left open is always pinged first.

Queries that failed in one restart of Postgres under load (a pool of 20, Docker, the median of 5
rounds; the pool of sqlx with `test_after_idle` as named):

| Queries in flight | this pool, default | sqlx pool, default | this pool, `None` | sqlx pool, ping before every query |
|---|---|---|---|---|
| 10 | 10 | 8 | 5 | 6 |
| 50 | 20 | 10 | 7 | 9 |

Over the same runs the default served 15 to 31 percent more queries than the pool of sqlx, and
`None` 3 to 18 percent more than sqlx with a ping before every query.

- Keep the default for most services.
- `test_after_idle: None` pings before every query, one more round trip each: for a service that
  must not lose a query to a restart and sits next to its database.
- `test_before_acquire: false` never pings: after a restart each dead connection fails one query.
- Keep `idle_timeout` below the time after which the network drops idle connections.
- `test_after_idle` only works below `min(idle_timeout, max_lifetime)` (30 s with the defaults):
  the pool's upkeep closes a connection idle for that long, so almost none is seen idle for
  longer. A threshold at or above that hardly ever pings, and each connection the server closed
  fails one query. Use 1 to 5 s; for a higher one raise `idle_timeout` above it, or use `None` to
  ping every time. The pool logs a warning when it opens with a threshold it cannot reach.

## Stricter default isolation

A database whose default is `repeatable read` or `serializable` refuses a statement now and then
because of a concurrent one (SQLSTATE 40001). `retry_conflicts(|| query.execute(&db))` runs such a
statement again; the jobs, outbox, cron and rate limit stores use it for their own. It is for a
statement that is a transaction of its own: a transaction of yours keeps its isolation level, and
a refused one has to be run again as a whole.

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

`PgOptions::new(url).health_interval(Duration::from_secs(5))` checks the database every 5 s
with a connection of its own (opened, pinged and closed, outside the pool), so the events also
come while nobody uses the service. Without it only `pg.acquire()`, `begin()`, `transaction()`
and `ping()` notice a lost database; a query run directly on `pg.pool()` does only when it needs a
new connection and the server refuses it. It is off by default.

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

A query run directly on `pg.pool()` is not timed.

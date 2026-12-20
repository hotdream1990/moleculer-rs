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

### Ping before a query

| Option | Default | |
|---|---|---|
| `test_before_acquire` | `true` | ping an idle connection before a query uses it and replace it when it is dead |
| `test_after_idle` | `Some(1 s)` | ping only a connection that was idle at least this long; `None` pings every one |

The pool already tests a connection when a query gives it back, so a ping before a query that
runs a moment later only adds a round trip. Where a round trip takes about 1 ms the default gave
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

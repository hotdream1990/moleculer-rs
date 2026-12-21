# Tests

`offline.rs` runs with `cargo test -p moleculer-rs-sqlx`. The tests in `postgres.rs`,
`pool_health.rs`, `migrate.rs`, `fast_pool.rs` and `fast_pool_safety.rs` need a Postgres and are ignored by
default.

Start a throwaway database, point `TEST_DATABASE_URL` at it and run the ignored tests:

```bash
docker run -d --rm --name mrs-test-pg -p 127.0.0.1:55432:5432 -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=app postgres:16-alpine
```

```bash
TEST_DATABASE_URL=postgres://postgres:pw@127.0.0.1:55432/app cargo test -p moleculer-rs-sqlx -- --ignored
```

```bash
docker rm -f mrs-test-pg
```

`pool_health.rs` tests the ping policy, the `$pg.*` events and the `moleculer.pg.*` metrics. It
needs no more than the database: for the events it puts a small TCP forwarder in front of it and
stops it and starts it again, as a restart of the server would, and for the ping it ends the
backends of its own connections (by `application_name`) with `pg_terminate_backend`.

`migrate.rs` runs a sqlx `Migrator` on a connection of `pg.acquire()`. `fast_pool.rs` tests the
pool, which does not ping on release (`Pg::pool`): queries through `&Pool`, a connection that goes back at once after a normal query, cut and failed queries,
transactions, a killed backend, `max_connections`, `idle_timeout` and `min_connections`, and a
database that goes away and comes back (through the forwarder). `fast_pool_safety.rs` is what must
hold when things go wrong: a `BEGIN` cut on its way, nested transactions as savepoints, a pool
closed or dropped while connections come back, a server that comes back after a long wait, a
query the server still runs after the caller left (it takes 12 s), the gauges of a pool that
shrinks, and a stress test on two threads that cuts queries, transactions and `BEGIN` at random.
The unit test of `max_lifetime` is in `src/fast.rs` and runs with the same `--ignored`.

The tests create their own tables (named `t_*`, or the table of the crate) and drop the ones they
made themselves, so use a database you can write to, not one with data you care about.

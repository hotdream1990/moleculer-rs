//! Postgres through [sqlx](https://docs.rs/sqlx) for
//! [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! It is a crate of its own, next to `moleculer-rs`: add it to your dependencies and
//! `use moleculer_rs_sqlx`.
//!
//! It is on sqlx 0.9 and needs Rust 1.94 (the rest of the workspace needs 1.91). [`sqlx`] is that
//! sqlx. The pool of this crate is its own type, not a `sqlx::PgPool`: a library that takes a
//! `PgPool` (SeaORM 2, a session or job store) needs a pool of its own, on the same major of sqlx:
//!
//! ```ignore
//! let for_library = moleculer_rs_sqlx::sqlx::PgPool::connect(&url).await?;
//! let db = sea_orm::SqlxPostgresConnector::from_sqlx_postgres_pool(for_library);
//! ```
//!
//! sqlx 0.9 takes only a literal as SQL text; text built at run time (a table name from
//! your configuration, the SQL of a [`Filter`]) goes in as `sqlx::AssertSqlSafe(text)`, which
//! says that you have seen what went into it.
//!
//! - [`Pg`]: the pool, which opens when the broker starts a service and closes when it stops, and
//!   tells the broker how the database is doing (`$pg.connected`, `$pg.disconnected`, the
//!   `moleculer.pg.*` metrics).
//! - [`Tx`]: a transaction that runs hooks after a commit, such as a `ctx.emit`.
//! - [`Filter`]: a `WHERE` built at run time; its conditions are literals, its values are binds.
//! - [`db_error`]: a database error as a Moleculer error with a stable `type`.
//!
//! # The pool
//!
//! [`Pg::pool`] gives the [`Pool`] to hand to sqlx where a `&PgPool` goes:
//! `sqlx::query(..).fetch_all(&pool)`, `fetch_one`, `fetch_optional`, `fetch` and `execute`, and
//! `query_as` and `query_scalar`. [`Pg::acquire`] gives a [`PoolConn`] for several statements on
//! one connection and [`Pg::begin`] a [`Tx`]. There is one pool, and every part of the service
//! that needs the database takes it from the same [`Pg`].
//!
//! sqlx pings every connection that goes back to its pool, a round trip while the connection is
//! still held, and no option turns that off. This pool does not ping a connection whose last query
//! ended normally; it checks only a connection that may be in a state nobody knows: a query dropped
//! half way, an error, a result not read to its end, a transaction neither committed nor rolled
//! back. On short queries it gave twice the requests per second of the pool of sqlx (8,400 to
//! 16,600 with one query per request, 2,760 to 5,490 with three, on a Mac with Postgres in Docker;
//! the README of the crate has the conditions and the other figures).
//!
//! **It is a stopgap.** It goes when a sqlx release can skip that ping
//! ([transact-rs/sqlx#4469](https://github.com/transact-rs/sqlx/issues/4469),
//! [#4470](https://github.com/transact-rs/sqlx/pull/4470)); `Pg::pool` then gives sqlx's own
//! `PgPool`, and `Pool` and `PoolConn` stay as the names of the two types.
//!
//! ```no_run
//! use moleculer_rs_sqlx::{DbResultExt, Pg, Pool, sqlx};
//!
//! async fn user_name(db: &Pool, id: i32) -> moleculer_rs_core::Result<String> {
//!     sqlx::query_scalar("SELECT name FROM users WHERE id = $1")
//!         .bind(id)
//!         .fetch_one(db)
//!         .await
//!         .map_db()
//! }
//!
//! # async fn demo(pg: Pg) -> moleculer_rs_core::Result<()> {
//! let db = pg.pool()?;
//! let name = user_name(&db, 7).await?;
//! # let _ = name;
//! # Ok(())
//! # }
//! ```
//!
//! Migrations run on a connection of the pool (turn on the `migrate` and `macros` features of your
//! own `sqlx` dependency):
//!
//! ```ignore
//! sqlx::migrate!().run(&mut *pg.acquire().await?).await?;
//! ```
//!
//! What to know:
//!
//! - A query that the caller gave up (a timeout, a cancelled request) is still running on the
//!   server, and its connection is not free until the server has finished and the pool has checked
//!   it, as in sqlx; the place in the pool is held until then. Set
//!   [`PgOptions::statement_timeout`] so that a forgotten query ends. [`Pool::close`] waits for
//!   these too.
//! - A transaction started with `execute(&db)` of `BEGIN` is not seen, and the connection goes back
//!   inside it. Use [`Pool::begin`] or [`Pg::begin`]; a `begin()` inside one is a savepoint.
//! - [`Pool`] does not implement `sqlx::Acquire`; use [`Pool::begin`] and [`Pool::acquire`]. A
//!   function that took `&mut Transaction<'_, Postgres>` takes `&mut PgConnection` instead (a
//!   `Tx` dereferences to one), and `Tx::commit` returns this crate's `Error`, not
//!   `sqlx::Error`. A connection of `acquire` is pinged when it is dropped, in a task of its own.
//! - A pool dropped without `close` closes its connections without telling the server.
//! - It relies on how sqlx 0.9 reads an answer and counts a transaction: run the tests in
//!   `tests/fast_pool.rs` and `tests/fast_pool_safety.rs` when you upgrade sqlx.
//!
//! # Ping before a query
//!
//! [`PgOptions::test_before_acquire`] (default true) has the pool ping an idle connection before a
//! query uses it, and [`PgOptions::test_after_idle`] (default 1 s) limits that to a connection
//! that was idle at least that long: one used a moment ago is trusted, as a ping is one more round
//! trip. The price is that a query that finds a connection used within the last second dead (the
//! server restarted or failed over just then) fails once with 503 `DB_UNAVAILABLE`; for 5 s after a
//! failed ping or a call that could not reach the database every idle connection is pinged again,
//! but a restart under load fails about one query per connection that was busy at that moment (in
//! a measured restart with a pool of 20 and 50 queries in flight: 20 queries, 10 with the pool of
//! sqlx). Set `test_after_idle` to `None` to ping before every query: 7 queries, as many as sqlx
//! with a ping before each (9), at the price of one round trip per query (for a service that must
//! not lose a query to a restart). Set `test_before_acquire` to false to never ping.
//!
//! The threshold only works below `min(idle_timeout, max_lifetime)` (30 s with the defaults): the
//! upkeep of the pool closes a connection idle for that long, so almost none is seen idle for
//! longer. A threshold at or above that hardly ever pings, and a connection the server closed fails
//! its query. Use 1 to 5 s; for a higher one raise `idle_timeout` above it, or use `None`. The pool
//! logs a warning when it opens with a threshold it cannot reach.
//!
//! # Events and metrics
//!
//! The mixin [`Pg::service`] tells the broker how the database is doing, as the transporter does.
//!
//! Local events, sent when the state changes (not repeated while it stays):
//!
//! | Event | When | Payload |
//! |---|---|---|
//! | `$pg.connected` | the pool opened; the database is back | `host`, `port`, `database`, `wasReconnect` (`false` at the start, `true` after a `$pg.disconnected`) |
//! | `$pg.disconnected` | the database cannot be reached | `host`, `port`, `database`, `error` |
//!
//! The password and the url are never in a payload. [`PgOptions::health_interval`] checks the
//! database at an interval with a connection of its own, so the events come while nobody uses the
//! service; without it only [`Pg::acquire`], [`Pg::begin`], [`Pg::transaction`] and [`Pg::ping`]
//! notice a lost database, and any query that needs a new connection while the server refuses
//! them.
//!
//! With metrics on in the broker (`ServiceBroker::builder().metrics(true)`) the pool is in the
//! registry, labelled `host`, `port` and `database`:
//!
//! | Metric | Type | |
//! |---|---|---|
//! | `moleculer.pg.connected` | gauge | 1 while the database answers |
//! | `moleculer.pg.pool.size`, `.idle`, `.active` | gauge | open, idle and used connections, read every second |
//! | `moleculer.pg.pool.acquire.time` | histogram, ms | wait for a connection in [`Pg::acquire`] only |
//! | `moleculer.pg.pool.acquire.timeout.total` | counter | a call of `acquire`, `begin`, `transaction` or `ping` that waited out `acquire_timeout` |
//! | `moleculer.pg.ping.total` | counter | pings of idle connections and of the health check |
//! | `moleculer.pg.ping.error.total` | counter | pings that failed |
//! | `moleculer.pg.connection.error.total` | counter | times the database could not be reached |
//!
//! A query run on [`Pg::pool`] is not timed: only [`Pg::acquire`] is.
//!
//! ```no_run
//! use std::time::Duration;
//! use moleculer_rs_core::{Context, Event, Service};
//! use moleculer_rs_sqlx::{Pg, PgOptions};
//!
//! // Look at the database every 5 s, so the events come while nobody calls the service.
//! let pg = Pg::new(
//!     PgOptions::new("postgres://localhost/app").health_interval(Duration::from_secs(5)),
//! );
//! let users = Service::new("users")
//!     .mixin(pg.service())
//!     .event(Event::new("$pg.disconnected", |ctx: Context| async move {
//!         eprintln!("database lost: {}", ctx.params["error"]);
//!         Ok(())
//!     }));
//! ```
//!
//! ```no_run
//! use moleculer_rs_core::{Service, Result};
//! use moleculer_rs_sqlx::{Pg, PgOptions, DbResultExt, sqlx};
//!
//! # async fn demo() -> Result<()> {
//! let pg = Pg::new(PgOptions::new("postgres://localhost/app"));
//! // `pg.service()` is a mixin: it connects on start and closes on stop.
//! let users = Service::new("users").mixin(pg.service());
//!
//! // In a handler, once the broker has started:
//! let mut tx = pg.begin().await?;
//! sqlx::query("INSERT INTO users (name) VALUES ($1)")
//!     .bind("Ann")
//!     .execute(&mut *tx)
//!     .await
//!     .map_db()?;
//! tx.commit().await?;
//! # Ok(())
//! # }
//! ```

mod error;
mod fast;
mod filter;
mod metrics;
mod pg;
mod tx;
mod watch;

pub use error::{DbResultExt, db_error, retry_conflicts};
pub use fast::{Pool, PoolConn};
pub use filter::{Filter, Param};
pub use pg::{Pg, PgOptions};
pub use sqlx;
pub use tx::{Tx, TxFuture};

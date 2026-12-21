//! Postgres through [sqlx](https://docs.rs/sqlx) for
//! [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Use it through the `moleculer-rs` crate (`sqlx` feature).
//!
//! - [`Pg`]: a pool that opens when the broker starts a service and closes when it stops, and
//!   tells the broker how the database is doing (`$pg.connected`, `$pg.disconnected`, the
//!   `moleculer.pg.*` metrics).
//! - [`Tx`]: a transaction that runs hooks after a commit, such as a `ctx.emit`.
//! - [`Filter`]: a `WHERE` built at run time; its conditions are literals, its values are binds.
//! - [`db_error`]: a database error as a Moleculer error with a stable `type`.
//!
//! # Ping before a query
//!
//! [`PgOptions::test_before_acquire`] (default true) has the pool ping an idle connection before a
//! query uses it, and [`PgOptions::test_after_idle`] (default 1 s) limits that to a connection
//! that was idle at least that long: the pool already tests a connection when a query gives it
//! back, so the ping of one used a moment ago only adds a round trip. Where a round trip takes
//! about 1 ms that doubled the queries per second. The price is that a query that finds a
//! connection used within the last second dead (the server restarted or failed over just then)
//! fails once with 503 `DB_UNAVAILABLE`; for 5 s after a failed ping or a call that could not
//! reach the database every idle connection is pinged again, so a restart fails a few queries,
//! not one per connection. Set `test_after_idle` to `None` to ping before every query (for a
//! service that must not lose a query to a restart), or `test_before_acquire` to false to never
//! ping.
//!
//! The threshold only works below `min(idle_timeout, max_lifetime)` (30 s with the defaults): the
//! upkeep of the pool puts every idle connection back that often, which restarts its idle time,
//! so a connection is never seen idle for longer. A threshold at or above that never pings, and a
//! connection the server closed fails its query. Use 1 to 5 s; for a higher one raise
//! `idle_timeout` above it, or use `None`. The pool logs a warning when it opens with a threshold
//! it cannot reach.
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
//! notice a lost database.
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
//! sqlx has no hook on a query run on [`Pg::pool`], so such a query is not timed.
//!
//! ```no_run
//! use std::time::Duration;
//! use moleculer_rs_core::{Context, Event, Service};
//! use moleculer_rs_sqlx::{Pg, PgOptions};
//!
//! let pg = Pg::new(PgOptions {
//!     // Look at the database every 5 s, so the events come while nobody calls the service.
//!     health_interval: Some(Duration::from_secs(5)),
//!     ..PgOptions::new("postgres://localhost/app")
//! });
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

pub use error::{DbResultExt, db_error};
pub use fast::{FastConn, FastPool};
pub use filter::{Filter, Param};
pub use pg::{Pg, PgOptions};
pub use sqlx;
pub use tx::{Tx, TxFuture};

//! Postgres through [sqlx](https://docs.rs/sqlx) for
//! [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Use it through the `moleculer-rs` crate (`sqlx` feature).
//!
//! - [`Pg`]: a pool that opens when the broker starts a service and closes when it stops.
//! - [`Tx`]: a transaction that runs hooks after a commit, such as a `ctx.emit`.
//! - [`Filter`]: a `WHERE` built at run time; its conditions are literals, its values are binds.
//! - [`db_error`]: a database error as a Moleculer error with a stable `type`.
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
mod filter;
mod pg;
mod tx;

pub use error::{DbResultExt, db_error};
pub use filter::{Filter, Param};
pub use pg::{Pg, PgOptions};
pub use sqlx;
pub use tx::{Tx, TxFuture};

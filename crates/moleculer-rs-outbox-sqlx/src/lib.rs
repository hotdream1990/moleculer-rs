//! A transactional outbox for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs) in
//! Postgres. A service writes a message in the same transaction as its data; a worker delivers
//! the message after the commit and retries it until it is delivered. Nothing is sent for a
//! transaction that rolls back, and nothing is lost when the process stops between the commit
//! and the delivery.
//!
//! It is a crate of its own: add `moleculer-rs-outbox-sqlx` next to `moleculer-rs` and
//! `use moleculer_rs_outbox_sqlx`.
//!
//! ```no_run
//! use moleculer_rs_core::{Service, json};
//! use moleculer_rs_outbox_sqlx::{Delivery, Outbox};
//! use moleculer_rs_sqlx::{Pg, PgOptions};
//!
//! # async fn demo() -> moleculer_rs_core::Result<()> {
//! let pg = Pg::new(PgOptions::new("postgres://localhost/app"));
//! let outbox = Outbox::new(pg.clone());
//!
//! // The worker: topic "mail" goes to a handler, every other topic is emitted as an event.
//! let worker = outbox
//!     .worker()
//!     .topic("mail", |message, _broker| async move {
//!         // send message.payload by SMTP...
//!         Ok(Delivery::sent())
//!     })
//!     .emit_events();
//! // The worker opens the database too; the service needs no other mixin for it.
//! let service = Service::new("outbox").mixin(worker.service());
//!
//! // In a handler: the message is stored with the data, or not at all.
//! let mut tx = pg.begin().await?;
//! // ... your INSERTs on `&mut *tx` ...
//! outbox.enqueue(&mut *tx, "order.placed", json!({ "id": 1 })).await?;
//! tx.commit().await?;
//! # let _ = service;
//! # Ok(())
//! # }
//! ```

mod columns;
mod delivery;
mod outbox;
mod requeue;
mod worker;

pub use columns::{Columns, IdType};
pub use delivery::{Clear, Delivery, Message};
pub use outbox::Outbox;
pub use requeue::Requeue;
pub use worker::Worker;

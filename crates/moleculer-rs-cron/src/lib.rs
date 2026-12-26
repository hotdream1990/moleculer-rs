//! Background jobs for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): run on an
//! interval or a cron schedule while a service is started, and stopped with it.
//!
//! It is a crate of its own: add `moleculer-rs-cron` next to `moleculer-rs`.
//!
//! ```no_run
//! use std::time::Duration;
//! use moleculer_rs_core::{Service, ServiceBroker};
//! use moleculer_rs_cron::{Cron, Job};
//!
//! # fn demo() -> moleculer_rs_core::Result<()> {
//! let cron = Cron::new()
//!     .job(Job::every("sweep", Duration::from_secs(30), |broker: ServiceBroker| async move {
//!         broker.call("files.sweep", moleculer_rs_core::json!({})).await.map(|_| ())
//!     }))
//!     // Every day at 07:00 UTC; five fields, or six with the seconds first.
//!     .job(Job::at("digest", "0 7 * * *", |_broker: ServiceBroker| async move { Ok(()) })?)
//!     // Every day at 08:00 in Viet Nam.
//!     .job(
//!         Job::at("report", "0 8 * * *", |_broker: ServiceBroker| async move { Ok(()) })?
//!             .time_zone("Asia/Ho_Chi_Minh")?,
//!     );
//! let service = Service::new("jobs").mixin(cron.service());
//! # let _ = service;
//! # Ok(())
//! # }
//! ```
//!
//! A job never overlaps itself: the next run waits for the one that is running. A run that fails
//! or panics is logged and the job goes on. When the broker stops, running jobs are let finish
//! (up to [`Cron::stop_timeout`]) and no new run starts, except one that a [`CronLock`] was being
//! asked for at that moment. A run that can be long takes a
//! [`Shutdown`] ([`Job::every_with_shutdown`], [`Job::at_with_shutdown`]) and ends early when the
//! service stops.
//!
//! The jobs start with the service that mixes them in, and a [`Job::run_on_start`] run waits for
//! the broker to have started. When jobs use a resource of another mixin, such as a database pool,
//! mix the cron in first, so that the resource starts before the jobs and stops after them:
//! `.mixin(cron.service()).mixin(pg.service())`.
//!
//! On several nodes, every node runs the job unless a [`CronLock`] says that another node took
//! this run.

mod job;
mod lock;
mod runner;
mod zone;

pub use job::{Handler, Job, Shutdown};
pub use lock::{CronLock, LockFuture};
pub use runner::Cron;

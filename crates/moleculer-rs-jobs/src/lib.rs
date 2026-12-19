//! Background jobs for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): an action
//! starts a job that runs longer than a request may, answers with its id, and the client asks for
//! the status of the id until the job is done.
//!
//! Use it through the `moleculer-rs` crate (`jobs` feature).
//!
//! ```no_run
//! use std::sync::Arc;
//! use moleculer_rs_core::{Service, ServiceBroker, json};
//! use moleculer_rs_jobs::{Jobs, Limits, MemoryJobStore, Start};
//!
//! # async fn demo(broker: ServiceBroker) -> moleculer_rs_core::Result<()> {
//! // The store decides who can read a job: a memory store only this node, a database all of them.
//! let jobs = Jobs::new(Arc::new(MemoryJobStore::new()));
//! let service = Service::new("transcripts").mixin(jobs.service());
//!
//! // In the action that starts it: one running job per user, four on the whole cluster.
//! let limits = Limits { per_owner: Some(1), per_kind: Some(4) };
//! match jobs.start(&broker, "transcribe", "user-7", limits, |_id| async move {
//!     // ... the long work ...
//!     Ok(json!({ "text": "hello" }))
//! }).await? {
//!     Start::Started(id) => println!("poll {id}"),
//!     Start::OwnerBusy => println!("this user has a job running"),
//!     Start::AtCapacity => println!("too many jobs, try later"),
//! }
//!
//! // In the action that answers the poll: only the owner can see the job.
//! let status = jobs.status("some-id", "user-7").await?.map(|job| job.status_json());
//! # let _ = (service, status);
//! # Ok(())
//! # }
//! ```
//!
//! A job runs on the node that started it. If that node stops while it runs, the job is marked
//! failed: gracefully, after the jobs in progress had [`Jobs::stop_timeout`] to finish; after a
//! crash, by the nodes that stay when they see it leave the cluster (the `$node.disconnected`
//! event, see [`Jobs::fail_jobs_of_lost_nodes`]) or, at the latest, when a node with the same id
//! starts again. With one node and a restart under another id nobody does it: the jobs stay
//! `running` until they expire, so give each node a fixed id. [`Jobs::on_orphans`] tells you
//! which jobs were lost, with the `meta` given to [`Jobs::start_with_meta`], for example to give
//! back what they used.

mod job;
mod jobs;
mod memory;
mod store;

pub use job::{Job, JobError, Status};
pub use jobs::{Jobs, Start};
pub use memory::MemoryJobStore;
pub use store::{Admission, JobFuture, JobStore, Limits, NewJob};

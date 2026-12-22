//! Tracked background tasks for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): an
//! action starts work that runs longer than a request may, answers with its id, and any node can
//! ask for the status, progress and result of the id, or cancel it.
//!
//! This is a task store, **not a queue**: the work is a future that runs at once on the node that
//! started it. Nothing waits for a free worker (a start over the [`Limits`] is refused), nothing
//! is retried, and a job whose node stops is not run again elsewhere. For queued, retried and
//! distributed work use a queue (`moleculer-bull` in the Node.js ecosystem).
//!
//! This is a crate of its own: add it next to `moleculer-rs` and `use moleculer_rs_jobs`.
//!
//! ```no_run
//! use std::sync::Arc;
//! use moleculer_rs_core::{Service, ServiceBroker, json};
//! use moleculer_rs_jobs::{Jobs, Limits, MemoryJobStore, NewJob, Start};
//!
//! # async fn demo(broker: ServiceBroker) -> moleculer_rs_core::Result<()> {
//! // The store decides who can read a job: a memory store only this node, a database all of them.
//! let jobs = Jobs::new(Arc::new(MemoryJobStore::new()));
//! let service = Service::new("reports").mixin(jobs.service());
//!
//! // In the action that starts it: one running report per user, four on the whole cluster.
//! let limits = Limits::new().per_owner(1).per_kind(4);
//! let report = NewJob::new("report").owner("user-7");
//! match jobs.start(&broker, report, limits, |job| async move {
//!     job.progress(json!({ "percent": 50 })).await?;
//!     tokio::select! {
//!         // Cancelled, or the node is stopping.
//!         _ = job.stopped() => Ok(json!(null)),
//!         // ... the long work ...
//!         rows = async { 42 } => Ok(json!({ "rows": rows })),
//!     }
//! }).await? {
//!     Start::Started(id) => println!("poll {id}"),
//!     Start::OwnerBusy => println!("this user has a job running"),
//!     Start::AtCapacity => println!("too many jobs, try later"),
//! }
//!
//! // In the action that answers the poll: only the owner can see the job.
//! let status = jobs.status("some-id", "user-7").await?.map(|job| job.status_json());
//! // For an administrator, or a job without an owner.
//! let any = jobs.get("some-id").await?;
//! jobs.cancel("some-id").await?;
//! # let _ = (service, status, any);
//! # Ok(())
//! # }
//! ```
//!
//! A running job stays in the store as long as its node renews its [`Jobs::lease`]; once it ends
//! it is kept for [`Jobs::ttl`]. A job runs on the node that started it. If that node stops while
//! it runs, the job is marked failed: gracefully, after the jobs in progress were told to stop and
//! had [`Jobs::stop_timeout`] to finish; after a crash, by the nodes that stay when they see it
//! leave the cluster (the `$node.disconnected` event, see [`Jobs::fail_jobs_of_lost_nodes`]) or
//! when a node with the same id starts again. With one node and a restart under another id nobody
//! does it: the job is gone when its lease runs out and is never reported, so give each node a
//! fixed id. [`Jobs::on_orphans`] tells you which jobs were lost, with their [`NewJob::meta`], for
//! example to give back what they used.

mod context;
mod job;
mod jobs;
mod memory;
mod service;
mod store;

pub use context::{JobContext, StopReason};
pub use job::{Job, JobError, Status};
pub use jobs::{Jobs, Start};
pub use memory::MemoryJobStore;
pub use store::{Admission, JobFuture, JobStore, Limits, NewJob};

use std::{future::Future, pin::Pin, time::Duration};

use moleculer_rs_core::{Result, Value};

use crate::job::{Job, JobError, Status};

/// The future of a [`JobStore`] call.
pub type JobFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// A job to start: its kind, and optionally an owner and data of the app.
///
/// [`Jobs::start`](crate::Jobs::start) sets `id`, `node_id` and `lease` itself, whatever they
/// were; their setters are for code that calls a [`JobStore`] directly.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NewJob {
    /// Its id.
    pub id: String,
    /// Its kind.
    pub kind: String,
    /// Its owner, if it has one.
    pub owner: Option<String>,
    /// The node that runs it.
    pub node_id: String,
    /// Data of the app, kept with the job; `null` when there is none.
    pub meta: Value,
    /// How long the job is there while running, unless [`JobStore::heartbeat`] renews it.
    pub lease: Duration,
}

impl NewJob {
    /// A job of `kind`, with no owner and no meta.
    pub fn new(kind: impl Into<String>) -> Self {
        Self {
            id: String::new(),
            kind: kind.into(),
            owner: None,
            node_id: String::new(),
            meta: Value::Null,
            lease: Duration::from_secs(60),
        }
    }

    /// Who the job belongs to.
    #[must_use]
    pub fn owner(mut self, owner: impl Into<String>) -> Self {
        self.owner = Some(owner.into());
        self
    }

    /// Data kept with the job: [`Jobs::on_orphans`](crate::Jobs::on_orphans) gets it back, so the
    /// app knows what to give back (a quota, a reserved place) for a job that was lost.
    #[must_use]
    pub fn meta(mut self, meta: Value) -> Self {
        self.meta = meta;
        self
    }

    /// The id of the job.
    #[must_use]
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = id.into();
        self
    }

    /// The node that runs the job.
    #[must_use]
    pub fn node_id(mut self, node_id: impl Into<String>) -> Self {
        self.node_id = node_id.into();
        self
    }

    /// The lease of the running job.
    #[must_use]
    pub fn lease(mut self, lease: Duration) -> Self {
        self.lease = lease;
        self
    }
}

/// How many jobs of a kind may run at once. A limit that is `None` is not checked.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Limits {
    /// Running jobs of this kind of one owner. Not checked for a job without an owner.
    pub per_owner: Option<usize>,
    /// Running jobs of this kind, whoever owns them, on all nodes that share the store.
    pub per_kind: Option<usize>,
}

impl Limits {
    /// No limits.
    pub const fn new() -> Self {
        Self {
            per_owner: None,
            per_kind: None,
        }
    }

    /// At most `max` running jobs of the kind for one owner.
    #[must_use]
    pub const fn per_owner(mut self, max: usize) -> Self {
        self.per_owner = Some(max);
        self
    }

    /// At most `max` running jobs of the kind in all.
    #[must_use]
    pub const fn per_kind(mut self, max: usize) -> Self {
        self.per_kind = Some(max);
        self
    }
}

/// What [`JobStore::create`] decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    /// The job is recorded, running.
    Created,
    /// The owner is at [`Limits::per_owner`].
    OwnerBusy,
    /// The kind is at [`Limits::per_kind`].
    AtCapacity,
}

/// Where jobs are kept. A store that all nodes share is what lets a node answer for a job that
/// another node runs.
///
/// Every job has an expiry. A running job expires [`NewJob::lease`] after it was created or last
/// renewed by [`heartbeat`](Self::heartbeat); a job that ended expires `ttl` after its end. A job
/// that has expired is not there: not found, not counted. Keep an expired job that is still
/// `running` for a day before deleting it, so [`fail_node`](Self::fail_node) can still report it.
pub trait JobStore: Send + Sync {
    /// Called when the service starts, before any job: a database creates its table here.
    /// Default: nothing.
    fn init(&self) -> JobFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    /// Records a running job when the limits allow it, atomically: two nodes cannot both take the
    /// last place.
    fn create<'a>(&'a self, job: &'a NewJob, limits: Limits) -> JobFuture<'a, Admission>;

    /// How many jobs of `kind` are running, of `owner` only when it is given. Nothing is created.
    fn count_running<'a>(&'a self, kind: &'a str, owner: Option<&'a str>) -> JobFuture<'a, usize>;

    /// The job, if there is one.
    fn get<'a>(&'a self, id: &'a str) -> JobFuture<'a, Option<Job>>;

    /// Renews the lease of a running job. `false` when the job is not running any more.
    fn heartbeat<'a>(&'a self, id: &'a str, lease: Duration) -> JobFuture<'a, bool>;

    /// Sets the progress of a running job. A job that is not running is left as it is.
    fn progress<'a>(&'a self, id: &'a str, progress: Value) -> JobFuture<'a, ()>;

    /// Marks a running job done with its result. A job that is not running is left as it is.
    fn finish<'a>(&'a self, id: &'a str, result: Value, ttl: Duration) -> JobFuture<'a, ()>;

    /// Marks a running job failed. A job that is not running is left as it is.
    fn fail<'a>(&'a self, id: &'a str, error: JobError, ttl: Duration) -> JobFuture<'a, ()>;

    /// Marks a running job cancelled. `false` when there is no such running job.
    fn cancel<'a>(&'a self, id: &'a str, ttl: Duration) -> JobFuture<'a, bool>;

    /// Marks those of the jobs `ids` that are still running failed with `error`, and returns them
    /// as they are after the change. The service calls it when it stops, for the jobs it did not
    /// see end. Default: [`get`](Self::get) and [`fail`](Self::fail) one by one.
    fn fail_jobs<'a>(
        &'a self,
        ids: &'a [String],
        error: JobError,
        ttl: Duration,
    ) -> JobFuture<'a, Vec<Job>> {
        Box::pin(async move {
            let mut failed = Vec::new();
            for id in ids {
                if self
                    .get(id)
                    .await?
                    .is_some_and(|job| job.status == Status::Running)
                {
                    self.fail(id, error.clone(), ttl).await?;
                    failed.extend(self.get(id).await?);
                }
            }
            Ok(failed)
        })
    }

    /// [`fail_node`](Self::fail_node) but for the jobs in `keep`, which this process is running:
    /// two services of one node may share a table, and the one that starts must not fail the
    /// jobs of the other. Default: `fail_node`, which keeps none.
    fn fail_node_except<'a>(
        &'a self,
        node_id: &'a str,
        keep: &'a [String],
        error: JobError,
        ttl: Duration,
    ) -> JobFuture<'a, Vec<Job>> {
        let _ = keep;
        self.fail_node(node_id, error, ttl)
    }

    /// Marks every job still running on `node_id` failed with `error`, also one whose lease ran
    /// out, and returns them as they are after the change.
    fn fail_node<'a>(
        &'a self,
        node_id: &'a str,
        error: JobError,
        ttl: Duration,
    ) -> JobFuture<'a, Vec<Job>>;
}

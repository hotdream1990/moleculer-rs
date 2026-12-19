use std::{future::Future, pin::Pin, time::Duration};

use moleculer_rs_core::{Result, Value};

use crate::job::{Job, JobError};

/// The future of a [`JobStore`] call.
pub type JobFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// A job to record.
#[derive(Debug, Clone)]
pub struct NewJob {
    /// Its id.
    pub id: String,
    /// Its kind.
    pub kind: String,
    /// Its owner.
    pub owner: String,
    /// The node that runs it.
    pub node_id: String,
    /// Data of the app, kept with the job; `null` when there is none.
    pub meta: Value,
    /// How long the job, running or finished, is kept before it expires.
    pub ttl: Duration,
}

/// How many jobs of a kind may run at once. A limit that is `None` is not checked.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Limits {
    /// Running jobs of this kind of one owner.
    pub per_owner: Option<usize>,
    /// Running jobs of this kind, whoever owns them, on all nodes that share the store.
    pub per_kind: Option<usize>,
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
/// another node runs. A job that has expired is not there: not found, not counted.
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

    /// Marks a running job done with its result. A job that is not running is left as it is.
    fn finish<'a>(&'a self, id: &'a str, result: Value) -> JobFuture<'a, ()>;

    /// Marks a running job failed. A job that is not running is left as it is.
    fn fail<'a>(&'a self, id: &'a str, error: JobError) -> JobFuture<'a, ()>;

    /// Marks every job still running on `node_id` failed with `error` and returns them, as they
    /// are after the change.
    fn fail_node<'a>(&'a self, node_id: &'a str, error: JobError) -> JobFuture<'a, Vec<Job>>;
}

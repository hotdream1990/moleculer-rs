use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use moleculer_rs_core::{BoxFuture, Result, ServiceBroker, Value};
use tokio::{sync::watch, task::JoinHandle, time::Instant};

use crate::{
    context::{JobContext, StopReason},
    job::{Job, JobError},
    store::{Admission, JobStore, Limits, NewJob},
};

type OrphanHook = Arc<dyn Fn(Vec<Job>) -> BoxFuture<()> + Send + Sync>;

/// How long the end of a job is tried to be written while the store fails.
const RECORD_FOR: Duration = Duration::from_secs(10 * 60);

/// The ids of the jobs this process is running, of every [`Jobs`].
static LIVE: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);

pub(crate) fn live() -> Vec<String> {
    live_set().iter().cloned().collect()
}

fn live_set() -> MutexGuard<'static, HashSet<String>> {
    LIVE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What [`Jobs::start`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Start {
    /// The job runs; this is its id.
    Started(String),
    /// The owner is at [`Limits::per_owner`]; nothing started.
    OwnerBusy,
    /// The kind is at [`Limits::per_kind`]; nothing started.
    AtCapacity,
}

pub(crate) struct Inner {
    pub(crate) store: Arc<dyn JobStore>,
    pub(crate) ttl: Duration,
    lease: Duration,
    pub(crate) stop_timeout: Duration,
    orphans: Option<OrphanHook>,
    pub(crate) fail_lost_nodes: bool,
    local: Mutex<Local>,
}

/// The jobs running in this process.
#[derive(Default)]
pub(crate) struct Local {
    /// The stop signal of each.
    pub(crate) jobs: HashMap<String, watch::Sender<Option<StopReason>>>,
    /// The broker is stopping: a job that starts now is told at once.
    pub(crate) stopping: bool,
}

/// Starts jobs and answers for them. Cheap to clone; clones share what is running here.
#[derive(Clone)]
pub struct Jobs {
    pub(crate) inner: Arc<Inner>,
}

impl std::fmt::Debug for Jobs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Jobs")
            .field("ttl", &self.inner.ttl)
            .field("stop_timeout", &self.inner.stop_timeout)
            .finish_non_exhaustive()
    }
}

/// Lists a job as running here until it is dropped.
struct Running(Arc<Inner>, String);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.local().jobs.remove(&self.1);
        live_set().remove(&self.1);
    }
}

impl Jobs {
    /// Jobs kept in `store`. A running job stays as long as it runs; one that ended is kept
    /// 30 minutes.
    pub fn new(store: Arc<dyn JobStore>) -> Self {
        Self {
            inner: Arc::new(Inner {
                store,
                ttl: Duration::from_secs(30 * 60),
                lease: Duration::from_secs(60),
                stop_timeout: Duration::from_secs(30),
                orphans: None,
                fail_lost_nodes: true,
                local: Mutex::default(),
            }),
        }
    }

    fn edit(mut self, edit: impl FnOnce(&mut Inner)) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("set the options before cloning Jobs");
        edit(inner);
        self
    }

    /// How long a job that is done, failed or cancelled is kept, from its end. Default
    /// 30 minutes.
    #[must_use]
    pub fn ttl(self, ttl: Duration) -> Self {
        self.edit(|inner| inner.ttl = ttl)
    }

    /// How long a running job stays in the store without a heartbeat from its node. The node
    /// renews it three times in this time, so it is also about how late a job hears of a
    /// cancellation made on another node (a third of it). A job of a node that died stops being
    /// found and counted after it. Default 60 s.
    #[must_use]
    pub fn lease(self, lease: Duration) -> Self {
        self.edit(|inner| inner.lease = lease)
    }

    /// How long stopping the broker waits for the jobs running here. Default 30 s.
    #[must_use]
    pub fn stop_timeout(self, timeout: Duration) -> Self {
        self.edit(|inner| inner.stop_timeout = timeout)
    }

    /// Whether the jobs of a node that leaves the cluster are marked failed (`JOB_NODE_STOPPED`) by
    /// the nodes that stay, from the `$node.disconnected` event. Default `true`: without it a job
    /// of a node that is gone for good stays `running` until its [`lease`](Self::lease) runs out,
    /// and holds its place in the limits until then. A node that only lost the network for a moment has its jobs marked failed too, and
    /// the result of one that then finishes is dropped; set `false` to leave that to the ttl.
    ///
    /// Only the nodes that stay do it, when they see the other leave. A cluster of one node has
    /// nobody to see it: after a restart under another node id, the jobs of the old id stay
    /// `running` until their lease runs out, so give each node a fixed id (`node_id(..)`, or the `NODEID`
    /// of your deployment), and the restart fails them when it starts. Nothing looks at the jobs
    /// of other ids when a node starts: with several nodes starting together that would fail the
    /// jobs of nodes that are alive.
    #[must_use]
    pub fn fail_jobs_of_lost_nodes(self, fail: bool) -> Self {
        self.edit(|inner| inner.fail_lost_nodes = fail)
    }

    /// Called with the jobs that are now marked failed because their node is gone: the ones of this
    /// node that a previous run left `running`, the ones of a node that left the cluster (see
    /// [`fail_jobs_of_lost_nodes`](Self::fail_jobs_of_lost_nodes)), and the ones that did not
    /// finish within [`stop_timeout`](Self::stop_timeout) when the node stops. Each job comes
    /// back with the `meta` it was started with. A job whose node died is reported for up to a day
    /// after its lease ran out.
    #[must_use]
    pub fn on_orphans<F, Fut>(self, hook: F) -> Self
    where
        F: Fn(Vec<Job>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.edit(|inner| inner.orphans = Some(Arc::new(move |jobs| Box::pin(hook(jobs)))))
    }

    /// Starts `work` as a job on this node, if the limits allow. The work gets a
    /// [`JobContext`]; what it returns is the result of the job, an error makes the job fail with
    /// its `kind` as the code, a panic makes it fail with `JOB_PANIC`.
    ///
    /// The end of the job is written again while the store fails, for up to 10 minutes. A result
    /// the store refuses, or cannot take in that time, makes the job fail with
    /// `JOB_RESULT_NOT_STORED`.
    ///
    /// The task is never aborted: after a cancellation or a shutdown signal, work that goes on
    /// runs to its end, and what it returns for a job no longer running is dropped.
    pub async fn start<F, Fut>(
        &self,
        broker: &ServiceBroker,
        job: NewJob,
        limits: Limits,
        work: F,
    ) -> Result<Start>
    where
        F: FnOnce(JobContext) -> Fut,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        let id = format!("{:032x}", fastrand::u128(..));
        let new = job
            .id(id.clone())
            .node_id(broker.node_id())
            .lease(self.inner.lease);
        // Listed before the store has it, so no cleanup of this process takes it for a lost one.
        live_set().insert(id.clone());
        let running = Running(self.inner.clone(), id.clone());
        match self.inner.store.create(&new, limits).await? {
            Admission::OwnerBusy => return Ok(Start::OwnerBusy),
            Admission::AtCapacity => return Ok(Start::AtCapacity),
            Admission::Created => {}
        }
        let (signal, stop) = watch::channel(None);
        {
            let mut local = self.inner.local();
            if local.stopping {
                signal.send_replace(Some(StopReason::Shutdown));
            }
            local.jobs.insert(id.clone(), signal);
        }
        let context = JobContext {
            id: id.clone(),
            store: self.inner.store.clone(),
            stop,
        };
        let task = tokio::spawn(work(context));
        tokio::spawn(self.inner.clone().supervise(running, task));
        Ok(Start::Started(id))
    }

    /// How many jobs of `kind` are running on all nodes that share the store, of `owner` only when
    /// it is given. Nothing is started. The answer is of this moment: [`start`](Self::start)
    /// checks again, atomically.
    pub async fn running_count(&self, kind: &str, owner: Option<&str>) -> Result<usize> {
        self.inner.store.count_running(kind, owner).await
    }

    /// What [`start`](Self::start) would do now for a job of `kind` and `owner` with `limits`,
    /// without starting anything: [`Admission::Created`] means there is room. Use it to refuse a
    /// request before the work of reading its body, and still handle what `start` answers: another
    /// request may have taken the place in between.
    pub async fn peek(&self, kind: &str, owner: Option<&str>, limits: Limits) -> Result<Admission> {
        if let (Some(max), Some(owner)) = (limits.per_owner, owner)
            && self.running_count(kind, Some(owner)).await? >= max
        {
            return Ok(Admission::OwnerBusy);
        }
        if let Some(max) = limits.per_kind
            && self.running_count(kind, None).await? >= max
        {
            return Ok(Admission::AtCapacity);
        }
        Ok(Admission::Created)
    }

    /// The job `id`, whoever owns it: for administration and for jobs without an owner. To answer
    /// a user, use [`status`](Self::status).
    pub async fn get(&self, id: &str) -> Result<Option<Job>> {
        self.inner.store.get(id).await
    }

    /// The job `id`, if it is there and belongs to `owner`: whoever asks for the id of a job of
    /// someone else gets the same answer as for an id that does not exist.
    pub async fn status(&self, id: &str, owner: &str) -> Result<Option<Job>> {
        Ok(self
            .get(id)
            .await?
            .filter(|job| job.owner.as_deref() == Some(owner)))
    }

    /// Cancels a running job, whoever owns it: it is [`Status::Cancelled`] at once and no longer
    /// counts against the limits. Its work is told with [`StopReason::Cancelled`] (at once on the
    /// node that runs it, at its next heartbeat on another, see [`lease`](Self::lease)) and has
    /// to stop by itself. `false` when there is no running job `id`.
    ///
    /// [`Status::Cancelled`]: crate::Status::Cancelled
    pub async fn cancel(&self, id: &str) -> Result<bool> {
        let cancelled = self.inner.store.cancel(id, self.inner.ttl).await?;
        if cancelled {
            self.inner.signal_cancelled(id);
        }
        Ok(cancelled)
    }

    /// Like [`cancel`](Self::cancel), for a job of `owner` only.
    pub async fn cancel_owned(&self, id: &str, owner: &str) -> Result<bool> {
        match self.status(id, owner).await? {
            Some(_) => self.cancel(id).await,
            None => Ok(false),
        }
    }
}

impl Inner {
    pub(crate) fn local(&self) -> MutexGuard<'_, Local> {
        self.local.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn signal_cancelled(&self, id: &str) {
        if let Some(signal) = self.local().jobs.get(id) {
            signal.send_replace(Some(StopReason::Cancelled));
        }
    }

    /// Tells the jobs running here that the broker is stopping.
    pub(crate) fn shut_down(&self) {
        let mut local = self.local();
        local.stopping = true;
        for signal in local.jobs.values() {
            signal.send_if_modified(|reason| {
                let first = reason.is_none();
                reason.get_or_insert(StopReason::Shutdown);
                first
            });
        }
    }

    /// Renews the lease of the job while its task runs, then records how it ended.
    async fn supervise(self: Arc<Self>, running: Running, mut task: JoinHandle<Result<Value>>) {
        let id = &running.1;
        let every = (self.lease / 3).max(Duration::from_millis(1));
        let mut beat = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        beat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let outcome = loop {
            tokio::select! {
                outcome = &mut task => break outcome,
                _ = beat.tick() => match self.store.heartbeat(id, self.lease).await {
                    Ok(true) => {}
                    // Cancelled, or failed by another node.
                    Ok(false) => self.signal_cancelled(id),
                    Err(err) => tracing::warn!("cannot renew the lease of job {id}: {err}"),
                },
            }
        };
        let end = match outcome {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(err)) => Err(JobError {
                // A database takes no NUL character in text.
                code: err.kind.replace('\0', ""),
                message: err.message.replace('\0', ""),
            }),
            Err(err) => {
                tracing::error!("job {id} panicked: {err}");
                Err(JobError {
                    code: "JOB_PANIC".into(),
                    message: "The job stopped because of an internal error".into(),
                })
            }
        };
        self.record(id, end, every).await;
    }

    /// Writes how the job ended, again with a growing wait while the store fails, renewing the
    /// lease meanwhile.
    async fn record(
        &self,
        id: &str,
        mut end: std::result::Result<Value, JobError>,
        every: Duration,
    ) {
        let give_up = Instant::now() + RECORD_FOR;
        let longest = every.min(Duration::from_secs(30));
        let mut wait = longest.min(Duration::from_millis(500));
        loop {
            let recorded = match &end {
                Ok(result) => self.store.finish(id, result.clone(), self.ttl).await,
                Err(error) => self.store.fail(id, error.clone(), self.ttl).await,
            };
            let Err(err) = recorded else { return };
            // A client error is about what is written: writing it again cannot help.
            let refused = !err.retryable && (400..500).contains(&err.code);
            if refused || Instant::now() >= give_up {
                tracing::error!("cannot record the end of job {id}: {err}");
                if end.is_err() {
                    return;
                }
                end = Err(JobError {
                    code: "JOB_RESULT_NOT_STORED".into(),
                    message: "The job finished but its result could not be stored".into(),
                });
                continue;
            }
            tracing::warn!("cannot record the end of job {id}, will try again: {err}");
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(longest);
            // No longer running: cancelled, failed elsewhere, or written after all.
            if matches!(self.store.heartbeat(id, self.lease).await, Ok(false)) {
                return;
            }
        }
    }

    pub(crate) async fn report(&self, lost: Vec<Job>) {
        if lost.is_empty() {
            return;
        }
        tracing::warn!("{} job(s) were lost with their node", lost.len());
        if let Some(hook) = &self.orphans {
            hook(lost).await;
        }
    }
}

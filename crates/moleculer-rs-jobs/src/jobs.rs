use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use moleculer_rs_core::{BoxFuture, Context, Event, Result, Service, ServiceBroker, Value};

use crate::{
    job::{Job, JobError},
    store::{Admission, JobStore, Limits, NewJob},
};

type OrphanHook = Arc<dyn Fn(Vec<Job>) -> BoxFuture<()> + Send + Sync>;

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

struct Inner {
    store: Arc<dyn JobStore>,
    ttl: Duration,
    stop_timeout: Duration,
    orphans: Option<OrphanHook>,
    fail_lost_nodes: bool,
    running: AtomicUsize,
}

/// Starts jobs and answers for them. Cheap to clone; clones share what is running here.
#[derive(Clone)]
pub struct Jobs {
    inner: Arc<Inner>,
}

/// Counts a job as running here until it is dropped.
struct Running(Arc<Inner>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Jobs {
    /// Jobs kept in `store`. A job, running or finished, is kept 30 minutes.
    pub fn new(store: Arc<dyn JobStore>) -> Self {
        Self {
            inner: Arc::new(Inner {
                store,
                ttl: Duration::from_secs(30 * 60),
                stop_timeout: Duration::from_secs(30),
                orphans: None,
                fail_lost_nodes: true,
                running: AtomicUsize::new(0),
            }),
        }
    }

    fn edit(mut self, edit: impl FnOnce(&mut Inner)) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("set the options before cloning Jobs");
        edit(inner);
        self
    }

    /// How long a job is kept, from its start. Default 30 minutes.
    #[must_use]
    pub fn ttl(self, ttl: Duration) -> Self {
        self.edit(|inner| inner.ttl = ttl)
    }

    /// How long stopping the broker waits for the jobs running here. Default 30 s.
    #[must_use]
    pub fn stop_timeout(self, timeout: Duration) -> Self {
        self.edit(|inner| inner.stop_timeout = timeout)
    }

    /// Whether the jobs of a node that leaves the cluster are marked failed (`JOB_NODE_STOPPED`) by
    /// the nodes that stay, from the `$node.disconnected` event. Default `true`: without it a job
    /// of a node that is gone for good stays `running` until it expires and holds its place in the
    /// limits. A node that only lost the network for a moment has its jobs marked failed too, and
    /// the result of one that then finishes is dropped; set `false` to leave that to the ttl.
    ///
    /// Only the nodes that stay do it, when they see the other leave. A cluster of one node has
    /// nobody to see it: after a restart under another node id, the jobs of the old id stay
    /// `running` until they expire, so give each node a fixed id (`node_id(..)`, or the `NODEID`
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
    /// back with the `meta` it was started with.
    #[must_use]
    pub fn on_orphans<F, Fut>(self, hook: F) -> Self
    where
        F: Fn(Vec<Job>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.edit(|inner| inner.orphans = Some(Arc::new(move |jobs| Box::pin(hook(jobs)))))
    }

    /// Starts `work` as a job of `owner`, on this node, if the limits allow. The work gets the id
    /// of the job; what it returns is the result of the job, an error makes the job fail with its
    /// `kind` as the code, a panic makes it fail with `JOB_PANIC`.
    pub async fn start<F, Fut>(
        &self,
        broker: &ServiceBroker,
        kind: &str,
        owner: &str,
        limits: Limits,
        work: F,
    ) -> Result<Start>
    where
        F: FnOnce(String) -> Fut,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        self.start_with_meta(broker, kind, owner, Value::Null, limits, work)
            .await
    }

    /// Like [`start`](Self::start), and `meta` is kept with the job: [`on_orphans`](Self::on_orphans)
    /// gets it back, so the app knows what to give back (a quota, a reserved place) for a job that
    /// was lost.
    pub async fn start_with_meta<F, Fut>(
        &self,
        broker: &ServiceBroker,
        kind: &str,
        owner: &str,
        meta: Value,
        limits: Limits,
        work: F,
    ) -> Result<Start>
    where
        F: FnOnce(String) -> Fut,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        let id = format!("{:032x}", fastrand::u128(..));
        let new = NewJob {
            id: id.clone(),
            kind: kind.to_owned(),
            owner: owner.to_owned(),
            node_id: broker.node_id().to_owned(),
            meta,
            ttl: self.inner.ttl,
        };
        match self.inner.store.create(&new, limits).await? {
            Admission::OwnerBusy => return Ok(Start::OwnerBusy),
            Admission::AtCapacity => return Ok(Start::AtCapacity),
            Admission::Created => {}
        }
        self.inner.running.fetch_add(1, Ordering::AcqRel);
        let running = Running(self.inner.clone());
        let task = tokio::spawn(work(id.clone()));
        let store = self.inner.store.clone();
        let done = id.clone();
        tokio::spawn(async move {
            let _running = running;
            let recorded = match task.await {
                Ok(Ok(result)) => store.finish(&done, result).await,
                Ok(Err(err)) => {
                    store
                        .fail(
                            &done,
                            JobError {
                                code: err.kind.clone(),
                                message: err.message.clone(),
                            },
                        )
                        .await
                }
                Err(err) => {
                    let error = JobError {
                        code: "JOB_PANIC".into(),
                        message: "The job stopped because of an internal error".into(),
                    };
                    tracing::error!("job {done} panicked: {err}");
                    store.fail(&done, error).await
                }
            };
            if let Err(err) = recorded {
                tracing::error!("cannot record the end of job {done}: {err}");
            }
        });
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
    pub async fn peek(&self, kind: &str, owner: &str, limits: Limits) -> Result<Admission> {
        if let Some(max) = limits.per_owner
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

    /// The job `id`, if it is there and belongs to `owner`: whoever asks for the id of a job of
    /// someone else gets the same answer as for an id that does not exist.
    pub async fn status(&self, id: &str, owner: &str) -> Result<Option<Job>> {
        Ok(self
            .inner
            .store
            .get(id)
            .await?
            .filter(|job| job.owner == owner))
    }

    /// A mixin that prepares the store when the broker starts (a database creates its table if it
    /// is missing), cleans up after a previous run (jobs left `running` by this node id are marked
    /// failed, see [`on_orphans`](Self::on_orphans)) and waits for the
    /// jobs running here when it stops. When the store is a database, add the mixin of the
    /// database after this one: the mixin added last starts first and stops last, so the pool is
    /// open while the jobs run.
    pub fn service(&self) -> Service {
        let (start, stop, lost) = (self.inner.clone(), self.inner.clone(), self.inner.clone());
        let service = Service::new("$jobs")
            .on_started(move |broker| {
                let inner = start.clone();
                async move {
                    let error = JobError {
                        code: "JOB_NODE_STOPPED".into(),
                        message: "The job was lost when the server restarted".into(),
                    };
                    inner.store.init().await?;
                    let lost = inner.store.fail_node(broker.node_id(), error).await?;
                    inner.report(lost).await;
                    Ok(())
                }
            })
            .on_stopped(move |broker| {
                let inner = stop.clone();
                async move {
                    let deadline = tokio::time::Instant::now() + inner.stop_timeout;
                    while inner.running.load(Ordering::Acquire) > 0
                        && tokio::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    let error = JobError {
                        code: "JOB_NODE_STOPPED".into(),
                        message: "The job was lost when the server stopped".into(),
                    };
                    let lost = inner.store.fail_node(broker.node_id(), error).await?;
                    inner.report(lost).await;
                    Ok(())
                }
            });
        if !self.inner.fail_lost_nodes {
            return service;
        }
        service.event(Event::new("$node.disconnected", move |ctx: Context| {
            let inner = lost.clone();
            async move {
                let node = ctx.params["node"]["id"].as_str().unwrap_or_default();
                if node.is_empty() || node == ctx.broker.node_id() {
                    return Ok(());
                }
                let error = JobError {
                    code: "JOB_NODE_STOPPED".into(),
                    message: "The job was lost when the server stopped".into(),
                };
                match inner.store.fail_node(node, error).await {
                    Ok(jobs) => inner.report(jobs).await,
                    Err(err) => tracing::error!("cannot fail the jobs of node {node}: {err}"),
                }
                Ok(())
            }
        }))
    }
}

impl Inner {
    async fn report(&self, lost: Vec<Job>) {
        if lost.is_empty() {
            return;
        }
        tracing::warn!("{} job(s) were lost with their node", lost.len());
        if let Some(hook) = &self.orphans {
            hook(lost).await;
        }
    }
}

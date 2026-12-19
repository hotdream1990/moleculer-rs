use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use moleculer_rs_core::{BoxFuture, Result, Service, ServiceBroker, Value};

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

    /// Called with the jobs of this node that a previous run left `running` and that are now marked
    /// failed, and with those that did not finish within [`stop_timeout`](Self::stop_timeout) when
    /// the node stops.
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
        let id = format!("{:032x}", fastrand::u128(..));
        let new = NewJob {
            id: id.clone(),
            kind: kind.to_owned(),
            owner: owner.to_owned(),
            node_id: broker.node_id().to_owned(),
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
        let (start, stop) = (self.inner.clone(), self.inner.clone());
        Service::new("$jobs")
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
            })
    }
}

impl Inner {
    async fn report(&self, lost: Vec<Job>) {
        if lost.is_empty() {
            return;
        }
        tracing::warn!("{} job(s) of this node were lost", lost.len());
        if let Some(hook) = &self.orphans {
            hook(lost).await;
        }
    }
}

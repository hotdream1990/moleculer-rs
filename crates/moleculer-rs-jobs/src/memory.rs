use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use moleculer_rs_core::Value;

use crate::{
    job::{Job, JobError, Status},
    store::{Admission, JobFuture, JobStore, Limits, NewJob},
};

/// How long a running job whose lease ran out is kept, for `fail_node` to report it.
const ORPHAN_KEEP: Duration = Duration::from_secs(24 * 60 * 60);

struct Entry {
    job: Job,
    expires: Instant,
}

/// Jobs in the memory of this process: only this node can read them, and they are gone when it
/// stops. Right for one node and for tests.
#[derive(Default)]
pub struct MemoryJobStore {
    jobs: Mutex<HashMap<String, Entry>>,
}

impl std::fmt::Debug for MemoryJobStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryJobStore").finish_non_exhaustive()
    }
}

impl MemoryJobStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Entry>> {
        self.jobs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Marks failed the running jobs that are still kept and that `matches`.
    fn fail_where(
        &self,
        error: &JobError,
        ttl: Duration,
        matches: impl Fn(&Job) -> bool,
    ) -> Vec<Job> {
        let now = Instant::now();
        let mut failed = Vec::new();
        for entry in self.lock().values_mut() {
            if now < entry.expires + ORPHAN_KEEP
                && entry.job.status == Status::Running
                && matches(&entry.job)
            {
                entry.job.status = Status::Failed;
                entry.job.error = Some(error.clone());
                entry.expires = now + ttl;
                failed.push(entry.job.clone());
            }
        }
        failed
    }

    /// Applies `change` to the job `id` if it is running; `false` when it is not.
    fn change_running(&self, id: &str, change: impl FnOnce(&mut Entry)) -> bool {
        let mut jobs = self.lock();
        let entry = jobs.get_mut(id).filter(|e| e.job.status == Status::Running);
        entry.map(change).is_some()
    }
}

impl JobStore for MemoryJobStore {
    fn create<'a>(&'a self, job: &'a NewJob, limits: Limits) -> JobFuture<'a, Admission> {
        Box::pin(async move {
            let now = Instant::now();
            let mut jobs = self.lock();
            jobs.retain(|_, entry| {
                let keep = match entry.job.status {
                    Status::Running => ORPHAN_KEEP,
                    _ => Duration::ZERO,
                };
                now < entry.expires + keep
            });
            let running = |entry: &&Entry| {
                entry.expires > now
                    && entry.job.status == Status::Running
                    && entry.job.kind == job.kind
            };
            let of_kind = jobs.values().filter(running).count();
            let of_owner = job.owner.as_ref().map(|owner| {
                jobs.values()
                    .filter(running)
                    .filter(|e| e.job.owner.as_ref() == Some(owner))
                    .count()
            });
            if of_owner.is_some_and(|n| limits.per_owner.is_some_and(|max| n >= max)) {
                return Ok(Admission::OwnerBusy);
            }
            if limits.per_kind.is_some_and(|max| of_kind >= max) {
                return Ok(Admission::AtCapacity);
            }
            let mut new = Job::new(&job.id, &job.kind, &job.node_id);
            new.owner.clone_from(&job.owner);
            new.meta = job.meta.clone();
            jobs.insert(
                job.id.clone(),
                Entry {
                    job: new,
                    expires: now + job.lease,
                },
            );
            Ok(Admission::Created)
        })
    }

    fn count_running<'a>(&'a self, kind: &'a str, owner: Option<&'a str>) -> JobFuture<'a, usize> {
        Box::pin(async move {
            let now = Instant::now();
            Ok(self
                .lock()
                .values()
                .filter(|e| e.expires > now && e.job.status == Status::Running)
                .filter(|e| {
                    e.job.kind == kind && owner.is_none_or(|o| e.job.owner.as_deref() == Some(o))
                })
                .count())
        })
    }

    fn get<'a>(&'a self, id: &'a str) -> JobFuture<'a, Option<Job>> {
        Box::pin(async move {
            let now = Instant::now();
            Ok(self
                .lock()
                .get(id)
                .filter(|e| e.expires > now)
                .map(|e| e.job.clone()))
        })
    }

    fn heartbeat<'a>(&'a self, id: &'a str, lease: Duration) -> JobFuture<'a, bool> {
        Box::pin(async move {
            Ok(self.change_running(id, |entry| entry.expires = Instant::now() + lease))
        })
    }

    fn progress<'a>(&'a self, id: &'a str, progress: Value) -> JobFuture<'a, ()> {
        Box::pin(async move {
            self.change_running(id, |entry| entry.job.progress = Some(progress));
            Ok(())
        })
    }

    fn finish<'a>(&'a self, id: &'a str, result: Value, ttl: Duration) -> JobFuture<'a, ()> {
        Box::pin(async move {
            self.change_running(id, |entry| {
                entry.job.status = Status::Done;
                entry.job.result = Some(result);
                entry.expires = Instant::now() + ttl;
            });
            Ok(())
        })
    }

    fn fail<'a>(&'a self, id: &'a str, error: JobError, ttl: Duration) -> JobFuture<'a, ()> {
        Box::pin(async move {
            self.change_running(id, |entry| {
                entry.job.status = Status::Failed;
                entry.job.error = Some(error);
                entry.expires = Instant::now() + ttl;
            });
            Ok(())
        })
    }

    fn cancel<'a>(&'a self, id: &'a str, ttl: Duration) -> JobFuture<'a, bool> {
        Box::pin(async move {
            let now = Instant::now();
            let mut jobs = self.lock();
            let entry = jobs
                .get_mut(id)
                .filter(|e| e.expires > now && e.job.status == Status::Running);
            Ok(entry
                .map(|entry| {
                    entry.job.status = Status::Cancelled;
                    entry.expires = now + ttl;
                })
                .is_some())
        })
    }

    fn fail_node<'a>(
        &'a self,
        node_id: &'a str,
        error: JobError,
        ttl: Duration,
    ) -> JobFuture<'a, Vec<Job>> {
        Box::pin(async move { Ok(self.fail_where(&error, ttl, |job| job.node_id == node_id)) })
    }

    fn fail_node_except<'a>(
        &'a self,
        node_id: &'a str,
        keep: &'a [String],
        error: JobError,
        ttl: Duration,
    ) -> JobFuture<'a, Vec<Job>> {
        Box::pin(async move {
            Ok(self.fail_where(&error, ttl, |job| {
                job.node_id == node_id && !keep.contains(&job.id)
            }))
        })
    }

    fn fail_jobs<'a>(
        &'a self,
        ids: &'a [String],
        error: JobError,
        ttl: Duration,
    ) -> JobFuture<'a, Vec<Job>> {
        Box::pin(async move { Ok(self.fail_where(&error, ttl, |job| ids.contains(&job.id))) })
    }
}

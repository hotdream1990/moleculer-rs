use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Instant,
};

use moleculer_rs_core::Value;

use crate::{
    job::{Job, JobError, Status},
    store::{Admission, JobFuture, JobStore, Limits, NewJob},
};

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

impl MemoryJobStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Entry>> {
        self.jobs.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl JobStore for MemoryJobStore {
    fn create<'a>(&'a self, job: &'a NewJob, limits: Limits) -> JobFuture<'a, Admission> {
        Box::pin(async move {
            let now = Instant::now();
            let mut jobs = self.lock();
            jobs.retain(|_, entry| entry.expires > now);
            let running =
                |entry: &&Entry| entry.job.status == Status::Running && entry.job.kind == job.kind;
            let of_kind = jobs.values().filter(running).count();
            let of_owner = jobs
                .values()
                .filter(running)
                .filter(|e| e.job.owner == job.owner)
                .count();
            if limits.per_owner.is_some_and(|max| of_owner >= max) {
                return Ok(Admission::OwnerBusy);
            }
            if limits.per_kind.is_some_and(|max| of_kind >= max) {
                return Ok(Admission::AtCapacity);
            }
            jobs.insert(
                job.id.clone(),
                Entry {
                    job: Job {
                        id: job.id.clone(),
                        kind: job.kind.clone(),
                        owner: job.owner.clone(),
                        node_id: job.node_id.clone(),
                        meta: job.meta.clone(),
                        status: Status::Running,
                        result: None,
                        error: None,
                    },
                    expires: now + job.ttl,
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
                .filter(|e| e.job.kind == kind && owner.is_none_or(|o| e.job.owner == o))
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

    fn finish<'a>(&'a self, id: &'a str, result: Value) -> JobFuture<'a, ()> {
        Box::pin(async move {
            if let Some(entry) = self
                .lock()
                .get_mut(id)
                .filter(|e| e.job.status == Status::Running)
            {
                entry.job.status = Status::Done;
                entry.job.result = Some(result);
            }
            Ok(())
        })
    }

    fn fail<'a>(&'a self, id: &'a str, error: JobError) -> JobFuture<'a, ()> {
        Box::pin(async move {
            if let Some(entry) = self
                .lock()
                .get_mut(id)
                .filter(|e| e.job.status == Status::Running)
            {
                entry.job.status = Status::Failed;
                entry.job.error = Some(error);
            }
            Ok(())
        })
    }

    fn fail_node<'a>(&'a self, node_id: &'a str, error: JobError) -> JobFuture<'a, Vec<Job>> {
        Box::pin(async move {
            let now = Instant::now();
            let mut failed = Vec::new();
            for entry in self.lock().values_mut() {
                if entry.expires > now
                    && entry.job.status == Status::Running
                    && entry.job.node_id == node_id
                {
                    entry.job.status = Status::Failed;
                    entry.job.error = Some(error.clone());
                    failed.push(entry.job.clone());
                }
            }
            Ok(failed)
        })
    }
}

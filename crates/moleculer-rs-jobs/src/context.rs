use std::sync::Arc;

use moleculer_rs_core::{Result, Value};
use tokio::sync::watch;

use crate::store::JobStore;

/// Why a job is asked to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StopReason {
    /// The job is no longer running in the store: cancelled, or marked failed by another node.
    /// What the work returns is dropped.
    Cancelled,
    /// The broker is stopping: the work has [`Jobs::stop_timeout`](crate::Jobs::stop_timeout) to
    /// end, and what it returns in that time is recorded.
    Shutdown,
}

/// What the work of a job gets: its id, a way to report progress and the signal to stop. Cheap
/// to clone.
#[derive(Clone)]
pub struct JobContext {
    pub(crate) id: String,
    pub(crate) store: Arc<dyn JobStore>,
    pub(crate) stop: watch::Receiver<Option<StopReason>>,
}

impl std::fmt::Debug for JobContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobContext")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl JobContext {
    /// The id of the job.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Keeps `progress` (a percentage, a step name, anything) with the job while it runs: it is
    /// in [`Job::progress`](crate::Job::progress). Each call writes to the store.
    pub async fn progress(&self, progress: Value) -> Result<()> {
        self.store.progress(&self.id, progress).await
    }

    /// Why the job should stop, if it should.
    pub fn stop_reason(&self) -> Option<StopReason> {
        *self.stop.borrow()
    }

    /// Waits until the job should stop; use it in `tokio::select!` with the work.
    pub async fn stopped(&self) -> StopReason {
        let mut stop = self.stop.clone();
        match stop.wait_for(Option::is_some).await {
            Ok(reason) => reason.unwrap_or(StopReason::Cancelled),
            // The job ended and this context outlived it.
            Err(_) => StopReason::Cancelled,
        }
    }
}

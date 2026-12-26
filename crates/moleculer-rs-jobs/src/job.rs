use moleculer_rs_core::{Value, json};

/// Where a job is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Status {
    /// It is running, on the node that started it.
    Running,
    /// It finished and has a result.
    Done,
    /// It failed, or the node it ran on stopped, and it has an error.
    Failed,
    /// It was cancelled with [`Jobs::cancel`](crate::Jobs::cancel).
    Cancelled,
}

impl Status {
    /// `running`, `done`, `failed` or `cancelled`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// The status of a name from [`as_str`](Self::as_str).
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "running" => Some(Self::Running),
            "done" => Some(Self::Done),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// Why a job failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobError {
    /// The `kind` of the error of the job (`JOB_PANIC` and `JOB_NODE_STOPPED` for those two cases).
    pub code: String,
    /// What to tell the user.
    pub message: String,
}

impl std::fmt::Display for JobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JobError {}

/// A job as the store has it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Job {
    /// Its id.
    pub id: String,
    /// What kind of job it is, for the limits and for telling jobs apart.
    pub kind: String,
    /// Who it belongs to, when it has an owner.
    pub owner: Option<String>,
    /// The node it runs on.
    pub node_id: String,
    /// Data of the app given with [`NewJob::meta`](crate::NewJob::meta), `null` when nothing
    /// was: [`Jobs::on_orphans`](crate::Jobs::on_orphans) gets it back with the job.
    pub meta: Value,
    /// Where it is.
    pub status: Status,
    /// The last value the work gave to [`JobContext::progress`](crate::JobContext::progress).
    pub progress: Option<Value>,
    /// What the work returned, once [`Status::Done`].
    pub result: Option<Value>,
    /// Why it failed, once [`Status::Failed`].
    pub error: Option<JobError>,
}

impl Job {
    /// A running job with no owner, meta, progress, result or error. A [`JobStore`] sets the
    /// fields it has.
    ///
    /// [`JobStore`]: crate::JobStore
    pub fn new(id: impl Into<String>, kind: impl Into<String>, node_id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            kind: kind.into(),
            owner: None,
            node_id: node_id.into(),
            meta: Value::Null,
            status: Status::Running,
            progress: None,
            result: None,
            error: None,
        }
    }

    /// What to answer to a poll: `{ "status": "running" }` (with `"progress"` once the work
    /// reported one), `{ "status": "done", "result": .. }`,
    /// `{ "status": "failed", "error": { "code": .., "message": .. } }` or
    /// `{ "status": "cancelled" }`.
    pub fn status_json(&self) -> Value {
        match (self.status, &self.progress, &self.result, &self.error) {
            (Status::Running, Some(progress), ..) => {
                json!({ "status": "running", "progress": progress })
            }
            (Status::Done, _, Some(result), _) => json!({ "status": "done", "result": result }),
            (Status::Failed, _, _, Some(error)) => json!({
                "status": "failed",
                "error": { "code": error.code, "message": error.message },
            }),
            (status, ..) => json!({ "status": status.as_str() }),
        }
    }
}

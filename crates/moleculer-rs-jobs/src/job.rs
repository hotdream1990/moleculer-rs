use moleculer_rs_core::{Value, json};

/// Where a job is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// It is running, on the node that started it.
    Running,
    /// It finished and has a result.
    Done,
    /// It failed, or the node it ran on stopped, and it has an error.
    Failed,
}

impl Status {
    /// `running`, `done` or `failed`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }

    /// The status of a name from [`as_str`](Self::as_str).
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "running" => Some(Self::Running),
            "done" => Some(Self::Done),
            "failed" => Some(Self::Failed),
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

/// A job as the store has it.
#[derive(Debug, Clone, PartialEq)]
pub struct Job {
    /// Its id.
    pub id: String,
    /// What kind of job it is, for the limits and for telling jobs apart.
    pub kind: String,
    /// Who it belongs to; only the owner may read it through [`Jobs::status`](crate::Jobs::status).
    pub owner: String,
    /// The node it runs on.
    pub node_id: String,
    /// What was given to [`Jobs::start_with_meta`](crate::Jobs::start_with_meta), `null` when
    /// nothing was: data of the app that [`Jobs::on_orphans`](crate::Jobs::on_orphans) gets back
    /// with the job.
    pub meta: Value,
    /// Where it is.
    pub status: Status,
    /// What the work returned, once [`Status::Done`].
    pub result: Option<Value>,
    /// Why it failed, once [`Status::Failed`].
    pub error: Option<JobError>,
}

impl Job {
    /// What to answer to a poll: `{ "status": "running" }`, `{ "status": "done", "result": .. }` or
    /// `{ "status": "failed", "error": { "code": .., "message": .. } }`.
    pub fn status_json(&self) -> Value {
        match (self.status, &self.result, &self.error) {
            (Status::Done, Some(result), _) => json!({ "status": "done", "result": result }),
            (Status::Failed, _, Some(error)) => json!({
                "status": "failed",
                "error": { "code": error.code, "message": error.message },
            }),
            (status, _, _) => json!({ "status": status.as_str() }),
        }
    }
}

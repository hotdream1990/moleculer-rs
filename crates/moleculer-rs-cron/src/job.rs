use std::{future::Future, str::FromStr, sync::Arc, time::Duration};

use croner::Cron as Expression;
use moleculer_rs_core::{BoxFuture, Error, Result, ServiceBroker};

/// What a job runs: it gets the broker, to call actions and emit events.
pub type Handler = Arc<dyn Fn(ServiceBroker) -> BoxFuture<Result<()>> + Send + Sync>;

pub(crate) enum Schedule {
    Every(Duration),
    At(Box<Expression>),
}

/// A background job: a name for logs and locks, a schedule and a handler.
pub struct Job {
    pub(crate) name: String,
    pub(crate) schedule: Schedule,
    pub(crate) handler: Handler,
    pub(crate) run_on_start: bool,
}

impl Job {
    /// Runs every `period`, the first time one `period` after the broker starts. Runs never
    /// overlap: one that takes longer than the period is followed at once by the next, and the
    /// runs it missed are not made up.
    pub fn every<F, Fut>(name: impl Into<String>, period: Duration, handler: F) -> Self
    where
        F: Fn(ServiceBroker) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self::new(
            name,
            Schedule::Every(period.max(Duration::from_millis(1))),
            handler,
        )
    }

    /// Runs on a cron schedule, in UTC: five fields (`minute hour day month weekday`), or six
    /// with the seconds first. Fails when the expression is not valid.
    pub fn at<F, Fut>(name: impl Into<String>, expression: &str, handler: F) -> Result<Self>
    where
        F: Fn(ServiceBroker) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let parsed = Expression::from_str(expression).map_err(|err| {
            Error::new(
                format!("Cron expression '{expression}' is not valid: {err}"),
                500,
                "CRON_EXPRESSION",
            )
        })?;
        Ok(Self::new(name, Schedule::At(Box::new(parsed)), handler))
    }

    fn new<F, Fut>(name: impl Into<String>, schedule: Schedule, handler: F) -> Self
    where
        F: Fn(ServiceBroker) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self {
            name: name.into(),
            schedule,
            handler: Arc::new(move |broker| Box::pin(handler(broker))),
            run_on_start: false,
        }
    }

    /// Also runs once as soon as the broker has started.
    #[must_use]
    pub fn run_on_start(mut self) -> Self {
        self.run_on_start = true;
        self
    }
}

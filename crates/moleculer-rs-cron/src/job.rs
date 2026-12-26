use std::{future::Future, str::FromStr, sync::Arc, time::Duration};

use croner::Cron as Expression;
use moleculer_rs_core::{BoxFuture, Error, Result, ServiceBroker};
use tokio::sync::watch;

use crate::zone::Zone;

/// What a job runs: it gets the broker, to call actions and emit events.
pub type Handler = Arc<dyn Fn(ServiceBroker) -> BoxFuture<Result<()>> + Send + Sync>;

/// What the runner calls: the broker and the signal that the service is stopping.
pub(crate) type Run = Arc<dyn Fn(ServiceBroker, Shutdown) -> BoxFuture<Result<()>> + Send + Sync>;

/// Tells a running job that its service is stopping. A run that can be long (a sweep over many
/// rows) takes one with [`Job::every_with_shutdown`] or [`Job::at_with_shutdown`] and ends early
/// when it fires; the stop would otherwise wait for it, up to the stop timeout, and then abandon it.
#[derive(Clone)]
pub struct Shutdown(pub(crate) watch::Receiver<bool>);

impl std::fmt::Debug for Shutdown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shutdown")
            .field("requested", &*self.0.borrow())
            .finish_non_exhaustive()
    }
}

impl Shutdown {
    /// True once the service has started to stop.
    pub fn is_stopping(&self) -> bool {
        *self.0.borrow()
    }

    /// Resolves when the service starts to stop, at once if it already has. Use it in a
    /// `tokio::select!` next to the work.
    pub async fn stopped(&self) {
        // An error means the service is gone, which is a stop too.
        let _ = self.0.clone().wait_for(|stopping| *stopping).await;
    }
}

pub(crate) enum Schedule {
    Every(Duration),
    At(Box<Expression>, Zone),
}

/// A background job: a name for logs and locks, a schedule and a handler.
pub struct Job {
    pub(crate) name: String,
    pub(crate) schedule: Schedule,
    pub(crate) handler: Run,
    pub(crate) run_on_start: bool,
}

impl std::fmt::Debug for Job {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Job")
            .field("name", &self.name)
            .field("run_on_start", &self.run_on_start)
            .finish_non_exhaustive()
    }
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
        Self::every_with_shutdown(name, period, move |broker, _| handler(broker))
    }

    /// Like [`every`](Self::every), and the handler also gets a [`Shutdown`] to end early when
    /// the service stops.
    pub fn every_with_shutdown<F, Fut>(
        name: impl Into<String>,
        period: Duration,
        handler: F,
    ) -> Self
    where
        F: Fn(ServiceBroker, Shutdown) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self::new(
            name,
            Schedule::Every(period.max(Duration::from_millis(1))),
            handler,
        )
    }

    /// Runs on a cron schedule, in UTC unless [`time_zone`](Self::time_zone) says otherwise: five
    /// fields (`minute hour day month weekday`), or six with the seconds first. Fails when the expression is not valid.
    pub fn at<F, Fut>(name: impl Into<String>, expression: &str, handler: F) -> Result<Self>
    where
        F: Fn(ServiceBroker) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self::at_with_shutdown(name, expression, move |broker, _| handler(broker))
    }

    /// Like [`at`](Self::at), and the handler also gets a [`Shutdown`] to end early when the
    /// service stops.
    pub fn at_with_shutdown<F, Fut>(
        name: impl Into<String>,
        expression: &str,
        handler: F,
    ) -> Result<Self>
    where
        F: Fn(ServiceBroker, Shutdown) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let parsed = Expression::from_str(expression).map_err(|err| {
            Error::new(
                format!("Cron expression '{expression}' is not valid: {err}"),
                500,
                "CRON_EXPRESSION",
            )
        })?;
        Ok(Self::new(
            name,
            Schedule::At(Box::new(parsed), Zone::utc()),
            handler,
        ))
    }

    fn new<F, Fut>(name: impl Into<String>, schedule: Schedule, handler: F) -> Self
    where
        F: Fn(ServiceBroker, Shutdown) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self {
            name: name.into(),
            schedule,
            handler: Arc::new(move |broker, shutdown| Box::pin(handler(broker, shutdown))),
            run_on_start: false,
        }
    }

    /// Reads the cron expression in this time zone, an IANA name such as `Asia/Ho_Chi_Minh`, as
    /// `timeZone` of moleculer-cron. Where the zone has daylight saving time, a run at a fixed
    /// time that the clock skips happens right after the gap, and one that the clock repeats
    /// happens once. Fails when the name is not known, and on a job made with
    /// [`every`](Self::every), which has no time of day.
    pub fn time_zone(mut self, name: &str) -> Result<Self> {
        let fail = |message: String| Error::new(message, 500, "CRON_TIME_ZONE");
        let Schedule::At(_, zone) = &mut self.schedule else {
            return Err(fail(format!(
                "Job '{}' runs on an interval: it has no time zone",
                self.name
            )));
        };
        *zone =
            Zone::get(name).ok_or_else(|| fail(format!("'{name}' is not a known time zone")))?;
        Ok(self)
    }

    /// Also runs once as soon as the broker has started.
    ///
    /// With a [`CronLock`](crate::CronLock) the startup run goes to one node. For an interval it
    /// takes the window of that moment; for a cron expression, the nodes that start within the
    /// same minute of the epoch clock share one startup run, so a node restarted within that
    /// minute does not run it again.
    #[must_use]
    pub fn run_on_start(mut self) -> Self {
        self.run_on_start = true;
        self
    }
}

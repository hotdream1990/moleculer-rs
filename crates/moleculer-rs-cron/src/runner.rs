// The loop of each job and the service that starts and stops them.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use chrono::{DateTime, TimeDelta, Utc};
use moleculer_rs_core::{Service, ServiceBroker};
use tokio::{sync::watch, task::JoinHandle, time::timeout};

use crate::{
    job::{Job, Schedule, Shutdown},
    lock::CronLock,
};

/// How long a stopping broker waits for the runs in progress. Default.
const STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// Startup runs of a cron expression in the same window of the epoch clock are one run to a lock.
const START_WINDOW_MS: u64 = 60_000;

/// A wall clock further behind the time waited for than this was set back, not just drifting.
const MAX_CLOCK_LAG: TimeDelta = TimeDelta::minutes(5);

/// How often a `run_on_start` job looks whether the broker has started.
const START_POLL: Duration = Duration::from_millis(10);

/// The jobs of a service. Add them with [`job`](Self::job), then mix [`service`](Self::service)
/// into a service: the jobs start with the broker and stop with it.
pub struct Cron {
    jobs: Vec<Job>,
    lock: Option<Arc<dyn CronLock>>,
    stop_timeout: Duration,
}

impl std::fmt::Debug for Cron {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cron")
            .field("jobs", &self.jobs)
            .field("stop_timeout", &self.stop_timeout)
            .finish_non_exhaustive()
    }
}

impl Default for Cron {
    fn default() -> Self {
        Self::new()
    }
}

struct Running {
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Cron {
    /// No jobs yet.
    pub fn new() -> Self {
        Self {
            jobs: Vec::new(),
            lock: None,
            stop_timeout: STOP_TIMEOUT,
        }
    }

    /// Adds a job.
    #[must_use]
    pub fn job(mut self, job: Job) -> Self {
        self.jobs.push(job);
        self
    }

    /// Runs a job only on the node that claims each run; see [`CronLock`].
    #[must_use]
    pub fn lock(mut self, lock: Arc<dyn CronLock>) -> Self {
        self.lock = Some(lock);
        self
    }

    /// How long stopping the broker waits for the runs in progress before it abandons them: one
    /// limit for all the jobs together. Default 30 s.
    #[must_use]
    pub fn stop_timeout(mut self, timeout: Duration) -> Self {
        self.stop_timeout = timeout;
        self
    }

    /// A mixin that starts the jobs when the broker starts the service and stops them when it
    /// stops.
    ///
    /// Jobs that use a resource of another mixin need it to start before them and stop after
    /// them, so mix this one in first: `.mixin(cron.service()).mixin(pg.service())`.
    pub fn service(self) -> Service {
        if self.lock.is_some() {
            let mut names = HashSet::new();
            for job in &self.jobs {
                if !names.insert(job.name.as_str()) {
                    tracing::warn!(
                        "two jobs are named '{}': the lock takes their runs for one",
                        job.name
                    );
                }
            }
        }
        let cron = Arc::new(self);
        let running: Arc<Mutex<Option<Running>>> = Arc::new(Mutex::new(None));
        let (start, stop) = (running.clone(), running);
        let (cron_start, cron_stop) = (cron.clone(), cron);
        Service::new("$cron")
            .on_started(move |broker| {
                let (cron, running) = (cron_start.clone(), start.clone());
                async move {
                    let (tx, rx) = watch::channel(false);
                    let tasks = (0..cron.jobs.len())
                        .map(|i| tokio::spawn(run(cron.clone(), i, broker.clone(), rx.clone())))
                        .collect();
                    *running.lock().unwrap_or_else(PoisonError::into_inner) =
                        Some(Running { stop: tx, tasks });
                    Ok(())
                }
            })
            .on_stopped(move |_| {
                let (cron, running) = (cron_stop.clone(), stop.clone());
                async move {
                    let taken = running
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take();
                    if let Some(Running { stop, tasks }) = taken {
                        let _ = stop.send(true);
                        let mut tasks = tasks;
                        let all = async {
                            for task in &mut tasks {
                                let _ = task.await;
                            }
                        };
                        if timeout(cron.stop_timeout, all).await.is_err() {
                            tracing::warn!("jobs did not finish in time, they are abandoned");
                            tasks.iter().for_each(JoinHandle::abort);
                        }
                    }
                    Ok(())
                }
            })
    }
}

/// Ends the task it wraps when dropped, so an abandoned run does not outlive the job.
struct AbortOnDrop(JoinHandle<moleculer_rs_core::Result<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn run(
    cron: Arc<Cron>,
    index: usize,
    broker: ServiceBroker,
    mut stop: watch::Receiver<bool>,
) {
    let job = &cron.jobs[index];
    if job.run_on_start {
        // This task is spawned from a `started` hook: the services are not all there yet.
        while !broker.is_started() {
            tokio::select! {
                _ = tokio::time::sleep(START_POLL) => {}
                _ = stop.changed() => return,
            }
        }
    }
    let mut first = true;
    // The deadline of the next run of an interval job.
    let mut due = Instant::now();
    // The time of the last scheduled run of a cron expression.
    let mut last = None;
    loop {
        // `at` is the wall clock time to wait for, when the run has one.
        let mut at: Option<DateTime<Utc>> = None;
        let (mut wait, slot) = match &job.schedule {
            Schedule::Every(period) => {
                if !(first && job.run_on_start) {
                    due += *period;
                    // A run that took longer than the period: start counting again from now.
                    due = due.max(Instant::now());
                }
                let wait = due.saturating_duration_since(Instant::now());
                // Counted from the window in which the run happens, not the one in which it is
                // planned. One less, so that nodes of earlier versions, which counted at planning
                // time, one period before, share the slot.
                let slot = ((epoch_ms() + wait.as_millis() as u64)
                    / (period.as_millis() as u64).max(1))
                .saturating_sub(1);
                (wait, slot)
            }
            Schedule::At(expression, zone) => {
                if first && job.run_on_start {
                    // The same on every node. Scheduled times are whole seconds, so the 1 ms
                    // keeps this slot apart from theirs.
                    let now = epoch_ms();
                    (Duration::ZERO, now - now % START_WINDOW_MS + 1)
                } else {
                    let now = Utc::now();
                    // Never the occurrence that just ran, even if the clock says it is ahead.
                    let from = last
                        .filter(|last| *last - now <= MAX_CLOCK_LAG)
                        .map_or(now, |last| now.max(last))
                        .with_timezone(zone);
                    match expression.find_next_occurrence(&from, false) {
                        Ok(next) => {
                            let next = next.with_timezone(&Utc);
                            at = Some(next);
                            last = at;
                            let slot = next.timestamp_millis().max(0) as u64;
                            ((next - now).to_std().unwrap_or_default(), slot)
                        }
                        Err(err) => {
                            tracing::error!("job '{}' has no next run, it ends: {err}", job.name);
                            return;
                        }
                    }
                }
            }
        };
        first = false;
        let mut set_back = false;
        while !wait.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = stop.changed() => return,
            }
            // The sleep follows the monotonic clock, which may end before the wall clock is there.
            let left = at.map_or(TimeDelta::zero(), |at| at - Utc::now());
            // The clock was set back: plan again from it, or the job would wait out the whole step.
            set_back = left > MAX_CLOCK_LAG;
            if set_back {
                break;
            }
            wait = left.to_std().unwrap_or_default();
        }
        if set_back {
            last = None;
            continue;
        }
        if *stop.borrow() {
            return;
        }
        if let Some(lock) = &cron.lock {
            match lock.claim(&job.name, slot).await {
                // Also when the stop came while waiting for the answer: no other node can take
                // this run any more.
                Ok(true) => {}
                Ok(false) => continue,
                Err(err) => {
                    tracing::warn!(
                        "job '{}' skips a run, it could not claim it: {err}",
                        job.name
                    );
                    continue;
                }
            }
        }
        let mut task = AbortOnDrop(tokio::spawn((job.handler)(
            broker.clone(),
            Shutdown(stop.clone()),
        )));
        match (&mut task.0).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::error!("job '{}' failed: {err}", job.name),
            Err(err) => tracing::error!("job '{}' panicked: {err}", job.name),
        }
    }
}

fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

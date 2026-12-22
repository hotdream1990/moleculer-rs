// The loop of each job and the service that starts and stops them.

use std::{
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use chrono::Utc;
use moleculer_rs_core::{Service, ServiceBroker};
use tokio::{sync::watch, task::JoinHandle, time::timeout};

use crate::{
    job::{Job, Schedule, Shutdown},
    lock::CronLock,
};

/// How long a stopping broker waits for the runs in progress. Default.
const STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// The jobs of a service. Add them with [`job`](Self::job), then mix [`service`](Self::service)
/// into a service: the jobs start with the broker and stop with it.
pub struct Cron {
    jobs: Vec<Job>,
    lock: Option<Arc<dyn CronLock>>,
    stop_timeout: Duration,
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

    /// How long stopping the broker waits for the runs in progress before it abandons them.
    /// Default 30 s.
    #[must_use]
    pub fn stop_timeout(mut self, timeout: Duration) -> Self {
        self.stop_timeout = timeout;
        self
    }

    /// A mixin that starts the jobs when the broker starts the service and stops them when it
    /// stops.
    pub fn service(self) -> Service {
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
                        for mut task in tasks {
                            if timeout(cron.stop_timeout, &mut task).await.is_err() {
                                tracing::warn!("a job did not finish in time, it is abandoned");
                                task.abort();
                            }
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
    let mut first = true;
    // The deadline of the next run of an interval job.
    let mut due = Instant::now();
    loop {
        let (wait, slot) = match &job.schedule {
            Schedule::Every(period) => {
                if !(first && job.run_on_start) {
                    due += *period;
                    // A run that took longer than the period: start counting again from now.
                    due = due.max(Instant::now());
                }
                let slot = epoch_ms() / (period.as_millis() as u64).max(1);
                (due.saturating_duration_since(Instant::now()), slot)
            }
            Schedule::At(expression, zone) => {
                if first && job.run_on_start {
                    (Duration::ZERO, epoch_ms())
                } else {
                    let now = Utc::now().with_timezone(zone);
                    match expression.find_next_occurrence(&now, false) {
                        Ok(next) => {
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
        if !wait.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = stop.changed() => return,
            }
        }
        if *stop.borrow() {
            return;
        }
        if let Some(lock) = &cron.lock {
            match lock.claim(&job.name, slot).await {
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

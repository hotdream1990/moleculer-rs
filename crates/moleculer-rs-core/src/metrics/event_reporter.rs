// Ported from moleculerjs/moleculer src/metrics/reporters/event.js

use std::{sync::Mutex, time::Duration};

use tokio::task::JoinHandle;

use super::{MetricFilter, MetricRegistry, MetricsReporter};
use crate::{BoxFuture, EventOptions, Result, ServiceBroker};

/// Sends the metrics as an event now and then, as Moleculer's `Event` reporter: an emit of
/// `$metrics.snapshot` every 5 s by default, with [`MetricRegistry::list`] as payload.
pub struct EventReporter {
    event: String,
    broadcast: bool,
    groups: Vec<String>,
    interval: Duration,
    filter: MetricFilter,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for EventReporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventReporter")
            .field("event", &self.event)
            .field("broadcast", &self.broadcast)
            .field("groups", &self.groups)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

impl Default for EventReporter {
    fn default() -> Self {
        Self {
            event: "$metrics.snapshot".into(),
            broadcast: false,
            groups: Vec::new(),
            interval: Duration::from_secs(5),
            filter: MetricFilter::default(),
            task: Mutex::default(),
        }
    }
}

impl EventReporter {
    /// The reporter with Moleculer's defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Event name instead of `$metrics.snapshot`.
    pub fn event(mut self, name: impl Into<String>) -> Self {
        self.event = name.into();
        self
    }

    /// Broadcasts instead of emitting.
    pub fn broadcast(mut self, broadcast: bool) -> Self {
        self.broadcast = broadcast;
        self
    }

    /// Sends only to these groups.
    pub fn groups(mut self, groups: Vec<String>) -> Self {
        self.groups = groups;
        self
    }

    /// Time between two events; zero sends none.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Which metrics to send.
    pub fn filter(mut self, filter: MetricFilter) -> Self {
        self.filter = filter;
        self
    }
}

impl MetricsReporter for EventReporter {
    fn start(&self, registry: MetricRegistry, broker: ServiceBroker) -> BoxFuture<Result<()>> {
        let (event, broadcast, filter) = (self.event.clone(), self.broadcast, self.filter.clone());
        let (groups, interval) = (self.groups.clone(), self.interval);
        if interval.is_zero() {
            return Box::pin(async { Ok(()) });
        }
        let task = tokio::spawn(async move {
            let mut ticks = tokio::time::interval(interval);
            ticks.tick().await;
            loop {
                ticks.tick().await;
                let list = registry.list(&filter);
                if list.as_array().is_none_or(Vec::is_empty) {
                    continue;
                }
                let opts = EventOptions {
                    groups: groups.clone(),
                    ..EventOptions::default()
                };
                let sent = match broadcast {
                    true => broker.broadcast_with(&event, list, opts).await,
                    false => broker.emit_with(&event, list, opts).await,
                };
                if let Err(err) = sent {
                    tracing::warn!(%err, "metrics event not sent");
                }
            }
        });
        if let Some(old) = self
            .task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(task)
        {
            old.abort();
        }
        Box::pin(async { Ok(()) })
    }

    fn stop(&self) -> BoxFuture<Result<()>> {
        if let Some(task) = self.task.lock().unwrap_or_else(|e| e.into_inner()).take() {
            task.abort();
        }
        Box::pin(async { Ok(()) })
    }
}

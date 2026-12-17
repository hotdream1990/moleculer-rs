// Ported from moleculerjs/moleculer src/metrics/reporters/console.js

use std::{sync::Arc, time::Duration};

use moleculer_rs_core::{
    BoxFuture, Result, ServiceBroker,
    metrics::{MetricFilter, MetricRegistry, MetricsReporter},
};

use crate::{
    common::{Changes, Naming, Ticker, js_text},
    console_print::{Logger, Printer},
};

/// Prints the metrics to the log now and then, as Moleculer's `Console` reporter: every 5 s,
/// only the metrics that changed.
pub struct ConsoleReporter {
    interval: Duration,
    colors: bool,
    only_changes: bool,
    filter: MetricFilter,
    naming: Naming,
    logger: Option<Logger>,
    ticker: Ticker,
}

impl Default for ConsoleReporter {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(5),
            colors: false,
            only_changes: true,
            filter: MetricFilter::default(),
            naming: Naming::default(),
            logger: None,
            ticker: Ticker::default(),
        }
    }
}

impl ConsoleReporter {
    /// The reporter with Moleculer's defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Time between two prints; zero turns printing off.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// ANSI colors, off by default: `tracing-subscriber` escapes them in messages, so turn
    /// them on only with a `logger` that prints straight to a terminal.
    pub fn colors(mut self, colors: bool) -> Self {
        self.colors = colors;
        self
    }

    /// Prints only the metrics that changed since the last print.
    pub fn only_changes(mut self, only_changes: bool) -> Self {
        self.only_changes = only_changes;
        self
    }

    /// Which metrics to print.
    pub fn filter(mut self, filter: MetricFilter) -> Self {
        self.filter = filter;
        self
    }

    /// Text put before the metric names.
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.naming.prefix = prefix.into();
        self
    }

    /// Text put after the metric names.
    pub fn suffix(mut self, suffix: impl Into<String>) -> Self {
        self.naming.suffix = suffix.into();
        self
    }

    /// Gets each line instead of `tracing::info!`.
    pub fn logger(mut self, logger: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.logger = Some(Arc::new(logger));
        self
    }
}

impl MetricsReporter for ConsoleReporter {
    fn start(&self, registry: MetricRegistry, _broker: ServiceBroker) -> BoxFuture<Result<()>> {
        let mut printer = Printer {
            colors: self.colors,
            naming: self.naming.clone(),
            logger: self.logger.clone(),
        };
        let (filter, only_changes) = (self.filter.clone(), self.only_changes);
        let mut changes = Changes::default();
        self.ticker.start(self.interval, move || {
            let list = registry.list(&filter);
            let mut metrics = list.as_array().cloned().unwrap_or_default();
            // `changed` must see every metric, so no short-circuit
            let flags: Vec<bool> = metrics
                .iter()
                .map(|m| changes.changed(js_text(&m["name"]), &m["values"]))
                .collect();
            if only_changes {
                let mut flags = flags.into_iter();
                metrics.retain(|_| flags.next().unwrap_or(false));
            }
            printer.print(&metrics);
            std::future::ready(())
        });
        Box::pin(async { Ok(()) })
    }

    fn stop(&self) -> BoxFuture<Result<()>> {
        self.ticker.stop();
        Box::pin(async { Ok(()) })
    }
}

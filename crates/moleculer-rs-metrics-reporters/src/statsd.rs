// Ported from moleculerjs/moleculer src/metrics/reporters/statsd.js

use std::time::Duration;

use moleculer_rs_core::{
    BoxFuture, Result, ServiceBroker,
    metrics::{MetricFilter, MetricRegistry, MetricsReporter},
};
use serde_json::Value;
use tokio::net::{UdpSocket, lookup_host};

use crate::common::{Naming, Ticker, js_text, label_text, naming_setters, ordered};

/// Pause between two datagrams of one flush.
const CHUNK_PAUSE: Duration = Duration::from_millis(100);

/// Sends the metrics to a StatsD server over UDP, as Moleculer's `StatsD` reporter: counters,
/// gauges and info values once at start, in datagrams of about 1300 bytes. Histograms are not
/// sent. Add [`interval`](Self::interval) to send them again now and then.
pub struct StatsDReporter {
    host: String,
    port: u16,
    max_payload_size: usize,
    interval: Duration,
    filter: MetricFilter,
    naming: Naming,
    ticker: Ticker,
}

impl Default for StatsDReporter {
    fn default() -> Self {
        Self {
            host: "localhost".into(),
            port: 8125,
            max_payload_size: 1300,
            interval: Duration::ZERO,
            filter: MetricFilter::default(),
            naming: Naming::default(),
            ticker: Ticker::default(),
        }
    }
}

impl StatsDReporter {
    /// The reporter with Moleculer's defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Server host.
    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = host.into();
        self
    }

    /// Server port.
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Size at which a datagram is closed; zero puts everything in one.
    pub fn max_payload_size(mut self, size: usize) -> Self {
        self.max_payload_size = size;
        self
    }

    /// Sends again every interval; the default is once at start, as in Moleculer.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Which metrics to send.
    pub fn filter(mut self, filter: MetricFilter) -> Self {
        self.filter = filter;
        self
    }

    naming_setters!();
}

impl MetricsReporter for StatsDReporter {
    fn start(&self, registry: MetricRegistry, _broker: ServiceBroker) -> BoxFuture<Result<()>> {
        let flush = Flush {
            addr: format!("{}:{}", self.host, self.port),
            max: self.max_payload_size,
            filter: self.filter.clone(),
            naming: self.naming.clone(),
            registry,
        };
        let again = flush.clone();
        self.ticker.start(self.interval, move || {
            let flush = again.clone();
            async move { flush.run().await }
        });
        tokio::spawn(async move { flush.run().await });
        Box::pin(async { Ok(()) })
    }

    fn stop(&self) -> BoxFuture<Result<()>> {
        self.ticker.stop();
        Box::pin(async { Ok(()) })
    }
}

#[derive(Clone)]
struct Flush {
    addr: String,
    max: usize,
    filter: MetricFilter,
    naming: Naming,
    registry: MetricRegistry,
}

impl Flush {
    async fn run(&self) {
        let lines = self.lines();
        let mut rest = lines.as_slice();
        let mut first = true;
        while !rest.is_empty() {
            let mut len = 0;
            let mut n = 0;
            while n < rest.len() && (self.max == 0 || len < self.max) {
                len += rest[n].len();
                n += 1;
            }
            if !first {
                tokio::time::sleep(CHUNK_PAUSE).await;
            }
            first = false;
            self.send(rest[..n].join("\n").as_bytes()).await;
            rest = &rest[n..];
        }
    }

    async fn send(&self, payload: &[u8]) {
        let sent = async {
            // Moleculer sends from a `udp4` socket: `localhost` must not end up as `::1`.
            let targets: Vec<_> = lookup_host(&self.addr).await?.collect();
            let target = targets.iter().find(|a| a.is_ipv4()).or(targets.first());
            let target = *target.ok_or_else(|| std::io::Error::other("no address for the host"))?;
            let local = if target.is_ipv4() {
                "0.0.0.0:0"
            } else {
                "[::]:0"
            };
            UdpSocket::bind(local).await?.send_to(payload, target).await
        };
        match sent.await {
            Ok(bytes) => tracing::debug!(bytes, "metrics are uploaded to StatsD"),
            Err(err) => tracing::warn!(%err, "unable to send metrics to StatsD server"),
        }
    }

    fn lines(&self) -> Vec<String> {
        let list = self.registry.list(&self.filter);
        let mut lines = Vec::new();
        for metric in list.as_array().into_iter().flatten() {
            let name = clean(&self.naming.metric(&js_text(&metric["name"])));
            let tagged = metric["labelNames"]
                .as_array()
                .is_some_and(|l| !l.is_empty());
            for item in metric["values"].as_array().into_iter().flatten() {
                let body = match metric["type"].as_str() {
                    Some("counter") => format!("{}|c", js_text(&item["value"])),
                    Some("gauge") => format!("{}|g", js_text(&item["value"])),
                    Some("info") => match &item["value"] {
                        v @ Value::Number(_) => format!("{}|s", js_text(v)),
                        v => format!("\"{}\"|s", js_text(v).replace(['\n', '\r', '|'], "_")),
                    },
                    _ => continue,
                };
                let tags = if tagged {
                    format!("|#{}", tags(metric, &item["labels"], &self.naming))
                } else {
                    String::new()
                };
                lines.push(format!("{name}:{body}{tags}"));
            }
        }
        lines
    }
}

/// Replaces what StatsD reads as a separator, so a name or label value from another node cannot
/// start a new line, tag or sample rate.
fn clean(text: &str) -> String {
    text.replace(['\n', '\r', '|', ',', '#', ':', '@'], "_")
}

/// `key:value` pairs joined by commas, with `\` and `"` escaped in the values.
fn tags(metric: &Value, labels: &Value, naming: &Naming) -> String {
    let pairs = ordered(metric, labels).into_iter().map(|(k, v)| {
        format!(
            "{}:{}",
            clean(&naming.label(k)),
            clean(&label_text(v))
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
        )
    });
    pairs.collect::<Vec<_>>().join(",")
}

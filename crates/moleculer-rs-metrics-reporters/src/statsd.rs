// Ported from moleculerjs/moleculer src/metrics/reporters/statsd.js

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use moleculer_rs_core::{
    BoxFuture, Result, ServiceBroker,
    metrics::{MetricFilter, MetricRegistry, MetricsReporter},
};
use serde_json::Value;
use tokio::net::{UdpSocket, lookup_host};

use crate::common::{Naming, Ticker, js_text, label_text, naming_setters, ordered};

/// Pause between two datagrams of one flush.
const CHUNK_PAUSE: Duration = Duration::from_millis(100);

/// Sends the metrics to a StatsD server over UDP, in datagrams of about 1300 bytes: at start,
/// then every [`interval`](Self::interval) (5 s) and when the broker stops, only what changed.
/// A counter is sent as what it grew by, a gauge or info value as it is now, a histogram as its
/// last observation (`ms`). Moleculer's `StatsD` reporter sends on every change instead; here
/// nothing is sent while a request is handled.
pub struct StatsDReporter {
    host: String,
    port: u16,
    max_payload_size: usize,
    interval: Duration,
    filter: MetricFilter,
    naming: Naming,
    ticker: Ticker,
    sent: Sent,
    /// What `stop` sends for the last time.
    last: Mutex<Option<Flush>>,
}

impl std::fmt::Debug for StatsDReporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatsDReporter")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

/// What each series had when it was sent: the value, or the count of a histogram. Locked for a
/// whole flush, so `stop` waits for the one under way.
type Sent = Arc<tokio::sync::Mutex<HashMap<String, Value>>>;

impl Default for StatsDReporter {
    fn default() -> Self {
        Self {
            host: "localhost".into(),
            port: 8125,
            max_payload_size: 1300,
            interval: Duration::from_secs(5),
            filter: MetricFilter::default(),
            naming: Naming::default(),
            ticker: Ticker::default(),
            sent: Sent::default(),
            last: Mutex::default(),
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

    /// Time between two sends. Default: 5 s; zero sends at start only.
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
            sent: self.sent.clone(),
        };
        *lock(&self.last) = (!self.interval.is_zero()).then_some(flush.clone());
        let again = flush.clone();
        self.ticker.start(self.interval, move || {
            let flush = again.clone();
            // A task of its own: stopping the ticker must not cut a flush between datagrams,
            // as what it has not sent is already counted as sent.
            async move {
                let _ = tokio::spawn(async move { flush.run().await }).await;
            }
        });
        tokio::spawn(async move { flush.run().await });
        Box::pin(async { Ok(()) })
    }

    fn stop(&self) -> BoxFuture<Result<()>> {
        self.ticker.stop();
        let last = lock(&self.last).take();
        Box::pin(async {
            if let Some(flush) = last {
                flush.run().await;
            }
            Ok(())
        })
    }
}

#[derive(Clone)]
struct Flush {
    addr: String,
    max: usize,
    filter: MetricFilter,
    naming: Naming,
    registry: MetricRegistry,
    sent: Sent,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl Flush {
    async fn run(&self) {
        let mut sent = self.sent.lock().await;
        let lines = self.lines(&mut sent);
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

    fn lines(&self, sent: &mut HashMap<String, Value>) -> Vec<String> {
        let list = self.registry.list(&self.filter);
        let mut lines = Vec::new();
        for metric in list.as_array().into_iter().flatten() {
            let name = clean(&self.naming.metric(&js_text(&metric["name"])));
            let tagged = metric["labelNames"]
                .as_array()
                .is_some_and(|l| !l.is_empty());
            for item in metric["values"].as_array().into_iter().flatten() {
                let kind = metric["type"].as_str();
                let now = match kind {
                    Some("histogram") => &item["count"],
                    _ => &item["value"],
                };
                let key = format!("{name}|{}", js_text(&item["key"]));
                let before = sent.insert(key, now.clone());
                if before.as_ref() == Some(now) {
                    continue;
                }
                let body = match kind {
                    Some("counter") => format!("{}|c", growth(before.as_ref(), now)),
                    Some("gauge") => format!("{}|g", js_text(now)),
                    Some("histogram") if !item["lastValue"].is_null() => {
                        format!("{}|ms", js_text(&item["lastValue"]))
                    }
                    Some("info") => match now {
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

/// What a counter grew by since it was sent; the whole value when it was reset in between.
fn growth(before: Option<&Value>, now: &Value) -> String {
    let total = now.as_f64().unwrap_or_default();
    let old = before.and_then(Value::as_f64).unwrap_or_default();
    let grown = if total < old { total } else { total - old };
    js_text(&Value::from(grown))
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

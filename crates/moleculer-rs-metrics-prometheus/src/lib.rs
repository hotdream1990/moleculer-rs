//! Prometheus metrics reporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `prometheus` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/metrics/reporters/prometheus.js

mod render;

use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use moleculer_rs_core::{
    BoxFuture, Error, Result, ServiceBroker,
    metrics::{MetricRegistry, MetricsReporter},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::timeout,
};

const MAX_REQUEST: usize = 8192;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Serves metrics in the Prometheus text format, like the Moleculer JS `Prometheus` reporter.
/// Defaults: `0.0.0.0:3030`, path `/metrics`.
pub struct Prometheus {
    host: String,
    port: u16,
    path: String,
    opts: render::Options,
    state: Arc<State>,
}

#[derive(Default)]
struct State {
    task: Mutex<Option<JoinHandle<()>>>,
    addr: Mutex<Option<SocketAddr>>,
}

impl Default for Prometheus {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".into(),
            port: 3030,
            path: "/metrics".into(),
            opts: render::Options::default(),
            state: Arc::default(),
        }
    }
}

impl Prometheus {
    /// Creates a reporter with the default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the address to listen on. Default: `0.0.0.0`.
    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = host.into();
        self
    }

    /// Sets the port; `0` picks a free one, see [`local_addr`](Self::local_addr). Default: `3030`.
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Sets the URL path. Default: `/metrics`.
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    /// Reports only the metrics whose name matches one of these patterns (`*` and `**` wildcards).
    pub fn includes<I, S>(mut self, patterns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.opts.filter.includes = patterns.into_iter().map(Into::into).collect();
        self
    }

    /// Leaves out the metrics whose name matches one of these patterns.
    pub fn excludes<I, S>(mut self, patterns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.opts.filter.excludes = patterns.into_iter().map(Into::into).collect();
        self
    }

    /// Put in front of every metric name, before `.` and `-` become `_`.
    pub fn metric_name_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.opts.prefix = prefix.into();
        self
    }

    /// Put at the end of every metric name, before `.` and `-` become `_`.
    pub fn metric_name_suffix(mut self, suffix: impl Into<String>) -> Self {
        self.opts.suffix = suffix.into();
        self
    }

    /// Labels added to every metric, replacing the default `namespace` and `nodeID`.
    pub fn default_labels<I, K, V>(mut self, labels: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let labels = labels.into_iter();
        self.opts.default_labels = Some(labels.map(|(k, v)| (k.into(), v.into())).collect());
        self
    }

    /// Rewrites every metric name, after the prefix and suffix are added and before `.` and `-`
    /// become `_` (`metricNameFormatter`).
    pub fn metric_name_formatter(
        mut self,
        format: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> Self {
        self.opts.metric_name_formatter = Some(Arc::new(format));
        self
    }

    /// Rewrites every label name, `le` and `quantile` too (`labelNameFormatter`).
    pub fn label_name_formatter(
        mut self,
        format: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> Self {
        self.opts.label_name_formatter = Some(Arc::new(format));
        self
    }

    /// The address being served, once the broker has started.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        *self.state.addr.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl MetricsReporter for Prometheus {
    fn start(&self, registry: MetricRegistry, _broker: ServiceBroker) -> BoxFuture<Result<()>> {
        let bind = (self.host.clone(), self.port);
        let path: Arc<str> = self.path.as_str().into();
        let state = self.state.clone();
        let opts = Arc::new(self.opts.clone());
        Box::pin(async move {
            let listener = TcpListener::bind(bind).await.map_err(|e| {
                Error::server(format!("Prometheus metric reporter listening error: {e}"))
            })?;
            let addr = listener.local_addr().ok();
            *state.addr.lock().unwrap_or_else(|e| e.into_inner()) = addr;
            if let Some(addr) = addr {
                tracing::info!("Prometheus metric reporter listening on http://{addr}{path}");
            }
            let task = tokio::spawn(accept(listener, registry, path, opts));
            *state.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
            Ok(())
        })
    }

    fn stop(&self) -> BoxFuture<Result<()>> {
        if let Some(task) = self
            .state
            .task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            task.abort();
        }
        Box::pin(async { Ok(()) })
    }
}

async fn accept(
    listener: TcpListener,
    registry: MetricRegistry,
    path: Arc<str>,
    opts: Arc<render::Options>,
) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let (registry, path, opts) = (registry.clone(), path.clone(), opts.clone());
                tokio::spawn(async move {
                    let _ = timeout(REQUEST_TIMEOUT, serve(stream, &registry, &path, &opts)).await;
                });
            }
            Err(e) => {
                tracing::warn!("Prometheus metric reporter accept error: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

async fn serve(
    mut stream: TcpStream,
    registry: &MetricRegistry,
    path: &str,
    opts: &render::Options,
) -> io::Result<()> {
    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") && buf.len() < MAX_REQUEST {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let head = String::from_utf8_lossy(&buf);
    let target = head.split_whitespace().nth(1);
    let (status, content_type, body) = if target == Some(path) {
        (
            "200 OK",
            "text/plain; version=0.0.4; charset=utf-8",
            render::render(registry, opts),
        )
    } else {
        ("404 Not Found", "text/plain", String::new())
    };
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.shutdown().await
}

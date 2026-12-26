//! Prometheus metrics reporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! It is a crate of its own: add `moleculer-rs-metrics-prometheus` next to `moleculer-rs`.

// Ported from moleculerjs/moleculer src/metrics/reporters/prometheus.js

mod render;

use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use moleculer_rs_core::{
    BoxFuture, Error, Result, ServiceBroker,
    metrics::{MetricRegistry, MetricsReporter},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinHandle,
    time::timeout,
};

const MAX_REQUEST: usize = 8192;
/// Covers reading the request and writing the response of one connection.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Connections served at once; the extra ones are closed without an answer.
const MAX_CONNECTIONS: usize = 64;
/// How long a rendered body is reused, so many scrapes cost one render.
const BODY_TTL: Duration = Duration::from_secs(1);

/// Serves metrics in the Prometheus text format, like the Moleculer JS `Prometheus` reporter.
/// Defaults: `0.0.0.0:3030`, path `/metrics`, no authentication.
///
/// At most 64 connections are served at once, each one has 10 seconds to finish, and a rendered
/// body is reused for one second.
pub struct Prometheus {
    host: String,
    port: u16,
    path: String,
    token: Option<Arc<str>>,
    opts: render::Options,
    state: Arc<State>,
}

impl std::fmt::Debug for Prometheus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Prometheus")
            .field("port", &self.port)
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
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
            token: None,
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

    /// Sets the address to listen on. Default: `0.0.0.0`, because the Prometheus server scrapes
    /// from another host. The endpoint is open to anyone who can reach it: use `127.0.0.1`,
    /// a firewall or [`bearer_token`](Self::bearer_token) when that is not what you want.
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

    /// Requires `Authorization: Bearer <token>` on every request; others get `401`. Default: none.
    pub fn bearer_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into().into());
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

    /// Rewrites every metric name, after the prefix and suffix are added and before `.`, `-` and
    /// what Prometheus does not take become `_` (`metricNameFormatter`).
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
        let token = self.token.clone();
        Box::pin(async move {
            let listener = TcpListener::bind(bind).await.map_err(|e| {
                Error::server(format!("Prometheus metric reporter listening error: {e}"))
            })?;
            let addr = listener.local_addr().ok();
            *state.addr.lock().unwrap_or_else(|e| e.into_inner()) = addr;
            if let Some(addr) = addr {
                tracing::info!("Prometheus metric reporter listening on http://{addr}{path}");
            }
            let shared = Arc::new(Shared {
                registry,
                path,
                token,
                opts,
                body: Mutex::new(None),
            });
            let task = tokio::spawn(accept(listener, shared));
            *state.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
            Ok(())
        })
    }

    fn stop(&self) -> BoxFuture<Result<()>> {
        let task = self
            .state
            .task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        Box::pin(async {
            if let Some(task) = task {
                task.abort();
                // The port is free once the task is gone.
                let _ = task.await;
            }
            Ok(())
        })
    }
}

/// What every connection needs, with the last rendered body.
struct Shared {
    registry: MetricRegistry,
    path: Arc<str>,
    token: Option<Arc<str>>,
    opts: Arc<render::Options>,
    body: Mutex<Option<(Instant, Arc<str>)>>,
}

impl Shared {
    /// The rendered metrics, at most `BODY_TTL` old. The lock is held while rendering, so
    /// concurrent scrapes wait for one render instead of each making their own.
    fn body(&self) -> Arc<str> {
        let mut cached = self.body.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((at, body)) = cached.as_ref()
            && at.elapsed() < BODY_TTL
        {
            return body.clone();
        }
        let body: Arc<str> = render::render(&self.registry, &self.opts).into();
        *cached = Some((Instant::now(), body.clone()));
        body
    }
}

async fn accept(listener: TcpListener, shared: Arc<Shared>) {
    let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    continue;
                };
                let shared = shared.clone();
                tokio::spawn(async move {
                    let _ = timeout(REQUEST_TIMEOUT, serve(stream, &shared)).await;
                    drop(permit);
                });
            }
            Err(e) => {
                tracing::warn!("Prometheus metric reporter accept error: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

async fn serve(mut stream: TcpStream, shared: &Shared) -> io::Result<()> {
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
    let (status, content_type, extra, body): (_, _, _, Arc<str>) =
        if !authorized(&head, shared.token.as_deref()) {
            (
                "401 Unauthorized",
                "text/plain",
                "WWW-Authenticate: Bearer\r\n",
                "".into(),
            )
        } else if target == Some(&*shared.path) {
            (
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                "",
                shared.body(),
            )
        } else {
            ("404 Not Found", "text/plain", "", "".into())
        };
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.shutdown().await
}

/// True when no token is set, or the request carries `Authorization: Bearer <token>`.
fn authorized(head: &str, token: Option<&str>) -> bool {
    let Some(token) = token else { return true };
    let given = head.lines().skip(1).find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.trim()
            .eq_ignore_ascii_case("authorization")
            .then(|| value.trim().strip_prefix("Bearer "))
            .flatten()
    });
    given.is_some_and(|given| constant_time_eq(given.trim().as_bytes(), token.as_bytes()))
}

/// Compares in time that depends only on the secret's length.
fn constant_time_eq(given: &[u8], secret: &[u8]) -> bool {
    let mut diff = given.len() ^ secret.len();
    for (i, s) in secret.iter().enumerate() {
        diff |= usize::from(given.get(i).copied().unwrap_or(0) ^ s);
    }
    diff == 0
}

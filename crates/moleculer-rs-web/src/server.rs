// The HTTP listener. Every request runs through the local `rest` action, as moleculer-web's
// `api.rest`, so it gets a real context: meta, tracing and call options work as in Moleculer.

use std::{
    collections::{HashMap, hash_map::RandomState},
    convert::Infallible,
    hash::BuildHasher,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    HeaderMap, Response, StatusCode,
    body::{Frame, Incoming},
    ext::ReasonPhrase,
    http::request::Parts,
    rt::{Read, Write},
    server::conn::{http1, http2},
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use moleculer_rs_core::{
    Action, BrokerOptions, Chunk, Error, Map, Result, ServiceBroker, Stream, Value, Visibility,
    json,
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, watch},
    task::{JoinHandle, JoinSet},
};
use tokio_rustls::TlsAcceptor;

use crate::{
    auto_aliases,
    body::Deadline,
    errors::service_unavailable,
    gateway::Gateway,
    request_body::{BoxError, RequestBody},
    response::{Body, Resp, error_response, to_json},
    settings::{RouteConfig, Settings},
    tls::Https,
};

const ACCEPT_RETRY: Duration = Duration::from_millis(10);
/// Node's default `headersTimeout`: the request head must arrive within this time.
const HEADERS_TIMEOUT: Duration = Duration::from_secs(60);
/// Largest request head read, 4 times Node's default `--max-http-header-size` (16 KiB); hyper
/// would take about 400 KiB per connection.
const MAX_HEAD: usize = 64 * 1024;
/// Node's default `tlsHandshakeTimeout`.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);

/// A request waiting for the `rest` action.
struct Job {
    parts: Parts,
    body: RequestBody,
    remote: Option<SocketAddr>,
    reply: oneshot::Sender<Resp>,
}

struct Running {
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
}

pub(crate) struct Server {
    pub(crate) gateway: Gateway,
    action: String,
    /// Whether the gateway opens a port of its own.
    listens: bool,
    ip: String,
    port: u16,
    ignored_port: Option<String>,
    https: Option<Https>,
    http2: bool,
    request_timeout: Duration,
    idle_timeout: Option<Duration>,
    jobs: Mutex<HashMap<u64, Job>>,
    next: AtomicU64,
    /// Keys the job IDs: `api.rest` can be called by any node, so an ID must not be guessable.
    id_key: RandomState,
    running: Mutex<Option<Running>>,
    addr: Mutex<Option<SocketAddr>>,
    /// The broker the gateway runs in, once started; to read the services for auto aliases.
    broker: Mutex<Option<ServiceBroker>>,
    /// `$shutdownTimeout` of the gateway's own service, when set.
    shutdown_timeout: Mutex<Option<Duration>>,
}

impl Server {
    pub(crate) fn new(settings: &Settings) -> Arc<Self> {
        Arc::new(Self {
            gateway: Gateway::new(settings),
            action: format!("{}.rest", settings.name),
            listens: settings.server,
            ip: settings.ip.clone(),
            port: settings.port,
            ignored_port: settings.ignored_port.clone(),
            https: settings.https.clone(),
            http2: settings.http2,
            request_timeout: settings.request_timeout,
            idle_timeout: settings.http_server_timeout.filter(|t| !t.is_zero()),
            jobs: Mutex::default(),
            next: AtomicU64::new(0),
            id_key: RandomState::new(),
            running: Mutex::default(),
            addr: Mutex::default(),
            broker: Mutex::default(),
            shutdown_timeout: Mutex::default(),
        })
    }

    pub(crate) fn local_addr(&self) -> Option<SocketAddr> {
        *self.addr.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The `rest` action: takes the waiting request and answers it.
    pub(crate) fn rest_action(self: &Arc<Self>) -> Action {
        let server = self.clone();
        Action::new("rest", move |ctx| {
            let server = server.clone();
            async move {
                let id = ctx
                    .params
                    .get("id")
                    .and_then(Value::as_u64)
                    .unwrap_or_default();
                if let Some(job) = server.take(id) {
                    let resp = server
                        .gateway
                        .rest(&ctx, job.parts, job.body, job.remote)
                        .await;
                    let _ = job.reply.send(resp);
                }
                Ok(Value::Null)
            }
        })
        // `private` in moleculer-web, but a private action is not registered, so not callable.
        .visibility(Visibility::Protected)
        .timeout(Duration::ZERO)
    }

    /// A job ID: the counter under a keyed hash, cut to 53 bits so that it survives JSON.
    fn next_id(&self) -> u64 {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        self.id_key.hash_one(n) & ((1 << 53) - 1)
    }

    fn take(&self, id: u64) -> Option<Job> {
        self.jobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id)
    }

    pub(crate) async fn start(self: Arc<Self>, broker: ServiceBroker) -> Result<()> {
        *self.broker.lock().unwrap_or_else(|e| e.into_inner()) = Some(broker.clone());
        if !self.listens {
            tracing::info!("API Gateway started without a server of its own");
            return Ok(());
        }
        let acceptor = self
            .https
            .as_ref()
            .map(|https| https.acceptor(self.http2))
            .transpose()?;
        // Not when the code set another port after the defaults.
        if let Some(value) = self.ignored_port.as_ref().filter(|_| self.port == 3000) {
            tracing::warn!(variable = "PORT", value = %value, "not a port number, listening on 3000");
        }
        let listener = TcpListener::bind((self.ip.as_str(), self.port))
            .await
            .map_err(|e| {
                Error::server(format!("Server listening error on port {}: {e}", self.port))
            })?;
        let addr = listener.local_addr().ok();
        *self.addr.lock().unwrap_or_else(|e| e.into_inner()) = addr;
        if let Some(addr) = addr {
            let scheme = if acceptor.is_some() { "https" } else { "http" };
            tracing::info!("API Gateway listening on {scheme}://{addr}");
        }
        let (shutdown, stop) = watch::channel(false);
        let task = tokio::spawn(accept(listener, acceptor, self.clone(), broker, stop));
        *self.running.lock().unwrap_or_else(|e| e.into_inner()) = Some(Running { shutdown, task });
        Ok(())
    }

    /// `addRoute`: adds or replaces a route and, for one with auto aliases, reads the services
    /// from `broker` (the gateway's own when none is given and it has started).
    pub(crate) async fn add_route(
        &self,
        route: RouteConfig,
        to_bottom: bool,
        broker: Option<ServiceBroker>,
    ) -> Result<()> {
        let auto = route.auto_aliases;
        self.gateway.add_route(route, to_bottom)?;
        let own = self
            .broker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let (true, Some(broker)) = (auto, broker.or(own))
            && let Err(err) = auto_aliases::refresh(&self.gateway, &broker).await
        {
            tracing::warn!("Unable to generate the auto aliases: {err}");
        }
        Ok(())
    }

    pub(crate) fn set_shutdown_timeout(&self, settings: &Map<String, Value>) {
        let ms = settings.get("$shutdownTimeout").and_then(Value::as_f64);
        let timeout = ms
            .filter(|ms| *ms > 0.0)
            .and_then(|ms| Duration::try_from_secs_f64(ms / 1000.0).ok());
        *self
            .shutdown_timeout
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = timeout;
    }

    /// Stops accepting and waits for the open connections to finish their requests. With
    /// `tracking` on, those still open after `$shutdownTimeout` (else the broker's
    /// `shutdown_timeout`) are closed, so an endless reply stream cannot hold up the stop.
    pub(crate) async fn stop(&self, options: &BrokerOptions) -> Result<()> {
        let own = *self
            .shutdown_timeout
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let limit = options
            .tracking
            .then(|| own.unwrap_or(options.shutdown_timeout));
        *self.broker.lock().unwrap_or_else(|e| e.into_inner()) = None;
        let running = self
            .running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(Running { shutdown, mut task }) = running {
            let _ = shutdown.send(true);
            match limit {
                Some(limit) if tokio::time::timeout(limit, &mut task).await.is_err() => {
                    tracing::warn!(?limit, "API Gateway closes the connections still open");
                    // Drops the set of connections, which ends each of them.
                    task.abort();
                    let _ = task.await;
                }
                Some(_) => {}
                None => {
                    let _ = task.await;
                }
            }
            tracing::info!("API Gateway stopped!");
        }
        Ok(())
    }
}

async fn accept(
    listener: TcpListener,
    acceptor: Option<TlsAcceptor>,
    server: Arc<Server>,
    broker: ServiceBroker,
    mut stop: watch::Receiver<bool>,
) {
    let mut conns = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            // Reaps the connections that ended, else the set keeps every one of them.
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
            accepted = listener.accept() => {
                let Ok((stream, peer)) = accepted else {
                    tokio::time::sleep(ACCEPT_RETRY).await;
                    continue;
                };
                // As Node's HTTP server: a small response is not held back waiting for an ACK.
                let _ = stream.set_nodelay(true);
                let conn = Conn { server: server.clone(), broker: broker.clone(), peer };
                let (acceptor, mut stop) = (acceptor.clone(), stop.clone());
                conns.spawn(async move {
                    match acceptor {
                        None => serve(TokioIo::new(stream), conn, stop).await,
                        Some(acceptor) => {
                            let shake = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream));
                            // A connection with no TLS session yet has no request to finish.
                            let shaken = tokio::select! {
                                biased;
                                _ = stop.changed() => return,
                                shaken = shake => shaken,
                            };
                            if let Ok(Ok(tls)) = shaken {
                                serve(TokioIo::new(tls), conn, stop).await;
                            }
                        }
                    }
                });
            }
        }
    }
    while conns.join_next().await.is_some() {}
}

/// What a connection needs to answer its requests.
#[derive(Clone)]
struct Conn {
    server: Arc<Server>,
    broker: ServiceBroker,
    peer: SocketAddr,
}

/// Serves one connection with HTTP/1 or HTTP/2 until it ends or the server stops.
async fn serve<I>(io: I, conn: Conn, mut stop: watch::Receiver<bool>)
where
    I: Read + Write + Unpin + Send + 'static,
{
    let (timeout, http2) = (conn.server.request_timeout, conn.server.http2);
    // Closes a connection that does not send a request head in time; the nearest of Node's
    // headers timeout, the request timeout and the server timeout.
    let timeout = [
        Some(HEADERS_TIMEOUT),
        Some(timeout).filter(|t| !t.is_zero()),
        conn.server.idle_timeout,
    ]
    .into_iter()
    .flatten()
    .min()
    .unwrap_or(Duration::ZERO);
    // HTTP/2 has no timer for a request head: hyper would keep a silent connection for ever.
    let asked = Arc::new(AtomicBool::new(false));
    let seen = asked.clone();
    let svc = service_fn(move |req| {
        if http2 {
            seen.store(true, Ordering::Relaxed);
        }
        handle(conn.clone(), req)
    });
    // Both connection types stop the same way: finish the open requests, take no new ones.
    macro_rules! drive {
        ($conn:expr) => {{
            let conn = $conn;
            tokio::pin!(conn);
            tokio::select! {
                _ = conn.as_mut() => {}
                _ = stop.changed() => {
                    conn.as_mut().graceful_shutdown();
                    let _ = conn.await;
                }
            }
        }};
    }
    if http2 {
        let mut builder = http2::Builder::new(TokioExecutor::new());
        // A peer that stops answering pings is gone. The answer of one that reads a response
        // slowly waits behind the data already sent, so hyper's 20 s would cut it off.
        builder
            .timer(TokioTimer::new())
            .keep_alive_interval(timeout)
            .keep_alive_timeout(HEADERS_TIMEOUT);
        let silent = async {
            tokio::time::sleep(timeout).await;
            if asked.load(Ordering::Relaxed) {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            _ = async { drive!(builder.serve_connection(io, svc)) } => {}
            _ = silent => {}
        }
    } else {
        let mut builder = http1::Builder::new();
        // Closes the connection when the request head is not complete in time.
        builder.timer(TokioTimer::new());
        builder.header_read_timeout(timeout);
        builder.max_buf_size(MAX_HEAD);
        drive!(builder.serve_connection(io, svc));
    }
}

async fn handle(
    Conn {
        server,
        broker,
        peer,
    }: Conn,
    req: hyper::Request<Incoming>,
) -> Result<Response<Out>, Infallible> {
    let (parts, body) = req.into_parts();
    let deadline = server.deadline();
    let body = RequestBody::new(body, &parts, deadline);
    Ok(server
        .answer(&broker, parts, body, deadline, Some(peer))
        .await)
}

impl Server {
    /// When a request that starts now must be fully received.
    fn deadline(&self) -> Option<Instant> {
        (!self.request_timeout.is_zero()).then(|| Instant::now() + self.request_timeout)
    }

    /// Answers a request that a server of the application received.
    pub(crate) async fn serve<B>(
        &self,
        req: hyper::Request<B>,
        remote: Option<SocketAddr>,
    ) -> Response<Out>
    where
        B: hyper::body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        let broker = self
            .broker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        // Not started yet, or stopped.
        let Some(broker) = broker else {
            let err = service_unavailable();
            return build(error_response(Map::new(), HeaderMap::new(), &err));
        };
        let (parts, body) = req.into_parts();
        let deadline = self.deadline();
        let body = RequestBody::given(body, &parts, deadline);
        self.answer(&broker, parts, body, deadline, remote).await
    }

    /// Runs a request through the `rest` action.
    async fn answer(
        &self,
        broker: &ServiceBroker,
        mut parts: Parts,
        body: RequestBody,
        deadline: Option<Instant>,
        remote: Option<SocketAddr>,
    ) -> Response<Out> {
        if let Some(at) = deadline {
            parts.extensions.insert(Deadline(at));
        }
        let correlation: Option<std::sync::Arc<str>> = request_id(&parts.headers).map(Into::into);
        let id = self.next_id();
        let (reply, mut wait) = oneshot::channel();
        // A client that goes away drops this future: the job must not stay behind.
        let _waiting = Waiting(self, id);
        self.jobs.lock().unwrap_or_else(|e| e.into_inner()).insert(
            id,
            Job {
                parts,
                body,
                remote,
                reply,
            },
        );
        let mut opts = self.gateway.root_call_options();
        if opts.request_id.is_none() {
            opts.request_id = correlation;
        }
        let outcome = match broker
            .call_with(&self.action, json!({ "id": id }), opts)
            .await
        {
            // `rest` replies before it returns. No reply means that something else answered the
            // call, such as the `fallback` of the root options: waiting could take for ever.
            Ok(_) => wait.try_recv().map_err(|_| service_unavailable()),
            Err(err) => {
                self.take(id);
                Err(err)
            }
        };
        build(outcome.unwrap_or_else(|err| error_response(Map::new(), HeaderMap::new(), &err)))
    }
}

/// Takes the job of a request back out when the request ends before the `rest` action took it.
struct Waiting<'a>(&'a Server, u64);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.take(self.1);
    }
}

/// Longest request ID taken from a header.
const MAX_REQUEST_ID: usize = 128;

/// `x-correlation-id`, else `x-request-id`: the `requestID` of the root call. A value that is
/// not 1 to 128 bytes of visible ASCII is not taken (the broker makes one): the ID goes into
/// logs, metrics and the packets of every call of the request.
fn request_id(headers: &HeaderMap) -> Option<&str> {
    ["x-correlation-id", "x-request-id"]
        .iter()
        .filter_map(|h| headers.get(*h)?.to_str().ok())
        .find(|v| {
            (1..=MAX_REQUEST_ID).contains(&v.len()) && v.bytes().all(|b| b.is_ascii_graphic())
        })
}

/// A response body: whole bytes, or a file or stream read in chunks as the client takes them.
pub(crate) type Out = UnsyncBoxBody<Bytes, std::io::Error>;

const FILE_CHUNK: usize = 64 * 1024;

fn build(resp: Resp) -> Response<Out> {
    let body = match resp.body {
        Body::Bytes(bytes) => Full::new(bytes)
            .map_err(|never| match never {})
            .boxed_unsync(),
        Body::File(file, len) => StreamBody::new(file_frames(file, len)).boxed_unsync(),
        Body::Stream(stream) => StreamBody::new(stream_frames(stream)).boxed_unsync(),
        Body::Frames(frames) => StreamBody::new(frames).boxed_unsync(),
    };
    let mut out = Response::new(body);
    *out.status_mut() =
        StatusCode::from_u16(resp.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    *out.headers_mut() = resp.headers;
    if let Some(reason) = resp.reason.and_then(|r| ReasonPhrase::try_from(r).ok()) {
        out.extensions_mut().insert(reason);
    }
    out
}

/// `len` bytes of `file` as body frames, read one chunk at a time.
pub(crate) fn file_frames(
    file: tokio::fs::File,
    len: u64,
) -> impl futures_util::Stream<Item = std::io::Result<Frame<Bytes>>> + Send {
    futures_util::stream::unfold((file, len), |(mut file, left)| async move {
        if left == 0 {
            return None;
        }
        let mut buf = vec![0; FILE_CHUNK.min(usize::try_from(left).unwrap_or(FILE_CHUNK))];
        match tokio::io::AsyncReadExt::read(&mut file, &mut buf).await {
            // The file shrank since its size was read: end the body there.
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok(Frame::data(Bytes::from(buf))), (file, left - n as u64)))
            }
            Err(err) => Some((Err(err), (file, 0))),
        }
    })
}

/// The chunks of an action's reply stream as body frames; an error aborts the response.
pub(crate) fn stream_frames(
    stream: Stream,
) -> impl futures_util::Stream<Item = std::io::Result<Frame<Bytes>>> + Send {
    futures_util::stream::unfold(stream, |stream| async move {
        loop {
            let data = match stream.next().await? {
                Ok(Chunk::Bytes(bytes)) => Bytes::from(bytes),
                Ok(Chunk::Value(value)) => Bytes::from(to_json(&value)),
                Err(err) => return Some((Err(std::io::Error::other(err.to_string())), stream)),
            };
            // An empty chunk would end a chunked body.
            if !data.is_empty() {
                return Some((Ok(Frame::data(data)), stream));
            }
        }
    })
}

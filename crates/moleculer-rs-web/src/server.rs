// The HTTP listener. Every request runs through the local `rest` action, as moleculer-web's
// `api.rest`, so it gets a real context: meta, tracing and call options work as in Moleculer.

use std::{
    collections::HashMap,
    convert::Infallible,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use http_body_util::Full;
use hyper::{
    HeaderMap, Response, StatusCode, body::Incoming, ext::ReasonPhrase, http::request::Parts,
    server::conn::http1, service::service_fn,
};
use hyper_util::rt::TokioIo;
use moleculer_rs_core::{
    Action, CallOptions, Error, Map, Result, ServiceBroker, Value, Visibility, json,
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, watch},
    task::{JoinHandle, JoinSet},
};

use crate::{
    gateway::Gateway,
    response::{Resp, error_response},
    settings::Settings,
};

const ACCEPT_RETRY: Duration = Duration::from_millis(10);

/// A request waiting for the `rest` action.
struct Job {
    parts: Parts,
    body: Incoming,
    remote: SocketAddr,
    reply: oneshot::Sender<Resp>,
}

struct Running {
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
}

pub(crate) struct Server {
    gateway: Gateway,
    action: String,
    ip: String,
    port: u16,
    jobs: Mutex<HashMap<u64, Job>>,
    next: AtomicU64,
    running: Mutex<Option<Running>>,
    addr: Mutex<Option<SocketAddr>>,
}

impl Server {
    pub(crate) fn new(settings: &Settings) -> Arc<Self> {
        Arc::new(Self {
            gateway: Gateway::new(settings),
            action: format!("{}.rest", settings.name),
            ip: settings.ip.clone(),
            port: settings.port,
            jobs: Mutex::default(),
            next: AtomicU64::new(0),
            running: Mutex::default(),
            addr: Mutex::default(),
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
                        .rest(&ctx, job.parts, job.body, Some(job.remote))
                        .await;
                    let _ = job.reply.send(resp);
                }
                Ok(Value::Null)
            }
        })
        .visibility(Visibility::Protected)
        .timeout(Duration::ZERO)
    }

    fn take(&self, id: u64) -> Option<Job> {
        self.jobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id)
    }

    pub(crate) async fn start(self: Arc<Self>, broker: ServiceBroker) -> Result<()> {
        let listener = TcpListener::bind((self.ip.as_str(), self.port))
            .await
            .map_err(|e| {
                Error::server(format!("Server listening error on port {}: {e}", self.port))
            })?;
        let addr = listener.local_addr().ok();
        *self.addr.lock().unwrap_or_else(|e| e.into_inner()) = addr;
        if let Some(addr) = addr {
            tracing::info!("API Gateway listening on http://{addr}");
        }
        let (shutdown, stop) = watch::channel(false);
        let task = tokio::spawn(accept(listener, self.clone(), broker, stop));
        *self.running.lock().unwrap_or_else(|e| e.into_inner()) = Some(Running { shutdown, task });
        Ok(())
    }

    /// Stops accepting and waits for the open connections to finish their requests.
    pub(crate) async fn stop(&self) -> Result<()> {
        let running = self
            .running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(Running { shutdown, task }) = running {
            let _ = shutdown.send(true);
            let _ = task.await;
            tracing::info!("API Gateway stopped!");
        }
        Ok(())
    }
}

async fn accept(
    listener: TcpListener,
    server: Arc<Server>,
    broker: ServiceBroker,
    mut stop: watch::Receiver<bool>,
) {
    let mut conns = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            accepted = listener.accept() => {
                let Ok((stream, peer)) = accepted else {
                    tokio::time::sleep(ACCEPT_RETRY).await;
                    continue;
                };
                let (server, broker, mut stop) = (server.clone(), broker.clone(), stop.clone());
                conns.spawn(async move {
                    let svc = service_fn(move |req| handle(server.clone(), broker.clone(), req, peer));
                    let conn = http1::Builder::new().serve_connection(TokioIo::new(stream), svc);
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = conn.as_mut() => {}
                        _ = stop.changed() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = conn.await;
                        }
                    }
                });
            }
        }
    }
    while conns.join_next().await.is_some() {}
}

async fn handle(
    server: Arc<Server>,
    broker: ServiceBroker,
    req: hyper::Request<Incoming>,
    peer: SocketAddr,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let (parts, body) = req.into_parts();
    let id = server.next.fetch_add(1, Ordering::Relaxed);
    let (reply, wait) = oneshot::channel();
    server
        .jobs
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(
            id,
            Job {
                parts,
                body,
                remote: peer,
                reply,
            },
        );
    let outcome = match broker
        .call_with(&server.action, json!({ "id": id }), CallOptions::default())
        .await
    {
        Ok(_) => wait
            .await
            .map_err(|_| Error::server("The request was dropped")),
        Err(err) => {
            server.take(id);
            Err(err)
        }
    };
    Ok(build(outcome.unwrap_or_else(|err| {
        error_response(Map::new(), HeaderMap::new(), &err)
    })))
}

fn build(resp: Resp) -> Response<Full<Bytes>> {
    let mut out = Response::new(Full::new(resp.body));
    *out.status_mut() =
        StatusCode::from_u16(resp.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    *out.headers_mut() = resp.headers;
    if let Some(reason) = resp.reason.and_then(|r| ReasonPhrase::try_from(r).ok()) {
        out.extensions_mut().insert(reason);
    }
    out
}

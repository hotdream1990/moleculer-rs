//! NATS transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `nats` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/nats.js

use std::{
    fmt,
    path::PathBuf,
    str::FromStr,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
};

use futures_util::{FutureExt, StreamExt};
use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Error, Incoming, PacketType, Result, Subscription,
    Transporter,
};
use tokio::task::JoinHandle;

/// How long `disconnect` and `subscribe_balanced` wait for the server to take the pending messages.
const FLUSH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

const DEFAULT_MAX_PACKET_SIZE: usize = 16 * 1024 * 1024;

/// NATS transporter, wire-compatible with the Moleculer JS `NatsTransporter`.
///
/// `user:pass@` in the URL authenticates, as in JS; [`auth`](Self::auth) and
/// [`token`](Self::token) take precedence over it. A name without a colon (`token@host`) is a
/// token, as in the other NATS clients (Moleculer JS sends it as a user name); write `user:@host`
/// for a user with an empty password.
pub struct Nats {
    url: String,
    credentials: Option<(String, String)>,
    token: Option<String>,
    ca_file: Option<PathBuf>,
    client_cert: Option<PathBuf>,
    client_key: Option<PathBuf>,
    max_packet_size: usize,
    state: Arc<Mutex<Option<State>>>,
    cluster: Arc<Mutex<Option<Cluster>>>,
    /// Set on our own `disconnect`, so the client closing is not a lost connection. Each
    /// `connect` has its own: while the server is down, the client of an earlier one keeps trying.
    closing: Mutex<Arc<AtomicBool>>,
}

impl std::fmt::Debug for Nats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Nats")
            .field("max_packet_size", &self.max_packet_size)
            .finish_non_exhaustive()
    }
}

struct State {
    /// Shared, so a publish takes one reference instead of cloning the client.
    client: Arc<async_nats::Client>,
    incoming: Incoming,
    max_packet_size: usize,
    readers: Vec<JoinHandle<()>>,
    /// Readers of the queue-group subscriptions of `disable_balancer`.
    balanced: Vec<JoinHandle<()>>,
    /// Counts the `subscribe_balanced` calls: only the latest one keeps its readers.
    generation: u64,
}

impl Nats {
    /// Creates a transporter for `url`, e.g. `nats://localhost:4222`.
    /// Separate several servers with commas.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            credentials: None,
            token: None,
            ca_file: None,
            client_cert: None,
            client_key: None,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            state: Arc::default(),
            cluster: Arc::default(),
            closing: Mutex::default(),
        }
    }

    /// Authenticates with a user name and password.
    #[must_use]
    pub fn auth(mut self, user: impl Into<String>, pass: impl Into<String>) -> Self {
        self.credentials = Some((user.into(), pass.into()));
        self
    }

    /// Authenticates with a token.
    #[must_use]
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Trusts the PEM certificates in `path` and connects over TLS (JS `tls.ca`).
    #[must_use]
    pub fn tls_ca_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.ca_file = Some(path.into());
        self
    }

    /// PEM client certificate for TLS (JS `tls.cert`); needs [`tls_client_key`](Self::tls_client_key).
    #[must_use]
    pub fn tls_client_cert(mut self, path: impl Into<PathBuf>) -> Self {
        self.client_cert = Some(path.into());
        self
    }

    /// PEM private key of the client certificate (JS `tls.key`).
    #[must_use]
    pub fn tls_client_key(mut self, path: impl Into<PathBuf>) -> Self {
        self.client_key = Some(path.into());
        self
    }

    /// Largest incoming message to accept, in bytes (default 16 MiB, `0` means no limit). The
    /// client library has no such limit, so a larger message is dropped after it was received
    /// and reported as a `$transporter.error` event of type `messageTooLarge`; the server's own
    /// `max_payload` is what bounds it.
    #[must_use]
    pub fn max_packet_size(mut self, bytes: usize) -> Self {
        self.max_packet_size = bytes;
        self
    }

    /// The servers of the URL and the client options for authentication and TLS.
    /// As JS, the first user name and the first password found in the URLs are used.
    fn options(&self) -> Result<(async_nats::ConnectOptions, Vec<async_nats::ServerAddr>)> {
        let servers = self
            .url
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .map(async_nats::ServerAddr::from_str)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(nats_error)?;
        let mut options = async_nats::ConnectOptions::new();
        let user = servers
            .iter()
            .find_map(|s| s.username())
            .map(percent_decode);
        let pass = servers
            .iter()
            .find_map(|s| s.password())
            .map(percent_decode);
        if let Some((user, pass)) = self.credentials.clone() {
            options = options.user_and_password(user, pass);
        } else if let Some(user) = user {
            // The parsed address cannot tell `user:@` from `user@`, so this reads the text.
            if pass.is_none() && !self.url.split(',').any(has_password_field) {
                options = options.token(user);
            } else {
                options = options.user_and_password(user, pass.unwrap_or_default());
            }
        }
        if let Some(token) = self.token.clone() {
            options = options.token(token);
        }
        if let Some(ca) = &self.ca_file {
            options = options.add_root_certificates(ca.clone());
        }
        match (&self.client_cert, &self.client_key) {
            (Some(cert), Some(key)) => {
                options = options.add_client_certificate(cert.clone(), key.clone());
            }
            (None, None) => {}
            _ => {
                return Err(nats_error(
                    "tls_client_cert and tls_client_key must be set together",
                ));
            }
        }
        Ok((options, servers))
    }

    fn state(&self) -> MutexGuard<'_, Option<State>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Transporter for Nats {
    fn attach(&self, cluster: Cluster) {
        *self.cluster.lock().unwrap_or_else(|e| e.into_inner()) = Some(cluster);
    }

    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let cluster = self.cluster.clone();
        let closing = Arc::new(AtomicBool::new(false));
        *self.closing.lock().unwrap_or_else(|e| e.into_inner()) = closing.clone();
        let setup = self.options();
        let max = self.max_packet_size;
        Box::pin(async move {
            let reporter = cluster.clone();
            let result = async {
                let (options, servers) = setup?;
                // The client reconnects and resubscribes by itself; only report it to the broker.
                let down = Arc::new(AtomicBool::new(false));
                let options = options.event_callback(move |event| {
                    let (cluster, closing, down) = (cluster.clone(), closing.clone(), down.clone());
                    async move {
                        if closing.load(Ordering::Acquire) {
                            return;
                        }
                        let cluster = cluster.lock().unwrap_or_else(|e| e.into_inner()).clone();
                        let Some(cluster) = cluster else { return };
                        match event {
                            async_nats::Event::Disconnected => {
                                down.store(true, Ordering::Release);
                                cluster.connection_lost();
                            }
                            async_nats::Event::Connected if down.swap(false, Ordering::AcqRel) => {
                                cluster.reconnected();
                            }
                            _ => {}
                        }
                    }
                });
                let client = options.connect(servers).await.map_err(nats_error)?;
                let mut readers = Vec::with_capacity(subscriptions.len());
                let (mut responses, mut disconnects) = (None, None);
                for Subscription { topic, kind } in subscriptions {
                    let subscriber = client.subscribe(topic).await.map_err(nats_error)?;
                    match kind {
                        PacketType::Response => responses = Some(subscriber),
                        PacketType::Disconnect => disconnects = Some(subscriber),
                        _ => {
                            let limit = Limit::new(max, &reporter);
                            readers.push(read(subscriber, kind, incoming.clone(), limit));
                        }
                    }
                }
                let limit = Limit::new(max, &reporter);
                match (responses, disconnects) {
                    (Some(responses), Some(disconnects)) => {
                        let incoming = incoming.clone();
                        readers.push(read_replies(responses, disconnects, incoming, limit));
                    }
                    // One without the other has no order to keep.
                    (Some(subscriber), None) => {
                        let kind = PacketType::Response;
                        readers.push(read(subscriber, kind, incoming.clone(), limit));
                    }
                    (None, Some(subscriber)) => {
                        let kind = PacketType::Disconnect;
                        readers.push(read(subscriber, kind, incoming.clone(), limit));
                    }
                    (None, None) => {}
                }
                // Subscriptions must reach the server before the first DISCOVER goes out.
                client.flush().await.map_err(nats_error)?;
                let state = State {
                    client: Arc::new(client),
                    incoming,
                    max_packet_size: max,
                    readers,
                    balanced: Vec::new(),
                    generation: 0,
                };
                *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(state);
                Ok(())
            }
            .await;
            if let Err(err) = &result {
                let cluster = reporter.lock().unwrap_or_else(|e| e.into_inner()).clone();
                if let Some(cluster) = cluster {
                    cluster.transporter_error(err);
                }
            }
            result
        })
    }

    fn balances(&self) -> bool {
        true
    }

    /// Queue subscriptions, as the JS `subscribeBalancedRequest` / `subscribeBalancedEvent`.
    fn subscribe_balanced(
        &self,
        subscriptions: Vec<BalancedSubscription>,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let cluster = self.cluster.clone();
        let current = self.state().as_mut().map(|s| {
            for reader in s.balanced.drain(..) {
                reader.abort();
            }
            s.generation += 1;
            let client = s.client.clone();
            (client, s.incoming.clone(), s.max_packet_size, s.generation)
        });
        Box::pin(async move {
            let Some((client, incoming, max, generation)) = current else {
                return Ok(());
            };
            let mut readers = Vec::with_capacity(subscriptions.len());
            for BalancedSubscription { topic, queue, kind } in subscriptions {
                // Moleculer's `**` wildcard is `>` in NATS.
                let topic = match topic.find("**") {
                    Some(at) => format!("{}>", &topic[..at]),
                    None => topic,
                };
                let subscriber = client
                    .queue_subscribe(topic, queue)
                    .await
                    .map_err(nats_error)?;
                let limit = Limit::new(max, &cluster);
                readers.push(read(subscriber, kind, incoming.clone(), limit));
            }
            // Before the flush, which waits as long as the server is down. A newer call or a
            // disconnect may have come meanwhile: then these subscriptions must not stay.
            match slot.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
                Some(s) if Arc::ptr_eq(&s.client, &client) && s.generation == generation => {
                    s.balanced = readers;
                }
                _ => readers.iter().for_each(JoinHandle::abort),
            }
            // `stop` waits for this call. On a timeout the client still has the subscriptions
            // and sends them when it is connected again, ahead of anything published later.
            match tokio::time::timeout(FLUSH_TIMEOUT, client.flush()).await {
                Ok(result) => result.map_err(nats_error),
                Err(_) => Ok(()),
            }
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let client = self.state().as_ref().map(|s| s.client.clone());
        Box::pin(async move {
            let client =
                client.ok_or_else(|| Error::server("NATS transporter is not connected"))?;
            client.publish(topic, data.into()).await.map_err(nats_error)
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        self.closing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .store(true, Ordering::Release);
        let state = self.state().take();
        Box::pin(async move {
            let Some(state) = state else { return Ok(()) };
            // While the server is down the flush would wait for it forever.
            let flushed = tokio::time::timeout(FLUSH_TIMEOUT, state.client.flush()).await;
            for reader in state.readers.into_iter().chain(state.balanced) {
                reader.abort();
            }
            match flushed {
                Ok(result) => result.map_err(nats_error),
                Err(_) => Err(nats_error("flush timed out, the server is not reachable")),
            }
        })
    }
}

/// The size limit of a reader and where to report a message above it.
struct Limit {
    max: usize,
    cluster: Arc<Mutex<Option<Cluster>>>,
}

impl Limit {
    fn new(max: usize, cluster: &Arc<Mutex<Option<Cluster>>>) -> Self {
        Self {
            max,
            cluster: cluster.clone(),
        }
    }

    /// Whether a message of `size` bytes is over the limit; it is then reported.
    fn exceeded(&self, subject: &str, size: usize) -> bool {
        if self.max == 0 || size <= self.max {
            return false;
        }
        let cluster = self
            .cluster
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(cluster) = cluster {
            cluster.transporter_error_of(
                "messageTooLarge",
                &format!(
                    "message on {subject} dropped: {size} bytes, max_packet_size {}",
                    self.max
                ),
            );
        }
        true
    }
}

/// One task for `RES` and `DISCONNECT`: a node answers and then says goodbye, and the goodbye
/// read first would fail a call that has its answer. The client queues messages in the order
/// the server sends them, so what is queued when a `DISCONNECT` is read goes first.
fn read_replies(
    mut responses: async_nats::Subscriber,
    mut disconnects: async_nats::Subscriber,
    incoming: Incoming,
    limit: Limit,
) -> JoinHandle<()> {
    // The queue of a subscription holds no more (the default `subscription_capacity`), so this
    // is enough even when responses never stop coming.
    const QUEUE: usize = 64 * 1024;
    let deliver = move |kind, msg: async_nats::Message| {
        if !limit.exceeded(&msg.subject, msg.payload.len()) {
            incoming(kind, &msg.payload);
        }
    };
    tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(msg) = responses.next() => deliver(PacketType::Response, msg),
                Some(goodbye) = disconnects.next() => {
                    for _ in 0..QUEUE {
                        // Unconstrained: out of budget would look like an empty queue.
                        let queued = tokio::task::unconstrained(responses.next()).now_or_never();
                        let Some(Some(msg)) = queued else { break };
                        deliver(PacketType::Response, msg);
                    }
                    deliver(PacketType::Disconnect, goodbye);
                }
                else => break,
            }
        }
    })
}

/// Hands every message of `subscriber` to `incoming`, except those above the limit.
fn read(
    mut subscriber: async_nats::Subscriber,
    kind: PacketType,
    incoming: Incoming,
    limit: Limit,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(msg) = subscriber.next().await {
            if limit.exceeded(&msg.subject, msg.payload.len()) {
                continue;
            }
            incoming(kind, &msg.payload);
        }
    })
}

fn nats_error(err: impl fmt::Display) -> Error {
    Error::server(format!("NATS: {err}"))
}

/// Whether the user info of the URL has a `:`, even with nothing after it.
fn has_password_field(url: &str) -> bool {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    authority
        .rsplit_once('@')
        .is_some_and(|(user_info, _)| user_info.contains(':'))
}

/// `%40` to `@`: user info of a URL is percent-encoded.
fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let hex = bytes
            .get(at + 1..at + 3)
            .filter(|h| h.iter().all(u8::is_ascii_hexdigit))
            .and_then(|h| u8::from_str_radix(std::str::from_utf8(h).ok()?, 16).ok());
        match (bytes[at], hex) {
            (b'%', Some(byte)) => {
                out.push(byte);
                at += 3;
            }
            (byte, _) => {
                out.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

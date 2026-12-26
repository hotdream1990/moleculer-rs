//! MQTT transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! It is a crate of its own: add `moleculer-rs-transporter-mqtt` next to `moleculer-rs`.

// Ported from moleculerjs/moleculer src/transporters/mqtt.js

#[cfg(feature = "tls")]
mod tls;

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use moleculer_rs_core::{BoxFuture, Cluster, Error, Incoming, Result, Subscription, Transporter};
use rumqttc::{AsyncClient, Event, EventLoop, MqttOptions, Packet, QoS, SubscribeReasonCode};
use tokio::task::JoinHandle;

/// The largest packet MQTT can carry (its remaining length field has 4 bytes of 7 bits).
const MQTT_MAX_PACKET_SIZE: usize = 256 * 1024 * 1024;
const DEFAULT_MAX_PACKET_SIZE: usize = 16 * 1024 * 1024;
const RECONNECT_DELAY: Duration = Duration::from_secs(1);
const DISCONNECT_WAIT: Duration = Duration::from_secs(2);

/// MQTT transporter, wire-compatible with the Moleculer JS `MqttTransporter`
/// (QoS 0 and topic separator `.` unless set).
///
/// `user:pass@` in the URL authenticates; [`credentials`](Self::credentials) takes precedence.
pub struct Mqtt {
    url: String,
    qos: u8,
    separator: String,
    credentials: Option<(String, String)>,
    max_packet_size: usize,
    #[cfg(feature = "tls")]
    tls: tls::Tls,
    state: Arc<Mutex<Option<State>>>,
    cluster: Arc<Mutex<Option<Cluster>>>,
}

impl std::fmt::Debug for Mqtt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mqtt")
            .field("qos", &self.qos)
            .field("max_packet_size", &self.max_packet_size)
            .finish_non_exhaustive()
    }
}

struct State {
    client: AsyncClient,
    task: JoinHandle<()>,
    qos: QoS,
    separator: Option<Arc<Separator>>,
}

/// What JS `topicSeparator` changes: `PREFIX.CMD.node` becomes `PREFIX<text>CMD<text>node`.
struct Separator {
    prefix: String,
    text: String,
}

impl Separator {
    fn apply(&self, topic: &str) -> String {
        let (prefix, text) = (&self.prefix, &self.text);
        let Some(rest) = topic
            .strip_prefix(prefix.as_str())
            .and_then(|r| r.strip_prefix('.'))
        else {
            return topic.to_owned();
        };
        match rest.split_once('.') {
            Some((cmd, node)) => format!("{prefix}{text}{cmd}{text}{node}"),
            None => format!("{prefix}{text}{rest}"),
        }
    }
}

/// Everything `connect` needs, built before it goes async.
struct Setup {
    options: MqttOptions,
    qos: QoS,
    separator: Option<Arc<Separator>>,
}

impl Mqtt {
    /// Creates a transporter for `url`, e.g. `mqtt://localhost:1883`.
    /// With the `tls` feature `mqtts://` and `ssl://` URLs are accepted.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            qos: 0,
            separator: ".".into(),
            credentials: None,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            #[cfg(feature = "tls")]
            tls: tls::Tls::default(),
            state: Arc::default(),
            cluster: Arc::default(),
        }
    }

    /// Trusts the PEM certificates in `path` instead of the native roots (JS `ca`;
    /// `mqtts://` only).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.ca = Some(path.into());
        self
    }

    /// PEM client certificate (JS `cert`); needs [`tls_client_key`](Self::tls_client_key).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_client_cert(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.cert = Some(path.into());
        self
    }

    /// PEM private key of the client certificate (JS `key`).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_client_key(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.key = Some(path.into());
        self
    }

    /// QoS of publishes and subscriptions: 0, 1 or 2 (JS `qos`, default 0).
    /// With 1 or 2, publishes not yet acknowledged when the connection drops are not sent
    /// again after the reconnect (the session is clean).
    #[must_use]
    pub fn qos(mut self, qos: u8) -> Self {
        self.qos = qos;
        self
    }

    /// Separator of the topic parts (JS `topicSeparator`, default `.`), applied to every
    /// topic the transporter builds.
    #[must_use]
    pub fn topic_separator(mut self, separator: impl Into<String>) -> Self {
        self.separator = separator.into();
        self
    }

    /// Authenticates with a user name and password.
    #[must_use]
    pub fn credentials(mut self, user: impl Into<String>, pass: impl Into<String>) -> Self {
        self.credentials = Some((user.into(), pass.into()));
        self
    }

    /// Largest incoming packet to accept, in bytes (default 16 MiB, `0` means the MQTT
    /// maximum of 256 MiB). The client library closes the connection on a larger packet and
    /// then reconnects, so the message is dropped (logged at warn).
    #[must_use]
    pub fn max_packet_size(mut self, bytes: usize) -> Self {
        self.max_packet_size = bytes;
        self
    }

    fn setup(&self, cluster: Option<&Cluster>) -> Result<Setup> {
        let qos = match self.qos {
            0 => QoS::AtMostOnce,
            1 => QoS::AtLeastOnce,
            2 => QoS::ExactlyOnce,
            other => return Err(mqtt_error(format!("qos must be 0, 1 or 2, not {other}"))),
        };
        let separator = (self.separator != ".").then(|| {
            let namespace = cluster.map(Cluster::namespace).unwrap_or_default();
            let prefix = match namespace.as_str() {
                "" => "MOL".to_owned(),
                ns => format!("MOL-{ns}"),
            };
            Arc::new(Separator {
                prefix,
                text: self.separator.clone(),
            })
        });
        Ok(Setup {
            options: self.options()?,
            qos,
            separator,
        })
    }

    fn options(&self) -> Result<MqttOptions> {
        #[cfg(not(feature = "tls"))]
        if matches!(scheme(&self.url).as_str(), "mqtts" | "ssl") {
            return Err(mqtt_error(
                "mqtts:// and ssl:// URLs need the `tls` feature of moleculer-rs-transporter-mqtt",
            ));
        }
        let mut options = MqttOptions::parse_url(client_url(&self.url)).map_err(mqtt_error)?;
        // rumqttc keeps the user info percent-encoded.
        if let Some(login) = options.credentials() {
            options.set_credentials(
                percent_decode(&login.username),
                percent_decode(&login.password),
            );
        }
        if let Some((user, pass)) = &self.credentials {
            options.set_credentials(user.clone(), pass.clone());
        }
        // Only a TLS URL (`mqtts://`, `ssl://`) takes the options; on `mqtt://` they would
        // be dropped and the connection would go out in plaintext.
        #[cfg(feature = "tls")]
        if self.tls.is_set() {
            if !matches!(options.transport(), rumqttc::Transport::Tls(_)) {
                return Err(mqtt_error(
                    "TLS options are set but the URL is not mqtts:// or ssl://",
                ));
            }
            if let Some(config) = self.tls.client_config()? {
                options.set_transport(rumqttc::Transport::tls_with_config(
                    rumqttc::TlsConfiguration::Rustls(config),
                ));
            }
        }
        let incoming = match self.max_packet_size {
            0 => MQTT_MAX_PACKET_SIZE,
            bytes => bytes,
        };
        options.set_max_packet_size(incoming, MQTT_MAX_PACKET_SIZE);
        Ok(options)
    }

    fn state(&self) -> MutexGuard<'_, Option<State>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Transporter for Mqtt {
    fn attach(&self, cluster: Cluster) {
        *self.cluster.lock().unwrap_or_else(|e| e.into_inner()) = Some(cluster);
    }

    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let cluster = self
            .cluster
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let setup = self.setup(cluster.as_ref());
        Box::pin(async move {
            let reporter = cluster.clone();
            let result = async {
                let Setup {
                    options,
                    qos,
                    separator,
                } = setup?;
                let subscriptions: Vec<Subscription> = match &separator {
                    Some(sep) => subscriptions
                        .into_iter()
                        .map(|s| Subscription {
                            topic: sep.apply(&s.topic),
                            kind: s.kind,
                        })
                        .collect(),
                    None => subscriptions,
                };
                let (client, mut events) = AsyncClient::new(options, 256);
                // The subscriptions are confirmed by the broker before the first DISCOVER.
                wait_for(&mut events, |p| matches!(p, Packet::ConnAck(_))).await?;
                subscribe_all(&client, &subscriptions, qos).await?;
                // The broker acknowledges in the order of the subscribes.
                for Subscription { topic, .. } in &subscriptions {
                    let ack = wait_for(&mut events, |p| matches!(p, Packet::SubAck(_))).await?;
                    if refused(&ack) {
                        return Err(mqtt_error(format!(
                            "the broker refused to subscribe {topic}"
                        )));
                    }
                }
                let kinds: HashMap<_, _> = subscriptions
                    .iter()
                    .map(|s| (s.topic.clone(), s.kind))
                    .collect();
                let task = tokio::spawn(run(
                    client.clone(),
                    events,
                    subscriptions,
                    kinds,
                    incoming,
                    cluster,
                    qos,
                ));
                *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(State {
                    client,
                    task,
                    qos,
                    separator,
                });
                Ok(())
            }
            .await;
            if let (Err(err), Some(cluster)) = (&result, &reporter) {
                cluster.transporter_error(err);
            }
            result
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let sent = self
            .state()
            .as_ref()
            .map(|s| (s.client.clone(), s.qos, s.separator.clone()));
        Box::pin(async move {
            let (client, qos, separator) =
                sent.ok_or_else(|| Error::server("MQTT transporter is not connected"))?;
            let topic = match separator {
                Some(sep) => sep.apply(&topic),
                None => topic,
            };
            client
                .publish(topic, qos, false, data)
                .await
                .map_err(mqtt_error)
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        let state = self.state().take();
        Box::pin(async move {
            if let Some(State {
                client, mut task, ..
            }) = state
            {
                if client.disconnect().await.is_ok() {
                    let _ = tokio::time::timeout(DISCONNECT_WAIT, &mut task).await;
                }
                task.abort();
            }
            Ok(())
        })
    }
}

/// Polls the event loop, dispatching messages and re-subscribing after reconnects.
async fn run(
    client: AsyncClient,
    mut events: EventLoop,
    subscriptions: Vec<Subscription>,
    kinds: HashMap<String, moleculer_rs_core::PacketType>,
    incoming: Incoming,
    cluster: Option<Cluster>,
    qos: QoS,
) {
    let mut down = false;
    loop {
        match events.poll().await {
            Ok(Event::Incoming(Packet::Publish(msg))) => {
                if let Some(kind) = kinds.get(&msg.topic) {
                    incoming(*kind, &msg.payload);
                }
            }
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                if let Err(err) = subscribe_all(&client, &subscriptions, qos).await {
                    tracing::warn!(%err, "MQTT resubscribe failed");
                    if let Some(cluster) = &cluster {
                        cluster.transporter_error(&err);
                    }
                }
                if down {
                    down = false;
                    if let Some(cluster) = &cluster {
                        cluster.reconnected();
                    }
                }
            }
            Ok(Event::Incoming(ack @ Packet::SubAck(_))) if refused(&ack) => {
                let err = mqtt_error("the broker refused a subscription after the reconnect");
                tracing::warn!(%err, "MQTT resubscribe failed");
                if let Some(cluster) = &cluster {
                    cluster.transporter_error(&err);
                }
            }
            Ok(Event::Outgoing(rumqttc::Outgoing::Disconnect)) => return,
            Ok(_) => {}
            Err(err) => {
                tracing::warn!(%err, "MQTT connection error");
                if let Some(cluster) = &cluster {
                    cluster.transporter_error(&err);
                }
                if !down {
                    down = true;
                    if let Some(cluster) = &cluster {
                        cluster.connection_lost();
                    }
                }
                tokio::time::sleep(RECONNECT_DELAY).await;
            }
        }
    }
}

async fn subscribe_all(
    client: &AsyncClient,
    subscriptions: &[Subscription],
    qos: QoS,
) -> Result<()> {
    for s in subscriptions {
        client.subscribe(&s.topic, qos).await.map_err(mqtt_error)?;
    }
    Ok(())
}

/// Whether a SUBACK carries the failure code (0x80), as for a topic the ACL forbids.
fn refused(packet: &Packet) -> bool {
    matches!(packet, Packet::SubAck(ack)
        if ack.return_codes.contains(&SubscribeReasonCode::Failure))
}

async fn wait_for(events: &mut EventLoop, want: impl Fn(&Packet) -> bool) -> Result<Packet> {
    loop {
        if let Event::Incoming(packet) = events.poll().await.map_err(mqtt_error)?
            && want(&packet)
        {
            return Ok(packet);
        }
    }
}

/// Lower-case scheme of `url`, empty if there is none.
#[cfg(not(feature = "tls"))]
fn scheme(url: &str) -> String {
    url.split_once("://")
        .map(|(scheme, _)| scheme.to_ascii_lowercase())
        .unwrap_or_default()
}

/// `rumqttc` needs a client id in the URL; add a random one if missing.
fn client_url(url: &str) -> String {
    if url.contains("client_id=") {
        return url.to_owned();
    }
    let sep = if url.contains('?') { '&' } else { '?' };
    format!("{url}{sep}client_id=moleculer-{:016x}", fastrand::u64(..))
}

fn mqtt_error(err: impl fmt::Display) -> Error {
    Error::server(format!("MQTT: {err}"))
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

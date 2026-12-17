//! MQTT transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `mqtt` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/mqtt.js

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use moleculer_rs_core::{BoxFuture, Cluster, Error, Incoming, Result, Subscription, Transporter};
use rumqttc::{AsyncClient, Event, EventLoop, MqttOptions, Packet, QoS};
use tokio::task::JoinHandle;

const MAX_PACKET_SIZE: usize = 256 * 1024 * 1024;
const RECONNECT_DELAY: Duration = Duration::from_secs(1);
const DISCONNECT_WAIT: Duration = Duration::from_secs(2);

/// MQTT transporter, wire-compatible with the Moleculer JS `MqttTransporter` (QoS 0).
pub struct Mqtt {
    url: String,
    #[cfg(feature = "tls")]
    ca_file: Option<std::path::PathBuf>,
    state: Arc<Mutex<Option<State>>>,
    cluster: Arc<Mutex<Option<Cluster>>>,
}

struct State {
    client: AsyncClient,
    task: JoinHandle<()>,
}

impl Mqtt {
    /// Creates a transporter for `url`, e.g. `mqtt://localhost:1883`.
    /// With the `tls` feature `mqtts://` and `ssl://` URLs are accepted.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            #[cfg(feature = "tls")]
            ca_file: None,
            state: Arc::default(),
            cluster: Arc::default(),
        }
    }

    /// Trusts the PEM certificates in `path` instead of the native roots (`mqtts://` only).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.ca_file = Some(path.into());
        self
    }

    fn options(&self) -> Result<MqttOptions> {
        let mut options = MqttOptions::parse_url(client_url(&self.url)).map_err(mqtt_error)?;
        #[cfg(feature = "tls")]
        if let Some(path) = &self.ca_file {
            let ca = std::fs::read(path)
                .map_err(|e| Error::server(format!("MQTT: read {}: {e}", path.display())))?;
            options.set_transport(rumqttc::Transport::tls(ca, None, None));
        }
        options.set_max_packet_size(MAX_PACKET_SIZE, MAX_PACKET_SIZE);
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
        let options = self.options();
        let cluster = self
            .cluster
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Box::pin(async move {
            let options = options?;
            let (client, mut events) = AsyncClient::new(options, 256);
            // The subscriptions are confirmed by the broker before the first DISCOVER.
            wait_for(&mut events, |p| matches!(p, Packet::ConnAck(_))).await?;
            subscribe_all(&client, &subscriptions).await?;
            for _ in &subscriptions {
                wait_for(&mut events, |p| matches!(p, Packet::SubAck(_))).await?;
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
            ));
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(State { client, task });
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let client = self.state().as_ref().map(|s| s.client.clone());
        Box::pin(async move {
            let client =
                client.ok_or_else(|| Error::server("MQTT transporter is not connected"))?;
            client
                .publish(topic, QoS::AtMostOnce, false, data)
                .await
                .map_err(mqtt_error)
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        let state = self.state().take();
        Box::pin(async move {
            if let Some(State { client, mut task }) = state {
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
                if let Err(err) = subscribe_all(&client, &subscriptions).await {
                    tracing::warn!(%err, "MQTT resubscribe failed");
                }
                if down {
                    down = false;
                    if let Some(cluster) = &cluster {
                        cluster.reconnected();
                    }
                }
            }
            Ok(Event::Outgoing(rumqttc::Outgoing::Disconnect)) => return,
            Ok(_) => {}
            Err(err) => {
                tracing::warn!(%err, "MQTT connection error");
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

async fn subscribe_all(client: &AsyncClient, subscriptions: &[Subscription]) -> Result<()> {
    for s in subscriptions {
        client
            .subscribe(&s.topic, QoS::AtMostOnce)
            .await
            .map_err(mqtt_error)?;
    }
    Ok(())
}

async fn wait_for(events: &mut EventLoop, want: impl Fn(&Packet) -> bool) -> Result<()> {
    loop {
        if let Event::Incoming(packet) = events.poll().await.map_err(mqtt_error)?
            && want(&packet)
        {
            return Ok(());
        }
    }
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

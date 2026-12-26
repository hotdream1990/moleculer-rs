//! TCP transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Nodes talk directly and find each other with a gossip protocol, so no broker is needed.
//! Enable it with the `tcp` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/tcp.js

mod frame;
mod gossip;
mod options;
mod peers;
mod reader;
mod socket;
mod udp;
mod writer;

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use moleculer_rs_core::{BoxFuture, Cluster, Error, Incoming, Result, Subscription, Transporter};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle, time::Instant};

pub use options::TcpOptions;

use crate::{frame::Kind, gossip::Gossip, reader::Reader, writer::Writer};

/// TCP transporter, wire-compatible with the Moleculer JS `TcpTransporter`.
pub struct Tcp {
    options: TcpOptions,
    cluster: Mutex<Option<Cluster>>,
    running: Arc<Mutex<Option<Running>>>,
}

impl std::fmt::Debug for Tcp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tcp")
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

struct Running {
    writer: Arc<Writer>,
    prefix: String,
    shutdown: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Default for Tcp {
    fn default() -> Self {
        Self::new(TcpOptions::default())
    }
}

impl Tcp {
    /// Creates a transporter.
    pub fn new(options: TcpOptions) -> Self {
        Self {
            options,
            cluster: Mutex::default(),
            running: Arc::default(),
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl Transporter for Tcp {
    fn discovery(&self) -> bool {
        true
    }

    fn attach(&self, cluster: Cluster) {
        *lock(&self.cluster) = Some(cluster);
    }

    fn connect(&self, _: Vec<Subscription>, incoming: Incoming) -> BoxFuture<Result<()>> {
        let (options, cluster) = (self.options.clone(), lock(&self.cluster).clone());
        let slot = self.running.clone();
        Box::pin(async move {
            let cluster = cluster.ok_or_else(|| Error::server("TCP transporter has no cluster"))?;
            let started = start(options, cluster.clone(), incoming).await;
            let running = started.inspect_err(|err| cluster.transporter_error(err))?;
            *lock(&slot) = Some(running);
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let target = lock(&self.running)
            .as_ref()
            .map(|r| (r.writer.clone(), r.prefix.clone()));
        Box::pin(async move {
            let Some((writer, prefix)) = target else {
                return Err(Error::server("TCP transporter is not connected"));
            };
            // `MOL[-ns].CMD.nodeID`: node IDs may contain dots, the command doesn't.
            let target = topic
                .strip_prefix(&prefix)
                .and_then(|rest| rest.strip_prefix('.'))
                .and_then(|rest| rest.split_once('.'))
                .and_then(|(cmd, node)| Some((Kind::from_command(cmd)?, node)));
            let Some((kind, node)) = target.filter(|(_, node)| !node.is_empty()) else {
                return Ok(());
            };
            let sent = writer.send(node, kind, &data).await;
            sent.map_err(|err| Error::server(format!("TCP: {err}")))
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        let running = lock(&self.running).take();
        Box::pin(async move {
            let Some(running) = running else {
                return Ok(());
            };
            let _ = running.shutdown.send(true);
            for task in running.tasks {
                let _ = task.await;
            }
            running.writer.close().await;
            Ok(())
        })
    }
}

async fn start(options: TcpOptions, cluster: Cluster, incoming: Incoming) -> Result<Running> {
    let mut port = options.port;
    for endpoint in options::endpoints(&options.urls)? {
        if endpoint.node_id == cluster.node_id() {
            if port == 0 {
                port = endpoint.port;
            }
        } else {
            cluster.add_offline_node(&endpoint.node_id, &endpoint.host, endpoint.port);
        }
    }

    let listener = match options.bind_address.as_deref().map(str::trim) {
        Some(address) if !address.is_empty() => TcpListener::bind((address, port))
            .await
            .map_err(tcp_error)?,
        _ => match socket::listen_dual_stack(port) {
            Ok(listener) => listener,
            Err(_) => TcpListener::bind(("0.0.0.0", port))
                .await
                .map_err(tcp_error)?,
        },
    };
    let port = listener.local_addr().map_err(tcp_error)?.port();
    cluster.set_local_port(port);
    tracing::info!(port, "TCP server is listening");

    let prefix = match cluster.namespace().as_str() {
        "" => "MOL".to_owned(),
        ns => format!("MOL-{ns}"),
    };
    let (shutdown, signal) = watch::channel(false);
    let writer = Arc::new(Writer::new(
        cluster.clone(),
        options.max_connections.max(1),
        options.use_hostname,
    ));
    let gossip = Gossip::new(cluster.clone(), writer.clone(), options.max_nodes);
    let reader = Arc::new(Reader {
        cluster: cluster.clone(),
        gossip: gossip.clone(),
        incoming,
        max_packet_size: options.max_packet_size,
        read_timeout: options.read_timeout,
        max_connections: options.max_incoming_connections,
    });
    let mut tasks = vec![tokio::spawn(reader.serve(listener, signal.clone()))];
    tasks.push(tokio::spawn(gossip_timer(
        gossip,
        options.gossip_period,
        signal.clone(),
    )));
    if options.udp_discovery {
        match discovery(&options, cluster, port) {
            Ok(discovery) => tasks.push(tokio::spawn(discovery.run(signal))),
            Err(err) => tracing::warn!(%err, "unable to start UDP discovery"),
        }
    }
    Ok(Running {
        writer,
        prefix,
        shutdown,
        tasks,
    })
}

fn discovery(
    options: &TcpOptions,
    cluster: Cluster,
    tcp_port: u16,
) -> std::io::Result<udp::Discovery> {
    let ipv4 = |text: &str| {
        text.trim()
            .parse::<Ipv4Addr>()
            .map_err(std::io::Error::other)
    };
    let multicast = Some(options.udp_multicast.as_str())
        .filter(|group| !group.trim().is_empty())
        .map(ipv4)
        .transpose()?;
    let interfaces = match &options.udp_bind_address {
        Some(address) => vec![ipv4(address)?],
        None => udp::interfaces(),
    };
    let udp_port = Some(options.udp_port)
        .filter(|port| *port != 0)
        .unwrap_or(4445);
    let at_port = |ip: Ipv4Addr| SocketAddr::from((ip, udp_port));
    let broadcast = options
        .udp_broadcast
        .iter()
        .map(|address| ipv4(address).map(at_port))
        .collect::<std::io::Result<Vec<_>>>()?;
    let socket = udp::bind(udp_port)?;
    let interfaces = match multicast {
        Some(group) => udp::join(&socket, group, interfaces, options.udp_multicast_ttl),
        None => Vec::new(),
    };
    let multicast = multicast.filter(|_| !interfaces.is_empty()).map(at_port);
    if multicast.is_none() && broadcast.is_empty() {
        return Err(std::io::Error::other(
            "no usable multicast group or broadcast address",
        ));
    }
    Ok(udp::Discovery {
        socket,
        cluster,
        multicast,
        interfaces,
        broadcast,
        tcp_port,
        period: options.udp_period.max(Duration::from_secs(1)),
        max_announcements: options.udp_max_discovery,
        max_nodes: options.max_nodes,
    })
}

async fn gossip_timer(gossip: Gossip, period: Duration, mut shutdown: watch::Receiver<bool>) {
    let period = period.max(Duration::from_secs(1));
    let mut timer = tokio::time::interval_at(Instant::now() + period, period);
    loop {
        tokio::select! {
            _ = timer.tick() => gossip.send_request(),
            _ = shutdown.changed() => break,
        }
    }
}

fn tcp_error(err: std::io::Error) -> Error {
    Error::server(format!("TCP: {err}"))
}

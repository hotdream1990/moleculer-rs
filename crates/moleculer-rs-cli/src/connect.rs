//! Builds the CLI node and joins the cluster.

use std::time::Duration;

use clap::{Args, ValueEnum};
use moleculer_rs::{BrokerBuilder, BrokerOptions, Serializer, ServiceBroker, tcp::TcpOptions};

/// Serializer names, as in Moleculer.
#[derive(Clone, Copy, ValueEnum)]
pub enum SerializerName {
    Json,
    Jsonext,
    Msgpack,
    Notepack,
    Cbor,
}

impl SerializerName {
    fn serializer(self) -> Serializer {
        match self {
            Self::Json => Serializer::Json,
            Self::Jsonext => Serializer::JsonExt,
            Self::Msgpack | Self::Notepack => Serializer::MsgPack,
            Self::Cbor => Serializer::Cbor,
        }
    }
}

/// Connection options shared by every command.
#[derive(Args, Clone)]
pub struct ConnectOpts {
    /// Transporter URL; the scheme picks the transporter.
    #[arg(long, global = true, default_value = "nats://127.0.0.1:4222")]
    pub transporter: String,
    /// Moleculer namespace.
    #[arg(long, global = true, default_value = "")]
    pub namespace: String,
    /// Packet serializer.
    #[arg(long, global = true, value_enum, default_value = "json")]
    pub serializer: SerializerName,
    /// Node ID of the CLI node [default: cli-<hostname>-<pid>].
    #[arg(long, global = true)]
    pub node_id: Option<String>,
    /// Milliseconds to discover the cluster before running.
    #[arg(long, global = true, default_value_t = 1000)]
    pub wait: u64,
}

impl ConnectOpts {
    /// The serializer as typed on the command line.
    pub fn serializer_name(&self) -> String {
        let value = self.serializer.to_possible_value();
        value.map_or_else(String::new, |v| v.get_name().to_owned())
    }

    fn node_id(&self) -> String {
        self.node_id
            .clone()
            .unwrap_or_else(|| format!("cli-{}", BrokerOptions::default().node_id))
    }
}

fn with_transporter(builder: BrokerBuilder, url: &str) -> Result<BrokerBuilder, String> {
    let scheme = url.split_once("://").map_or("", |(s, _)| s);
    Ok(match scheme {
        "nats" => builder.transporter(moleculer_rs::nats::Nats::new(url)),
        "redis" | "rediss" => builder.transporter(moleculer_rs::redis::Redis::new(url)),
        "mqtt" | "mqtts" => builder.transporter(moleculer_rs::mqtt::Mqtt::new(url)),
        "amqp" | "amqps" => builder.transporter(moleculer_rs::amqp::Amqp::new(url)),
        "amqp10" | "amqp10s" => builder.transporter(moleculer_rs::amqp10::Amqp10::new(url)),
        "kafka" | "kafkas" => builder.transporter(moleculer_rs::kafka::Kafka::new(url)),
        "tcp" => builder.transporter(moleculer_rs::tcp::Tcp::new(tcp_options(url))),
        _ => return Err(format!("unsupported transporter URL: {url}")),
    })
}

/// `tcp://` uses UDP discovery; `tcp://host:port/nodeID,...` lists the nodes instead.
fn tcp_options(url: &str) -> TcpOptions {
    let urls: Vec<String> = url
        .trim_start_matches("tcp://")
        .split(',')
        .filter(|u| !u.is_empty())
        .map(str::to_owned)
        .collect();
    TcpOptions {
        udp_discovery: urls.is_empty(),
        urls,
        ..TcpOptions::default()
    }
}

/// Starts the CLI node and gives the cluster time to answer.
pub async fn connect(opts: &ConnectOpts) -> Result<ServiceBroker, String> {
    let builder = ServiceBroker::builder()
        .node_id(opts.node_id())
        .namespace(&opts.namespace)
        .serializer(opts.serializer.serializer());
    let broker = with_transporter(builder, &opts.transporter)?.build();
    broker.start().await.map_err(|e| e.to_string())?;
    tokio::time::sleep(Duration::from_millis(opts.wait)).await;
    Ok(broker)
}

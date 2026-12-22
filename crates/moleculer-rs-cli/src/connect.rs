//! Builds the CLI node and joins the cluster.

use std::time::Duration;

use clap::{Args, ValueEnum};
use moleculer_rs::{BrokerBuilder, BrokerOptions, Serializer, ServiceBroker, tcp::TcpOptions};

use crate::sanitize::redact;

const DEFAULT_TRANSPORTER: &str = "nats://127.0.0.1:4222";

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
    /// Transporter URL, or a type name (NATS, Redis, MQTT, AMQP, AMQP10, Kafka, TCP) for its
    /// default URL; the scheme picks the transporter.
    #[arg(
        long,
        short,
        global = true,
        env = "TRANSPORTER",
        // The URL may carry a password, and `--help` would print it.
        hide_env_values = true,
        default_value = DEFAULT_TRANSPORTER
    )]
    pub transporter: String,
    /// Moleculer namespace.
    #[arg(long, global = true, env = "NAMESPACE", default_value = "")]
    pub namespace: String,
    /// Packet serializer.
    #[arg(
        long,
        global = true,
        env = "SERIALIZER",
        value_enum,
        default_value = "json"
    )]
    pub serializer: SerializerName,
    /// Node ID of the CLI node [default: cli-HOSTNAME-PID].
    #[arg(long, global = true, env = "NODEID")]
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

    /// The transporter URL: a type name stands for its default URL.
    pub fn transporter_url(&self) -> String {
        let name = self.transporter.trim();
        let url = match name.to_ascii_lowercase().as_str() {
            "" | "nats" => DEFAULT_TRANSPORTER,
            "redis" => "redis://127.0.0.1:6379",
            "mqtt" => "mqtt://127.0.0.1:1883",
            "amqp" => "amqp://127.0.0.1:5672",
            "amqp10" => "amqp10://127.0.0.1:5672",
            "kafka" => "kafka://127.0.0.1:9092",
            "tcp" => "tcp://",
            _ => name,
        };
        url.to_owned()
    }

    fn node_id(&self) -> String {
        self.node_id
            .clone()
            .unwrap_or_else(|| format!("cli-{}", BrokerOptions::default().node_id))
    }
}

/// Moves the connection options to the front of the arguments, so `mol call x --a 1
/// --transporter NATS` works although the words after `call` belong to the params.
pub fn hoist_options(args: impl IntoIterator<Item = String>) -> Vec<String> {
    const WITH_VALUE: [&str; 6] = [
        "--transporter",
        "-t",
        "--namespace",
        "--serializer",
        "--node-id",
        "--wait",
    ];
    let mut args = args.into_iter();
    let mut out: Vec<String> = args.next().into_iter().collect();
    let (mut hoisted, mut rest) = (Vec::new(), Vec::new());
    while let Some(arg) = args.next() {
        let name = arg.split_once('=').map_or(arg.as_str(), |(n, _)| n);
        if !WITH_VALUE.contains(&name) {
            rest.push(arg);
        } else if arg.contains('=') {
            hoisted.push(arg);
        } else {
            hoisted.push(arg);
            hoisted.extend(args.next());
        }
    }
    out.extend(hoisted);
    out.extend(rest);
    out
}

fn with_transporter(builder: BrokerBuilder, url: &str) -> Result<BrokerBuilder, String> {
    let scheme = url.split_once("://").map_or("", |(s, _)| s);
    Ok(match scheme {
        "nats" => builder.transporter(moleculer_rs::nats::Nats::new(url)),
        "redis" | "rediss" => builder.transporter(moleculer_rs::redis::Redis::new(url)),
        "mqtt" | "mqtts" => builder.transporter(moleculer_rs_transporter_mqtt::Mqtt::new(url)),
        "amqp" | "amqps" => builder.transporter(moleculer_rs_transporter_amqp::Amqp::new(url)),
        "amqp10" | "amqp10s" => {
            builder.transporter(moleculer_rs_transporter_amqp10::Amqp10::new(url))
        }
        "kafka" | "kafkas" => builder.transporter(moleculer_rs_transporter_kafka::Kafka::new(url)),
        "tcp" => builder.transporter(moleculer_rs::tcp::Tcp::new(tcp_options(url))),
        _ => return Err(format!("unsupported transporter: {}", redact(url))),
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
    TcpOptions::default()
        .udp_discovery(urls.is_empty())
        .urls(urls)
}

/// Starts the CLI node and gives the cluster time to answer.
pub async fn connect(opts: &ConnectOpts) -> Result<ServiceBroker, String> {
    let builder = ServiceBroker::builder()
        .node_id(opts.node_id())
        .namespace(&opts.namespace)
        .serializer(opts.serializer.serializer());
    let broker = with_transporter(builder, &opts.transporter_url())?.build();
    broker.start().await.map_err(|e| e.to_string())?;
    tokio::time::sleep(Duration::from_millis(opts.wait)).await;
    Ok(broker)
}

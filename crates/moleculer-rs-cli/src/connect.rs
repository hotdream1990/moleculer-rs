//! Builds the CLI node and joins the cluster.

use std::time::Duration;

use clap::{Args, ValueEnum};
use moleculer_rs::{
    BrokerOptions, ProtocolVersion, Serializer, ServiceBroker, transporter_from_url,
};

use crate::sanitize::{printable, redact};

const DEFAULT_TRANSPORTER: &str = "nats://127.0.0.1:4222";
/// Longest wait for the transporter to connect.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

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
        ignore_case = true,
        default_value = "json"
    )]
    pub serializer: SerializerName,
    /// Protocol of the cluster: 5 for Moleculer 0.15, 4 for Moleculer 0.14.
    #[arg(
        long,
        global = true,
        env = "TRANSIT_PROTOCOLVERSION",
        value_parser = ["4", "5"],
        default_value = "5"
    )]
    pub protocol_version: String,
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

/// The connection options that take a value.
const WITH_VALUE: [&str; 7] = [
    "--transporter",
    "-t",
    "--namespace",
    "--serializer",
    "--protocol-version",
    "--node-id",
    "--wait",
];

fn option_name(arg: &str) -> &str {
    arg.split_once('=').map_or(arg, |(name, _)| name)
}

/// Prepares the arguments for clap, so `mol call x --a 1 --transporter NATS` works although
/// the words after the action belong to the params. For `call`, `dcall`, `emit` and
/// `broadcast` only the connection options that end the line are taken out of the params;
/// for the other commands they may be anywhere.
pub fn hoist_options(args: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut args = args.into_iter();
    let program: Vec<String> = args.next().into_iter().collect();
    let (mut options, mut words) = (Vec::new(), Vec::new());
    // Words before the params: the command, then the action, after the node for `dcall`.
    let mut head = 1;
    while words.len() < head {
        let Some(arg) = args.next() else { break };
        if WITH_VALUE.contains(&option_name(&arg)) {
            let value = (!arg.contains('=')).then(|| args.next()).flatten();
            options.push(arg);
            options.extend(value);
        } else {
            if words.is_empty() {
                head = match arg.as_str() {
                    "call" | "emit" | "broadcast" => 2,
                    "dcall" => 3,
                    _ => 1,
                };
            }
            words.push(arg);
        }
    }
    let mut params: Vec<String> = args.collect();
    if head == 1 {
        let mut rest = params.into_iter();
        while let Some(arg) = rest.next() {
            if !WITH_VALUE.contains(&option_name(&arg)) {
                words.push(arg);
                continue;
            }
            let value = (!arg.contains('=')).then(|| rest.next()).flatten();
            options.push(arg);
            options.extend(value);
        }
        return [program, options, words].concat();
    }
    // A `--` of the user keeps every word after it for the params.
    let literal = params.first().is_some_and(|w| w == "--");
    let mut end = params.len();
    while !literal && end > 0 {
        let is = |i: usize| WITH_VALUE.contains(&option_name(&params[i]));
        if end > 1 && is(end - 2) && !params[end - 2].contains('=') {
            end -= 2;
        } else if is(end - 1) && params[end - 1].contains('=') {
            end -= 1;
        } else {
            break;
        }
    }
    let trailing = params.split_off(end);
    if let Some(first) = trailing.first().filter(|_| !params.is_empty()) {
        let name = option_name(first);
        eprintln!("note: {name} is read as an option of mol; --@name sends a param");
    }
    // Without `--`, clap would take an option of mol in the middle of the params.
    let help = params.first().is_some_and(|w| w == "-h" || w == "--help");
    if !params.is_empty() && !literal && !help {
        params.insert(0, "--".into());
    }
    [program, options, trailing, words, params].concat()
}

/// Warns about the variables that a service reads to join the cluster and `mol` does not.
/// Values are not printed: a URL may carry a password.
fn warn_ignored(opts: &ConnectOpts) {
    let protocol = &opts.protocol_version;
    let serializer = opts.serializer_name();
    for (name, value) in std::env::vars_os() {
        let (Some(name), Some(value)) = (name.to_str(), value.to_str()) else {
            continue;
        };
        if value.is_empty() {
            continue;
        }
        // As the broker reads names: `MOL_NODE_ID` is `MOL_NODEID`, and a `MOL_` variable
        // reaches the same option as the plain one.
        let (mol, path) = match name.strip_prefix("MOL_") {
            Some(rest) => (true, rest.replace("__", ".").replace('_', "")),
            None => (false, name.replace('_', ".")),
        };
        let flag = match path.to_ascii_lowercase().as_str() {
            "transporter" if mol && opts.transporter != value => "pass --transporter",
            "namespace" if mol && opts.namespace != value => "pass --namespace",
            "serializer" if mol && !serializer.eq_ignore_ascii_case(value) => "pass --serializer",
            "transit.protocolversion" if mol && protocol != value => "pass --protocol-version",
            "nodeid" if mol && opts.node_id.as_deref() != Some(value) => "pass --node-id",
            "registry.discoverer" if !value.eq_ignore_ascii_case("local") => {
                "mol discovers nodes through the transporter only"
            }
            "transit.disableversioncheck" if value == "true" || value == "1" => {
                "pass --protocol-version of the cluster"
            }
            "moleculer.config" if !mol => "pass its options as flags",
            _ => continue,
        };
        eprintln!("warning: mol does not read {}: {flag}", printable(name));
    }
}

/// Starts the CLI node and gives the cluster time to answer. Unlike a service, it fails at
/// once when the transporter cannot connect.
pub async fn connect(opts: &ConnectOpts) -> Result<ServiceBroker, String> {
    warn_ignored(opts);
    let url = opts.transporter_url();
    let protocol = match opts.protocol_version.as_str() {
        "4" => ProtocolVersion::V4,
        _ => ProtocolVersion::V5,
    };
    let transporter = transporter_from_url(&url).map_err(|e| e.message.clone())?;
    let broker = ServiceBroker::builder()
        .node_id(opts.node_id())
        .namespace(&opts.namespace)
        .serializer(opts.serializer.serializer())
        .protocol_version(protocol)
        .disable_reconnect(true)
        .transporter(transporter)
        .build();
    let failed = |why: &str| printable(&format!("cannot connect to {}: {why}", redact(&url)));
    match tokio::time::timeout(CONNECT_TIMEOUT, broker.start()).await {
        Ok(started) => started.map_err(|e| failed(&e.message))?,
        Err(_) => return Err(failed("timed out")),
    }
    tokio::time::sleep(Duration::from_millis(opts.wait)).await;
    Ok(broker)
}

//! A transporter chosen by a URL, as Moleculer's `transporter: "nats://..."` string.

use std::sync::Arc;

use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Error, Fake, Incoming, Result, Subscription,
    Transporter,
};

/// Any transporter, picked at run time by [`transporter_from_url`]. It is a transporter
/// itself, so it goes to `BrokerBuilder::transporter`.
#[derive(Clone)]
pub struct AnyTransporter(Arc<dyn Transporter>);

impl std::fmt::Debug for AnyTransporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnyTransporter").finish_non_exhaustive()
    }
}

impl AnyTransporter {
    /// Wraps a transporter.
    pub fn new(transporter: impl Transporter) -> Self {
        Self(Arc::new(transporter))
    }
}

impl Transporter for AnyTransporter {
    fn type_name(&self) -> &'static str {
        self.0.type_name()
    }

    fn balances(&self) -> bool {
        self.0.balances()
    }

    fn subscribe_balanced(
        &self,
        subscriptions: Vec<BalancedSubscription>,
    ) -> BoxFuture<Result<()>> {
        self.0.subscribe_balanced(subscriptions)
    }

    fn discovery(&self) -> bool {
        self.0.discovery()
    }

    fn attach(&self, cluster: Cluster) {
        self.0.attach(cluster);
    }

    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        self.0.connect(subscriptions, incoming)
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        self.0.publish(topic, data)
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        self.0.disconnect()
    }
}

/// Default URLs of the type names Moleculer takes as `transporter`.
const DEFAULT_URLS: [(&str, &str); 8] = [
    ("nats", "nats://127.0.0.1:4222"),
    ("redis", "redis://127.0.0.1:6379"),
    ("mqtt", "mqtt://127.0.0.1:1883"),
    ("amqp", "amqp://127.0.0.1:5672"),
    ("amqp10", "amqp10://127.0.0.1:5672"),
    ("kafka", "kafka://127.0.0.1:9092"),
    ("tcp", "tcp://"),
    ("fake", "fake://"),
];

/// Makes the transporter that the scheme of `url` names: `nats`, `redis` (`rediss`), `mqtt`
/// (`mqtts`), `amqp` (`amqps`), `amqp10` (`amqp10s`), `kafka` (`kafkas`), `tcp` or `fake`.
/// A bare type name such as `NATS` or `Redis` stands for its default URL on `127.0.0.1`, as
/// Moleculer's `transporter: "NATS"`. `tcp://` finds nodes with UDP discovery;
/// `tcp://host:port/nodeID,...` lists them instead.
///
/// MQTT, AMQP, AMQP 1.0 and Kafka need their cargo feature (`mqtt`, `amqp`, `amqp10`,
/// `kafka`, and `mqtt-tls` and so on for TLS). A scheme whose feature is off and an unknown one
/// are errors here.
pub fn transporter_from_url(url: &str) -> Result<AnyTransporter> {
    moleculer_rs_core::set_package_version(crate::VERSION);
    let url = url.trim();
    let url = DEFAULT_URLS
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(url))
        .map_or(url, |(_, default)| default);
    let scheme = url.split_once("://").map_or("", |(scheme, _)| scheme);
    let scheme = scheme.to_ascii_lowercase();
    Ok(match scheme.as_str() {
        "fake" => AnyTransporter::new(Fake::new()),
        "nats" => nats(url)?,
        "redis" | "rediss" => redis(url)?,
        "mqtt" | "mqtts" => mqtt(url)?,
        "amqp" | "amqps" => amqp(url)?,
        "amqp10" | "amqp10s" => amqp10(url)?,
        "kafka" | "kafkas" => kafka(url)?,
        "tcp" => tcp(url)?,
        _ => return Err(unsupported(url)),
    })
}

fn unsupported(url: &str) -> Error {
    let url = crate::env::redact(url);
    let message = format!(
        "Unsupported transporter '{url}': use a nats://, redis://, tcp:// or fake:// URL, or a type name such as NATS."
    );
    Error::new(message, 500, "INVALID_TRANSPORTER")
}

#[cfg(not(all(
    feature = "nats",
    feature = "redis",
    feature = "tcp",
    feature = "mqtt",
    feature = "amqp",
    feature = "amqp10",
    feature = "kafka"
)))]
fn feature_off(feature: &str) -> Error {
    let message =
        format!("The '{feature}' transporter needs the `{feature}` feature of moleculer-rs.");
    Error::new(message, 500, "INVALID_TRANSPORTER")
}

/// One function per transporter, so each cargo feature stays in one place.
macro_rules! transporter {
    ($name:ident, $feature:literal, $url:ident => $make:expr) => {
        #[cfg(feature = $feature)]
        fn $name($url: &str) -> Result<AnyTransporter> {
            Ok(AnyTransporter::new($make))
        }

        #[cfg(not(feature = $feature))]
        fn $name(_: &str) -> Result<AnyTransporter> {
            Err(feature_off($feature))
        }
    };
}

transporter!(nats, "nats", url => crate::nats::Nats::new(url));
transporter!(redis, "redis", url => crate::redis::Redis::new(url));
transporter!(tcp, "tcp", url => crate::tcp::Tcp::new(tcp_options(url)));
transporter!(mqtt, "mqtt", url => moleculer_rs_transporter_mqtt::Mqtt::new(url));
transporter!(amqp, "amqp", url => moleculer_rs_transporter_amqp::Amqp::new(url));
transporter!(amqp10, "amqp10", url => moleculer_rs_transporter_amqp10::Amqp10::new(url));
transporter!(kafka, "kafka", url => moleculer_rs_transporter_kafka::Kafka::new(url));

/// `tcp://` uses UDP discovery; `tcp://host:port/nodeID,...` lists the nodes instead.
#[cfg(feature = "tcp")]
fn tcp_options(url: &str) -> crate::tcp::TcpOptions {
    let urls: Vec<String> = url
        .split_once("://")
        .map_or(url, |(_, nodes)| nodes)
        .split(',')
        .filter(|node| !node.is_empty())
        .map(str::to_owned)
        .collect();
    crate::tcp::TcpOptions::default()
        .udp_discovery(urls.is_empty())
        .urls(urls)
}

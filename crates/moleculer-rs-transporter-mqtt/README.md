# moleculer-rs-transporter-mqtt

MQTT transporter for moleculer-rs.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

TLS: enable the `tls` feature (`mqtt-tls` on `moleculer-rs`) and use `mqtts://` or `ssl://`. `Mqtt::tls_ca_file(path)` trusts a custom PEM CA.

Note: rumqttc 0.25 brings rustls 0.22 and rustls-webpki 0.102, which have open RustSec advisories; they apply only with the `tls` feature.

Options: `qos(0..=2)`, `topic_separator(".")` (JS `qos`, `topicSeparator`), and `credentials(user, pass)` or `mqtt://user:pass@host`.

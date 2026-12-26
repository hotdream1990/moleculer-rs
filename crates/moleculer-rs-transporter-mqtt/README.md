# moleculer-rs-transporter-mqtt

MQTT transporter for moleculer-rs.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

TLS: enable the `tls` feature and use `mqtts://` or `ssl://`. `Mqtt::tls_ca_file(path)` trusts a custom PEM CA.

Note: with the `tls` feature, rumqttc 0.25 still depends on rustls-webpki 0.102, which has open RustSec advisories. It uses it only in an error type; certificates are checked by rustls 0.23 with rustls-webpki 0.103.

Options: `qos(0..=2)`, `topic_separator(".")` (JS `qos`, `topicSeparator`), and `credentials(user, pass)` or `mqtt://user:pass@host`.

With QoS 1 or 2, publishes not yet acknowledged when the connection drops are not sent again after the reconnect. A subscription the broker refuses (ACL) fails the connect.

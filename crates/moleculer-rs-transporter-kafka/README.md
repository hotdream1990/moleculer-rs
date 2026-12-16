# moleculer-rs-transporter-kafka

Kafka transporter for moleculer-rs.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

TLS: enable the `tls` feature (`kafka-tls` on `moleculer-rs`) and prefix brokers with `ssl://` or `kafkas://`, or call `Kafka::tls()`. `Kafka::tls_ca_file(path)` trusts a custom PEM CA.

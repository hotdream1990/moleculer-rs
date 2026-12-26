# moleculer-rs-transporter-kafka

Kafka transporter for moleculer-rs.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

As in Moleculer JS, a node reads its topics from the end each time it starts. Nothing is acknowledged after a handler: a request or event that a node had when it died, or that was sent while it was away, is lost, and the caller gets a timeout. Kafka does not take part in `disable_balancer` either. Where a message must not be lost, use the AMQP transporter with `disable_balancer`, or `moleculer-rs-jobs` or `moleculer-rs-outbox-sqlx`.

TLS: enable the `tls` feature and prefix brokers with `ssl://` or `kafkas://`, or call `Kafka::tls()`. `Kafka::tls_ca_file(path)` trusts a custom PEM CA.

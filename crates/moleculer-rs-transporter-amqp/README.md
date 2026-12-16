# moleculer-rs-transporter-amqp

AMQP 0-9-1 (RabbitMQ) transporter for moleculer-rs.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

TLS: enable the `tls` feature (`amqp-tls` on `moleculer-rs`) and use `amqps://`. `Amqp::tls_ca_file(path)` adds a custom PEM CA to the native roots.

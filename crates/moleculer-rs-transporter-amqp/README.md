# moleculer-rs-transporter-amqp

AMQP 0-9-1 (RabbitMQ) transporter for moleculer-rs.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

TLS: enable the `tls` feature (`amqp-tls` on `moleculer-rs`) and use `amqps://`. `Amqp::tls_ca_file(path)` adds a custom PEM CA to the native roots.

Options (JS names in brackets): `prefetch` [`prefetch`, 1], `event_time_to_live` [`eventTimeToLive`], `heartbeat_time_to_live` [`heartbeatTimeToLive`], `auto_delete_queues(Option<Duration>)` [`autoDeleteQueues`, 2 minutes; `None` is `false`].
The queues are declared with the JS arguments, so JS and Rust nodes share them. Queue arguments must match on every node: RabbitMQ rejects a declare that differs.

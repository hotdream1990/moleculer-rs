# moleculer-rs-transporter-amqp

AMQP 0-9-1 (RabbitMQ) transporter for moleculer-rs.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

A request is acknowledged once it is handed to the broker, before its handler finishes: `prefetch` bounds deliveries in flight rather than handlers running, and a request is not redelivered if the node stops while handling it.

TLS: enable the `tls` feature and use `amqps://`. `Amqp::tls_ca_file(path)` adds a custom PEM CA to the native roots.

Options (JS names in brackets): `prefetch` [`prefetch`, 1], `event_time_to_live` [`eventTimeToLive`], `heartbeat_time_to_live` [`heartbeatTimeToLive`], `auto_delete_queues(Option<Duration>)` [`autoDeleteQueues`, 2 minutes; `None` is `false`].
The queues are declared with the JS arguments, so JS and Rust nodes share them. Queue arguments must match on every node: RabbitMQ rejects a declare that differs.

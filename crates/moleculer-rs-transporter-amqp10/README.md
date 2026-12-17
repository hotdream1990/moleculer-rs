# moleculer-rs-transporter-amqp10

AMQP 1.0 transporter for moleculer-rs, wire-compatible with the Moleculer `amqp10` transporter.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

URLs: `amqp10://user:pass@host:5672` or `amqp://...`. TLS (`amqps://`) is not supported yet.

As with the AMQP 0.9 transporter, a request is accepted once it is handed to the broker, so
`prefetch` bounds deliveries in flight rather than handlers running, and a request is not
redelivered if the node stops while handling it.

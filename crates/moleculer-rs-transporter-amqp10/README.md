# moleculer-rs-transporter-amqp10

AMQP 1.0 transporter for moleculer-rs, wire-compatible with the Moleculer `amqp10` transporter.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

URLs: `amqp10://user:pass@host:5672` or `amqp://...`; percent-encode special characters of the user name and password (`@` is `%40`).

RabbitMQ 4 refuses the plain queue names that Moleculer uses as addresses unless `rabbitmq.conf` has `deprecated_features.permit.amqp_address_v1 = true`.

## TLS

Enable the `tls` feature (off by default) to use `amqps://` or `amqp10s://` URLs (default port 5671).
The server certificate is checked against the native roots (rustls with ring);
`Amqp10::new(url).tls_ca_file("ca.pem")` trusts the PEM certificates in that file instead.
Without the feature a TLS URL fails to connect with an error.

As with the AMQP 0.9 transporter, a request is accepted once it is handed to the broker, so
`prefetch` bounds deliveries in flight rather than handlers running, and a request is not
redelivered if the node stops while handling it.

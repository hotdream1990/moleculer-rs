# moleculer-rs-transporter-amqp10

AMQP 1.0 transporter for moleculer-rs, wire-compatible with the Moleculer `amqp10` transporter.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

URLs: `amqp10://user:pass@host:5672` or `amqp://...`; percent-encode special characters of the user name and password (`@` is `%40`).

RabbitMQ 4 refuses the plain queue names that Moleculer uses as addresses unless `rabbitmq.conf` permits them:

```ini
deprecated_features.permit.amqp_address_v1 = true
deprecated_features.permit.transient_nonexcl_queues = true
```

The second line is for the queues that RabbitMQ itself makes for such addresses. Without it, RabbitMQ 4.4 does not
start again while one of them is left: it stops with `failed_to_deny_deprecated_features`.
Its topics are at `/topic/`, so also set `Amqp10::new(url).topic_prefix("/topic/")`, and `topicPrefix` on the JS nodes.

## TLS

Enable the `tls` feature (off by default) to use `amqps://` or `amqp10s://` URLs (default port 5671).
The server certificate is checked against the native roots (rustls with ring);
`Amqp10::new(url).tls_ca_file("ca.pem")` trusts the PEM certificates in that file instead.
Without the feature a TLS URL fails to connect with an error.

## Acknowledgement

As in Moleculer JS, a request is acknowledged once its answer is sent, and an event of a `disable_balancer` queue once its handlers are done:

- If the node dies before that, the broker delivers the message again, with `disable_balancer` to another node of the service. If only the connection is lost, this node gets it again when it is back. A handler can run twice, so make it safe to repeat.
- Without `disable_balancer` a request is for one node: one that restarts with the same node ID answers what was left in its queue before its services start, so the caller gets a `ServiceNotFoundError`.
- `prefetch` (default 1) is how many requests of a queue the node handles at once; the next one waits. Raise it for handlers that wait for a database or for other services, and keep it above the depth of calls that come back to the node: with 1, a handler that calls another node, which calls this one, waits for itself. The bulkhead of an action gets no more than `prefetch` requests at once either. 0 is no limit. Events have none.
- A request with a stream is acknowledged when it starts, since its chunks come in later messages. A streamed answer is acknowledged when it starts too.
- A handler that fails or panics is not run again: the caller gets the error, and the message is acknowledged.

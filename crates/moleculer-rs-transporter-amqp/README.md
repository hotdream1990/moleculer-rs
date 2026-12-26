# moleculer-rs-transporter-amqp

AMQP 0-9-1 (RabbitMQ) transporter for moleculer-rs.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

## Acknowledgement

As in Moleculer JS, a request is acknowledged once its answer is sent, and an event of a `disable_balancer` queue once its handlers are done:

- If the node dies before that, the broker delivers the message again, with `disable_balancer` to another node of the service. If only the connection is lost, this node gets it again when it is back. A handler can run twice, so make it safe to repeat.
- Without `disable_balancer` a request is for one node: one that restarts with the same node ID answers what was left in its queue before its services start, so the caller gets a `ServiceNotFoundError`.
- `prefetch` (default 1) is how many requests of a queue, or events of a `disable_balancer` queue, the node handles at once; the next one waits. Raise it for handlers that wait for a database or for other services, and keep it above the depth of calls that come back to the node: with 1, a handler that calls another node, which calls this one, waits for itself. The bulkhead of an action gets no more than `prefetch` requests at once either. 0 is no limit.
- A request with a stream is acknowledged when it starts, since its chunks come in later messages. A streamed answer is acknowledged when it starts too.
- A handler that fails or panics is not run again: the caller gets the error, and the message is acknowledged.
- RabbitMQ closes the channel when a message is not acknowledged within its `consumer_timeout`, 30 minutes by default, and delivers it again. Raise it for longer handlers.

## Options

TLS: enable the `tls` feature and use `amqps://`. `Amqp::tls_ca_file(path)` adds a custom PEM CA to the native roots.

JS names in brackets: `prefetch` [`prefetch`, 1], `event_time_to_live` [`eventTimeToLive`], `heartbeat_time_to_live` [`heartbeatTimeToLive`], `auto_delete_queues(Option<Duration>)` [`autoDeleteQueues`, 2 minutes; `None` is `false`].
The queues are declared with the JS arguments, so JS and Rust nodes share them. Queue arguments must match on every node: RabbitMQ rejects a declare that differs.

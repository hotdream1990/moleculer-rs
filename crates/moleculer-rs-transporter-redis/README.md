# moleculer-rs-transporter-redis

Redis transporter for moleculer-rs.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

TLS: enable the `tls` feature (`redis-tls` on `moleculer-rs`) and use `rediss://`. `Redis::tls_ca_file(path)` trusts a custom PEM CA. Certificates are always verified, and TLS options on a `redis://` URL are an error.

Commands get 30 s to be answered and connecting gets 5 s. A lost or unanswering connection and a dropped oversized message are `$transporter.error` events (type `consumerError`, `publisherError` or `messageTooLarge`).

`RedisDiscoverer` takes one server URL; it does not support Redis Cluster.

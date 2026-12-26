# Security Policy

## Supported versions

Each crate has its own version. Security fixes go into the latest minor release of each crate; older releases are not patched.

## Reporting a vulnerability

Do not open a public issue. Report it privately on GitHub: **Security → Report a vulnerability** in this repository.

Please include the affected version, the transporter and serializer in use, and steps to reproduce. You will be kept informed until the fix is released.

## Threat model

The Moleculer protocol has no authentication of its own. Anyone who can publish to the transporter can call actions, announce nodes, send `DISCONNECT` for another node and stop a node by reusing its node ID. This holds for every Moleculer implementation, so moleculer-rs expects:

- A private network for the broker and the nodes (NATS, Redis, MQTT, AMQP, Kafka), with the broker's own authentication and TLS turned on. The TCP transporter and its UDP discovery have neither: use them on a trusted network only.
- Encryption in `moleculer-rs-transmit` (AES-CBC, as in Moleculer JS) keeps packets secret from passive readers. It does not authenticate them.
- The optional `mqtt-tls` feature comes with `rumqttc`, which still depends on `rustls-webpki` 0.102, with known advisories (see `deny.toml`). `rumqttc` uses it only in an error type: certificates are checked by rustls 0.23 with `rustls-webpki` 0.103.

What the crates do defend against is a peer or a client that sends malformed or oversized input: packets are decoded with depth and size limits, node INFO packets are bounded in size and rate and the number of nodes is capped (`max_nodes`), handler panics are caught, and the gateway bounds request heads, bodies, decompression and query strings. A crash, hang or unbounded memory growth caused by such input is a vulnerability: report it as described above.

Expose only what you mean to:

- Give the HTTP gateway explicit routes with a `whitelist`, and list CORS origins in full.
- Bind the Prometheus endpoint, the gateway and the TCP transporter to the interface they need, and keep them off the public internet.
- Process arguments, `HOME` and `USER` are not exported in metrics or `$node.health`; secrets in action params still reach tracing exporters unless you filter them.

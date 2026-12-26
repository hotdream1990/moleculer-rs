# moleculer-rs-transporter-tcp

TCP transporter for moleculer-rs: gossip protocol with optional UDP discovery, no external broker.

`TcpOptions` is `#[non_exhaustive]`: build it with `TcpOptions::default()` and the setters (or assign a public field on a value). A struct literal, or `..Default::default()`, does not compile outside the crate.

```rust,ignore
use moleculer_rs::tcp::{Tcp, TcpOptions};

// No UDP discovery: the nodes are listed.
let options = TcpOptions::default()
    .port(6000)
    .udp_discovery(false)
    .urls(["10.0.0.2:6000/node-2"]);
let transporter = Tcp::new(options);
```

UDP multicast goes out on every IPv4 interface except loopback; `udp_bind_address` picks one.

A packet above `max_packet_size` (default 1 MiB) closes the connection: the receiving node logs a warning and emits `$transporter.error` of type `messageTooLarge`, the sender only sees the node disconnect.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

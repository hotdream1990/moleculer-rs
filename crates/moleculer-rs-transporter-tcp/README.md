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

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

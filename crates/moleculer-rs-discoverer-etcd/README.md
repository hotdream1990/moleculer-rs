# moleculer-rs-discoverer-etcd

etcd3 discoverer for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs), wire-compatible with Moleculer's `registry.discoverer: "etcd3://host:2379"`. Nodes write their heartbeats and INFO to leased etcd keys and read the others' from there; requests and events still go through the wrapped transporter.

```rust,ignore
use moleculer_rs::{nats::Nats, prelude::*};
use moleculer_rs_discoverer_etcd::EtcdDiscoverer;

let broker = ServiceBroker::builder()
    .transporter(EtcdDiscoverer::new(Nats::new("nats://127.0.0.1:4222"), "etcd3://127.0.0.1:2379"))
    .build();
```

Add it next to the `moleculer-rs` crate. Every node of the cluster must use the same discoverer. Building needs `protoc`, which `etcd-client` uses to compile the etcd API.

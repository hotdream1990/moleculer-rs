# Replacing a Moleculer JS service with a Rust node

A Rust node joins a Moleculer cluster like any other node, so you can move one service at a time. Check these
points before the switch.

## Before you start

1. **The cluster needs a transporter.** If the JS gateway and its services run in one process with no transporter,
   add one (NATS, Redis, ...) to both sides. A Rust node only talks to others through a transporter.
2. **Pick the Moleculer version of the cluster.** Moleculer 0.15 speaks protocol v5, the default here; 0.14 speaks v4.
   For a 0.14 cluster, set the Rust node to v4 (`.protocol_version(ProtocolVersion::V4)` or
   `MOL_TRANSIT__PROTOCOL_VERSION=4`). A cluster that mixes 0.14 and 0.15 nodes needs the version check off on every
   node; see the README.
3. **Take the old service off the JS node.** `preferLocal` is on by default: a JS node that still runs the old
   service answers its own calls and never sends them to the Rust node. Stop the service there, or set
   `preferLocal: false` while both run.
4. **Make shared actions visible.** An action with `protected` visibility is not announced to other nodes, so a JS
   node cannot call a Rust one, and a Rust node cannot call a JS one. If another service needs it, make it
   `published` (the default), or copy its logic.
5. **Stop the node with `broker.run()`.** `run` stops the node on Ctrl+C and on SIGTERM, which Docker and
   Kubernetes send, and a stopping node tells the others (DISCONNECT) that it is gone. A node that only waits for
   `tokio::signal::ctrl_c()` is killed by SIGTERM without a word: the other nodes keep sending calls to it until
   its heartbeat times out, and those calls fail with a timeout, even when a new process has started under the
   same node ID. If something has to happen after the start, call `broker.start()`, do it, then `broker.run()`, which
   then only waits.
6. **Give every node its own node ID.** Two nodes with one ID stop each other, the one that was already running too.
   Moleculer JS then exits the process; here `run` returns a `NODEID_CONFLICT` error, so the process ends only if you
   leave `run` to end it (before `moleculer-rs-core` 1.0.5, call `run` alone). The default ID, `<hostname>-<pid>`, is different in every
   container, while a fixed `NODEID` or the pid alone is not.

## Differences you can see

- **Error names.** `Error::client(message, kind)` gives the name `MoleculerClientError`. To get a JS class name such
  as `NotFoundError` with its code and type, declare it once with `error_class!` (since 0.6.0).
- **JSON key order.** Replies keep keys in alphabetical order; Moleculer JS keeps the order they were written in
  (`success` first). The JSON means the same; do not compare raw bytes, compare parsed values.
- **Cache keys.** Keys are built with object keys sorted, so a Rust node and a JS node share a cache entry only when
  every object that goes into the key (all the params, or the values of `keys`) already has its keys in alphabetical
  order, at every level. Else each misses the other's entry. Numbers and text listed in `keys` are always shared.
- **Headers.** Moleculer 0.14 (protocol v4) has no request or event headers; they are dropped on a link to a 0.14 node.
- **Types.** `use moleculer_rs::prelude::*;` gives `Value`, `Map` and `json!`; the whole crate is at
  `moleculer_rs::serde_json`, so you do not need to add `serde_json` to `Cargo.toml` for them.

## Cost

A service that reads a database and returns JSON spends its CPU on the database and on building the reply, so
expect about the same CPU as Node.js and a much smaller memory footprint. See [tuning.md](tuning.md) for the
settings that decide it.

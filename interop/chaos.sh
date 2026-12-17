#!/usr/bin/env bash
# Chaos check of a mixed cluster: a Rust node and a Moleculer (Node.js) node on a NATS server of
# its own (NATS_PORT, default 4411) are restarted, killed with SIGKILL and cut off from NATS;
# 10k concurrent calls, 5 MB payloads, event balancing and late services are checked on the way.
# SERIALIZER (JSON, JSONExt, MsgPack, Notepack, CBOR) picks the wire format of all nodes.
# Needs Node.js 22+, npm and nats-server.
set -uo pipefail
cd "$(dirname "$0")"
[ -d node_modules ] || npm install --no-audit --no-fund
cargo build -q -p moleculer-rs --example chaos --features msgpack,cbor || exit 1
exec node chaos.js

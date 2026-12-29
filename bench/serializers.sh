#!/usr/bin/env bash
# Compares the serializers (docs/serializers.md). Needs Rust, Node.js 22+, npm, and nats-server
# unless NATS_URL points to a running server. BENCH_SECS (2) and BENCH_ROUNDS (3) set the length.
set -euo pipefail
cd "$(dirname "$0")"

cargo build -q --release -p moleculer-rs-bench --features serializers
[ -d sut/moleculer-js/node_modules ] || (cd sut/moleculer-js && npm ci --no-audit --no-fund)
# cbor-x and notepack.io come from the interop install, so the size the main benchmark reports stays as it is.
[ -d ../interop/node_modules ] || (cd ../interop && npm install --no-audit --no-fund)
export NODE_PATH="$PWD/../interop/node_modules"

url="${NATS_URL:-}"
if [ -z "$url" ]; then
	port="${NATS_PORT:-4351}"
	url="nats://127.0.0.1:$port"
	nats-server -a 127.0.0.1 -p "$port" >/dev/null 2>&1 &
	nats=$!
	trap 'kill $nats 2>/dev/null' EXIT
	sleep 0.5
fi

node serializers.mjs "$url"

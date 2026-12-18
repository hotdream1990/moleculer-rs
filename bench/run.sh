#!/usr/bin/env bash
# Builds the benchmark subjects and runs bench/harness.mjs.
# Needs Rust, Node.js 22+, npm, and nats-server unless NATS_URL points to a running server.
set -euo pipefail
cd "$(dirname "$0")"

cargo build -q --release -p moleculer-rs-bench
[ -d sut/moleculer-js/node_modules ] || (cd sut/moleculer-js && npm ci --no-audit --no-fund)
[ -d sut/nestjs/node_modules ] || (cd sut/nestjs && npm ci --no-audit --no-fund)

url="${NATS_URL:-}"
if [ -z "$url" ]; then
	port="${NATS_PORT:-4350}"
	url="nats://127.0.0.1:$port"
	pin=()
	[ -z "${BENCH_NATS_CPUS:-}" ] || pin=(taskset -c "$BENCH_NATS_CPUS")
	${pin[@]+"${pin[@]}"} nats-server -a 127.0.0.1 -p "$port" >/dev/null 2>&1 &
	nats=$!
	trap 'kill $nats 2>/dev/null' EXIT
	sleep 0.5
fi

node harness.mjs "$url"

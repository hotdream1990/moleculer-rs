#!/usr/bin/env bash
# Runs a Rust node and a Moleculer (Node.js) node on one NATS server; fails if they disagree.
# Needs Node.js 22+, npm, and nats-server unless NATS_URL points to a running server.
set -uo pipefail
cd "$(dirname "$0")"

[ -d node_modules ] || npm install --no-audit --no-fund
cargo build -q --example interop || exit 1

if [ -n "${NATS_URL:-}" ]; then
	url="$NATS_URL"
else
	port="${NATS_PORT:-4333}"
	url="nats://127.0.0.1:$port"
	nats-server -a 127.0.0.1 -p "$port" >/dev/null 2>&1 &
	nats=$!
	trap 'kill $nats 2>/dev/null' EXIT
	sleep 0.5
fi

cargo run -q --example interop -- "$url" &
rust=$!
node node.js "$url"
js=$?
wait $rust
rs=$?

echo "node.js exit: $js, rust exit: $rs"
[ "$js" -eq 0 ] && [ "$rs" -eq 0 ]

#!/usr/bin/env bash
# Runs a Rust node and a Moleculer (Node.js) node on one NATS server, once per serializer;
# fails if they disagree. Needs Node.js 22+, npm, and nats-server unless NATS_URL is set.
set -uo pipefail
cd "$(dirname "$0")"

[ -d node_modules ] || npm install --no-audit --no-fund
features=(--example interop --features msgpack)
cargo build -q "${features[@]}" || exit 1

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

failed=0
for serializer in ${SERIALIZERS:-JSON MsgPack}; do
	echo "== serializer: $serializer"
	export SERIALIZER="$serializer"
	cargo run -q "${features[@]}" -- "$url" &
	rust=$!
	node node.js "$url"
	js=$?
	wait $rust
	rs=$?
	echo "node.js exit: $js, rust exit: $rs"
	[ "$js" -eq 0 ] && [ "$rs" -eq 0 ] || failed=1
done
exit $failed

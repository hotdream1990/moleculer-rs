#!/usr/bin/env bash
# Runs a Rust node and a Moleculer (Node.js) node over NATS (once per serializer), TCP and Redis;
# fails if they disagree. Needs Node.js 22+, npm, and nats-server / redis-server unless
# NATS_URL / REDIS_URL point to running servers.
set -uo pipefail
cd "$(dirname "$0")"

[ -d node_modules ] || npm install --no-audit --no-fund
features=(--example interop --features msgpack,tcp,redis)
cargo build -q "${features[@]}" || exit 1

servers=()
trap '[ ${#servers[@]} -eq 0 ] || kill "${servers[@]}" 2>/dev/null' EXIT

nats_url="${NATS_URL:-nats://127.0.0.1:${NATS_PORT:-4333}}"
if [ -z "${NATS_URL:-}" ]; then
	nats-server -a 127.0.0.1 -p "${NATS_PORT:-4333}" >/dev/null 2>&1 &
	servers+=($!)
fi
redis_url="${REDIS_URL:-redis://127.0.0.1:${REDIS_PORT:-6390}}"
if [ -z "${REDIS_URL:-}" ]; then
	redis-server --port "${REDIS_PORT:-6390}" --save "" --appendonly no >/dev/null 2>&1 &
	servers+=($!)
fi
sleep 0.5

failed=0
run() { # serializer transporter url
	echo "== serializer: $1, transporter: $2"
	export SERIALIZER="$1" TRANSPORTER="$2"
	cargo run -q "${features[@]}" -- "$3" &
	rust=$!
	node node.js "$3"
	js=$?
	wait $rust
	rs=$?
	echo "node.js exit: $js, rust exit: $rs"
	[ "$js" -eq 0 ] && [ "$rs" -eq 0 ] || failed=1
}

for serializer in ${SERIALIZERS:-JSON MsgPack}; do
	run "$serializer" NATS "$nats_url"
done
run JSON TCP "$nats_url"
run JSON Redis "$redis_url"
exit $failed

#!/usr/bin/env bash
# Runs a Rust node and a Moleculer (Node.js) node over NATS (once per serializer, once in a
# namespace next to a node of another namespace), TCP and Redis;
# fails if they disagree. Needs Node.js 22+, npm, and nats-server / redis-server unless
# NATS_URL / REDIS_URL point to running servers. MQTT, AMQP and Kafka passes run only when
# MQTT_URL (mqtt://host:1883), AMQP_URL (amqp://host:5672), AMQP10_URL (amqp10://host:5672, an
# AMQP 1.0 broker such as ActiveMQ), KAFKA_URL (kafka://host:9092) and
# ETCD_URL (etcd3://host:2379, for the etcd discoverer) are set,
# and TLS passes when TLS_CA and REDIS_TLS_URL / MQTT_TLS_URL / AMQP_TLS_URL / AMQP10_TLS_URL /
# KAFKA_TLS_URL are set. With TLS_CLIENT_CERT and TLS_CLIENT_KEY (PEM files) the Redis TLS pass
# presents a client certificate, for a server started with tls-auth-clients yes.
set -uo pipefail
cd "$(dirname "$0")"

[ -d node_modules ] || npm install --no-audit --no-fund
# TLS_CA turns TLS on in the nodes, so it is given to the TLS passes only.
tls_ca="${TLS_CA:-}"
unset TLS_CA
features=(--example interop --features msgpack,cbor,tcp,redis-tls,compression,encryption,etcd,mqtt-tls,amqp-tls,amqp10-tls,kafka-tls)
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

# JS_MOLECULER=<dir> runs the Node.js side on the Moleculer 0.14 installed in <dir>/node_modules
# (moleculer, nats, ioredis, fastest-validator, notepack.io, msgpack5, cbor-x) and the Rust side on
# protocol version 4. Only the JS side differs: JSONExt, headers and the gateway are 0.15 only.
# DISABLE_VERSION_CHECK=1 keeps the Rust side on version 5 and turns the version check off on both sides.
if [ -n "${JS_MOLECULER:-}" ]; then
	export JS_MOLECULER PROTOCOL_VERSION=4
	[ -z "${DISABLE_VERSION_CHECK:-}" ] || export DISABLE_VERSION_CHECK PROTOCOL_VERSION=5
	SERIALIZERS="${SERIALIZERS:-JSON MsgPack Notepack CBOR}"
	ONLY_14=1
fi

failed=0
# INTEROP_ONLY is an extended regex over the step names ("serializer: JSON, transporter: NATS", "gateway"...):
# only the matching steps run, e.g. INTEROP_ONLY='transporter: (NATS|Redis)$|gateway' ./interop/run.sh
wanted() { [ -z "${INTEROP_ONLY:-}" ] || grep -qE "$INTEROP_ONLY" <<<"$1"; }
run() { # serializer transporter url [namespace] [disable-balancer] [redis-discoverer-url]
	label="serializer: $1, transporter: $2${4:+, namespace: $4}${5:+, balancing: transporter}${6:+, discoverer: ${6%%:*}}"
	wanted "$label" || { echo "== skipped: $label"; return; }
	echo "== $label"
	export SERIALIZER="$1" TRANSPORTER="$2" NAMESPACE="${4:-}" DISABLE_BALANCER="${5:-}" DISCOVERER="${6:-}"
	cargo run -q "${features[@]}" -- "$3" &
	rust=$!
	node node.js "$3"
	js=$?
	wait $rust
	rs=$?
	echo "node.js exit: $js, rust exit: $rs"
	[ "$js" -eq 0 ] && [ "$rs" -eq 0 ] || failed=1
}

TRANSMIT=1 run JSON NATS "$nats_url" # deflate + aes-256-cbc transmit middlewares
[ -z "${ONLY_TRANSMIT:-}" ] || exit $failed
for serializer in ${SERIALIZERS:-JSON JSONExt MsgPack Notepack CBOR}; do
	run "$serializer" NATS "$nats_url"
done
run JSON NATS "$nats_url" proj-a # a node in namespace proj-a-other on the same server must stay unseen
run JSON NATS "$nats_url" "" 1 # disableBalancer: NATS queue groups balance REQB/EVENTB topics
run JSON TCP "$nats_url"
run JSON TCP-UDP "$nats_url" # discovery over UDP multicast
run JSON Redis "$redis_url"
run JSON NATS "$nats_url" "" "" "$redis_url" # discovery through Redis keys
[ -z "${ETCD_URL:-}" ] || run JSON NATS "$nats_url" "" "" "$ETCD_URL" # discovery through etcd keys (etcd3://host:2379)
# The HTTP gateway next to moleculer-web: same routes, so every answer must match.
if [ -z "${ONLY_14:-}" ] && wanted "gateway"; then
	echo "== gateway: moleculer-rs-web next to moleculer-web"
	# Built first, so gateway.js does not wait for a compile.
	cargo build -q --example gateway --features web || exit 1
	cargo run -q --example gateway --features web -- "$nats_url" 3101 &
	gw=$!
	node gateway.js "$nats_url" 3100 3101
	js=$?
	wait $gw
	rs=$?
	echo "node.js exit: $js, rust exit: $rs"
	[ "$js" -eq 0 ] && [ "$rs" -eq 0 ] || failed=1
fi
optional() { # transporter url-variable-name url
	if [ -n "$3" ]; then
		run JSON "$1" "$3"
	else
		echo "== skipping $1: $2 is not set"
	fi
}
optional MQTT MQTT_URL "${MQTT_URL:-}"
optional AMQP AMQP_URL "${AMQP_URL:-}"
[ -z "${AMQP_URL:-}" ] || run JSON AMQP "$AMQP_URL" "" 1 # disableBalancer over AMQP queues
[ -z "${AMQP_URL:-}" ] || run JSON AMQP "$AMQP_URL" "ns.dot" # a dot in the namespace is part of the topic prefix
optional AMQP10 AMQP10_URL "${AMQP10_URL:-}"
[ -z "${AMQP10_URL:-}" ] || run JSON AMQP10 "$AMQP10_URL" "" 1 # disableBalancer over AMQP 1.0 queues
[ -z "${AMQP10_URL:-}" ] || run JSON AMQP10 "$AMQP10_URL" "ns.dot" # a dot in the namespace is part of the topic prefix
optional Kafka KAFKA_URL "${KAFKA_URL:-}"
# TLS passes: TLS_CA is a PEM CA trusted by both sides; *_TLS_URL point to TLS-only servers.
if [ -n "$tls_ca" ]; then
	export TLS_CA="$tls_ca" NODE_EXTRA_CA_CERTS="$tls_ca"
	optional Redis REDIS_TLS_URL "${REDIS_TLS_URL:-}"
	optional MQTT MQTT_TLS_URL "${MQTT_TLS_URL:-}"
	optional AMQP AMQP_TLS_URL "${AMQP_TLS_URL:-}"
	# Moleculer's amqp10 transporter has no TLS URL: the JS node joins the same broker in plain.
	[ -z "${AMQP10_TLS_URL:-}" ] || JS_URL="${AMQP10_URL:-}" run JSON AMQP10 "$AMQP10_TLS_URL"
	optional Kafka KAFKA_TLS_URL "${KAFKA_TLS_URL:-}"
	unset TLS_CA NODE_EXTRA_CA_CERTS
fi
exit $failed

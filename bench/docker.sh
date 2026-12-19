#!/usr/bin/env bash
# Runs bench/run.sh in Docker: Linux, on a small fixed share of the machine, with results saved to
# bench/results/ as usual. BENCH_CPUS picks the CPUs of the subject under test (default 0-1, two cores; 0-3 for
# four); its load generator runs as BENCH_CLIENTS processes (default 6) on BENCH_CLIENT_CPUS (default 2-7) and
# nats-server on BENCH_NATS_CPUS (default 8-9), so only the subject is held to its CPUs and the table's CPU line
# shows the client and NATS had room. BENCH_SHARED=1 runs all three on BENCH_CPUS alone, and
# BENCH_MEMORY the memory limit (default 2g). BENCH_ONLY=moleculer-rs measures just that subject and reuses the saved
# numbers of the others (see harness.mjs). On macOS and Windows those CPUs belong to Docker's
# VM, which still shares the host's cores, so a quiet host still gives the steadiest numbers.
set -euo pipefail
cd "$(dirname "$0")/.."

docker build -q -f bench/Dockerfile -t moleculer-rs-bench . >/dev/null
server="${BENCH_CPUS:-0-1}"
if [ -n "${BENCH_SHARED:-}" ]; then
	cpus="$server"
	pins=(-e BENCH_CLIENTS)
else
	client="${BENCH_CLIENT_CPUS:-2-7}"
	nats="${BENCH_NATS_CPUS:-8-9}"
	cpus="$server,$client,$nats"
	pins=(-e "BENCH_SERVER_CPUS=$server" -e "BENCH_CLIENT_CPUS=$client" -e "BENCH_NATS_CPUS=$nats" -e "BENCH_CLIENTS=${BENCH_CLIENTS:-6}")
fi
docker run --rm --cpuset-cpus "$cpus" --memory "${BENCH_MEMORY:-2g}" -e BENCH_SECS -e BENCH_INFLIGHT -e BENCH_ONLY -e BENCH_SERVER_THREADS \
	${pins[@]+"${pins[@]}"} -v "$PWD/bench/results:/src/bench/results" moleculer-rs-bench

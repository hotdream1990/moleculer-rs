#!/usr/bin/env bash
# Runs bench/run.sh in Docker: Linux, on a small fixed share of the machine, with results saved to
# bench/results/ as usual. BENCH_CPUS picks the CPUs (default 0-3, four cores; 0-1 for two) and
# BENCH_MEMORY the memory limit (default 2g). BENCH_ONLY=moleculer-rs measures just that subject and reuses the saved
# numbers of the others (see harness.mjs). On macOS and Windows those CPUs belong to Docker's
# VM, which still shares the host's cores, so a quiet host still gives the steadiest numbers.
set -euo pipefail
cd "$(dirname "$0")/.."

docker build -q -f bench/Dockerfile -t moleculer-rs-bench . >/dev/null
docker run --rm --cpuset-cpus "${BENCH_CPUS:-0-3}" --memory "${BENCH_MEMORY:-2g}" -e BENCH_SECS -e BENCH_ONLY \
	-v "$PWD/bench/results:/src/bench/results" moleculer-rs-bench

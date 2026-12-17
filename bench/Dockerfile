# Runs bench/run.sh in a Linux container on its own CPUs, so other programs on the host disturb
# the numbers less. Use bench/docker.sh, which builds this image and runs it.
FROM nats:2.10-alpine AS nats
FROM node:22-bookworm-slim AS node

# Any Rust image: rust-toolchain.toml makes rustup fetch the latest stable on the first build.
FROM rust:1.91
COPY --from=nats /usr/local/bin/nats-server /usr/local/bin/
COPY --from=node /usr/local/bin/node /usr/local/bin/
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm
WORKDIR /src
COPY . .
RUN cd bench/sut/moleculer-js && npm ci --no-audit --no-fund \
	&& cd ../nestjs && npm ci --no-audit --no-fund \
	&& cd /src && cargo build --locked --release -p moleculer-rs-bench
CMD ["bench/run.sh"]

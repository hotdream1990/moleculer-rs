# Contributing

Thanks for your interest in moleculer-rs.

## Setup

- Rust stable (`rust-toolchain.toml` installs `clippy` and `rustfmt`).
- For the interop check: Node.js 22+, [`nats-server`](https://github.com/nats-io/nats-server) and `redis-server`. The MQTT, AMQP and Kafka passes run when `MQTT_URL`, `AMQP_URL` and `KAFKA_URL` point to brokers (Docker images work).

## Before opening a pull request

```sh
cargo fmt --all
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
./interop/run.sh   # a Rust node and a Moleculer (Node.js) node on one NATS server
```

## Guidelines

- Keep code small and clear. Comment only what the code cannot say.
- Code ported from Moleculer starts with `// Ported from moleculerjs/moleculer src/<file>.js`.
- Never break wire compatibility with Moleculer protocol v5.
- Use [Conventional Commits](https://www.conventionalcommits.org): `feat(core): ...`, `fix(nats): ...`.
- One topic per pull request. Add user-facing changes to `CHANGELOG.md` under `Unreleased`.

## Where to talk

- Bugs and feature requests: [issues](https://github.com/hotdream1990/moleculer-rs/issues).
- Questions and ideas: [discussions](https://github.com/hotdream1990/moleculer-rs/discussions).
- Security problems: see [SECURITY.md](SECURITY.md).

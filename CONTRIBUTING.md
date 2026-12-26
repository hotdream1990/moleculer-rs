# Contributing

Thanks for your interest in moleculer-rs.

## Setup

- Rust stable, 1.94.1 or later for the whole workspace (`rust-toolchain.toml` installs `clippy` and `rustfmt`).
- `protoc`: with `--all-features` the etcd discoverer compiles the etcd API.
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
- Never break wire compatibility with Moleculer protocol v5 and v4.
- Use [Conventional Commits](https://www.conventionalcommits.org): `feat(core): ...`, `fix(nats): ...`.
- One topic per pull request. The changelog of each crate is written from the commit subjects at release time, so make a `feat` or `fix` subject say what changes for the user.

## Where to talk

- Bugs and feature requests: [issues](https://github.com/hotdream1990/moleculer-rs/issues).
- Questions and ideas: [discussions](https://github.com/hotdream1990/moleculer-rs/discussions).
- Security problems: see [SECURITY.md](SECURITY.md).

## Releases

Maintainers release with [release-plz](https://release-plz.dev): every push to `main` updates a release PR, and merging it publishes the crates that changed to crates.io (Trusted Publishing, `crates-io` environment; each crate has its own version in its `Cargo.toml`) and tags the `moleculer-rs` release `vX.Y.Z`. The very first publish of each crate is done by hand with `cargo publish`, since Trusted Publishing needs the crate to exist. Write the version a crate asks of another one as `major.minor` (`version = "0.6"`): with three numbers a patch release of the dependency raises every crate that has it. The code that `#[service]` writes (`moleculer-rs-macros`) names items of the facade by `::moleculer_rs::` paths, so a release that changes or removes one of those items, or the macros, releases `moleculer-rs-macros` and `moleculer-rs` together; `crates/moleculer-rs/tests/macro_paths.rs` fails when a path the macros write is not exported. Raise a version by hand when a change breaks the API: the release PR may not notice it, and it keeps a version that is above the published one.

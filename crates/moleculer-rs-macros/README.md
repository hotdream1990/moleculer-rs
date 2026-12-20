# moleculer-rs-macros

Procedural macros for moleculer-rs.

The code that `#[service]` writes names items of the facade crate by path (`::moleculer_rs::Context`, `::moleculer_rs::Service`, ...), so use the macro through `moleculer-rs` (its `macros` feature, on by default) and keep both crates on versions that were released together. Depending on `moleculer-rs-macros` alone does not compile. A test of `moleculer-rs` checks that every such path is exported.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

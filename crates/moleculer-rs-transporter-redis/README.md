# moleculer-rs-transporter-redis

Redis transporter for moleculer-rs.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

TLS: enable the `tls` feature (`redis-tls` on `moleculer-rs`) and use `rediss://`. `Redis::tls_ca_file(path)` trusts a custom PEM CA; `rediss://host/#insecure` skips verification (dev only).

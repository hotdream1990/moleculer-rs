# moleculer-rs-transporter-nats

NATS transporter for moleculer-rs.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

TLS: built in, use a `tls://` URL (or `tls_required` server settings); roots are the native ones. The `TRANSPORTER` variable takes `nats://` only: for TLS there, let the server require it (`tls_required`).

Auth: `nats://user:pass@host` or `nats://token@host` (percent-encoded user info), or `Nats::auth(user, pass)` / `Nats::token(token)`. A name without a colon is a token, as in the other NATS clients (Moleculer JS sends it as a user name); write `user:@host` for a user with an empty password.
Client certificate: `tls_client_cert(path)` with `tls_client_key(path)`; `tls_ca_file(path)` trusts a custom CA.

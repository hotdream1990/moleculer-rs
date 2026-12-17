# moleculer-rs-transporter-nats

NATS transporter for moleculer-rs.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

TLS: built in, use a `tls://` URL (or `tls_required` server settings); roots are the native ones.

Auth: `nats://user:pass@host` (percent-encoded user info), or `Nats::auth(user, pass)` / `Nats::token(token)`.
Client certificate: `tls_client_cert(path)` with `tls_client_key(path)`; `tls_ca_file(path)` trusts a custom CA.

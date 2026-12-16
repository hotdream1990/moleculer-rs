# moleculer-rs-transmit

Transporter wrappers that match the Moleculer JS `Compression` and `Encryption` transmit middlewares.

- `Compression`: `deflate`, `deflateRaw` or `gzip`, with a 1-byte flag prefix and a size threshold.
- `Encryption`: `aes-256-cbc` with a 32-byte key and a 16-byte IV, PKCS7 padding.

Stacking: JS `middlewares: [Compression(), Encryption(..)]` sends `compress(encrypt(packet))`.
In Rust that is `Encryption::new(Compression::new(transporter, ..), ..)`: the outer wrapper runs first on send.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

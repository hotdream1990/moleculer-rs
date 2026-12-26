# moleculer-rs-transmit

Transporter wrappers that match the Moleculer JS `Compression` and `Encryption` transmit middlewares.

- `Compression`: `deflate`, `deflateRaw` or `gzip`, with a 1-byte flag prefix and a size threshold.
- `Encryption`: AES-128, -192 or -256 in CBC mode (a 16, 24 or 32-byte key) with a 16-byte IV, PKCS7 padding.

```rust
let packed = Compression::new(Nats::new(url), CompressionMethod::Gzip)
    .threshold(512)           // default 1024 bytes, as in Moleculer; 0 compresses every packet
    .max_inflated_size(1 << 20); // default 8 MiB: bigger packets are dropped
let sealed = Encryption::new(packed, key, iv)?; // CodecError if the key or the IV has the wrong size
```

Failures are a `CodecError` (`#[non_exhaustive]`, implements `std::error::Error`).

Stacking: JS `middlewares: [Compression(), Encryption(..)]` sends `compress(encrypt(packet))`.
In Rust that is `Encryption::new(Compression::new(transporter, ..), ..)`: the outer wrapper runs first on send.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

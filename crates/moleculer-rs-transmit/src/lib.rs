//! Compression and encryption wrappers for any transporter, compatible with the
//! Moleculer JS transmit middlewares.
//!
//! JS applies `middlewares: [A, B]` so that `B` runs first on send and `A` last
//! (the reverse on receive). In Rust the outer wrapper runs first on send, so
//! `[Compression, Encryption]` in JS is `Encryption::new(Compression::new(t, ..), ..)`.
//!
//! Moleculer also transforms the gossip packets of its TCP transporter; these wrappers leave
//! them as they are, so do not use them around `Tcp` in a cluster with Moleculer nodes.

mod transmit;

#[cfg(feature = "compression")]
mod compression;
#[cfg(feature = "encryption")]
mod encryption;

pub use transmit::{Codec, Transmit};

#[cfg(feature = "compression")]
pub use compression::{Compression, CompressionCodec, CompressionMethod};
#[cfg(feature = "encryption")]
pub use encryption::{Encryption, EncryptionCodec};

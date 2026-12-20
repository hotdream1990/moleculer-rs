//! Compression and encryption wrappers for any transporter, compatible with the
//! Moleculer JS transmit middlewares.
//!
//! JS applies `middlewares: [A, B]` so that `B` runs first on send and `A` last
//! (the reverse on receive). In Rust the outer wrapper runs first on send, so
//! `[Compression, Encryption]` in JS is `Encryption::new(Compression::new(t, ..), ..)`.
//!
//! The order must match the cluster. JS `[Encryption, Compression]`, i.e.
//! `Compression::new(Encryption::new(t, ..), ..)`, decrypts before it inflates, so whoever
//! lacks the key cannot make a node inflate anything. With the other order the inflate cap
//! (`Compression::max_inflated_size`) is the only guard.
//!
//! Moleculer also transforms the gossip packets of its TCP transporter; these wrappers leave
//! them as they are, so do not use them around `Tcp` in a cluster with Moleculer nodes.

mod error;
mod transmit;

#[cfg(feature = "compression")]
mod compression;
#[cfg(feature = "encryption")]
mod encryption;

pub use error::CodecError;
pub use transmit::{Codec, Transmit};

#[cfg(feature = "compression")]
pub use compression::{Compression, CompressionCodec, CompressionMethod};
#[cfg(feature = "encryption")]
pub use encryption::{Encryption, EncryptionCodec};

use std::fmt;

/// Why a packet could not be encoded or decoded, or a codec could not be built.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CodecError {
    /// The packet is empty: it has not even the flag byte of the compression format.
    EmptyPacket,
    /// The packet inflates to more than `limit` bytes.
    #[non_exhaustive]
    Inflated {
        /// The cap, see `Compression::max_inflated_size`.
        limit: usize,
    },
    /// The password of an `Encryption` is not 16, 24 or 32 bytes.
    InvalidKey,
    /// The IV of an `Encryption` is not 16 bytes.
    InvalidIv,
    /// Any other failure: the message of the compression or cipher library, or of a [`Codec`]
    /// of your own.
    ///
    /// [`Codec`]: crate::Codec
    Failed(String),
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyPacket => f.write_str("empty packet"),
            Self::Inflated { limit } => write!(f, "packet inflates to more than {limit} bytes"),
            Self::InvalidKey => {
                f.write_str("the password must be 16, 24 or 32 bytes (AES-128, -192 or -256)")
            }
            Self::InvalidIv => f.write_str("the aes-cbc iv must be 16 bytes"),
            Self::Failed(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for CodecError {}

impl From<CodecError> for moleculer_rs_core::Error {
    fn from(err: CodecError) -> Self {
        Self::new(err.to_string(), 500, "TRANSMIT_CODEC_ERROR")
    }
}

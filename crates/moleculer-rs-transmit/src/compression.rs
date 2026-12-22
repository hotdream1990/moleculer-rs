// Ported from moleculerjs/moleculer src/middlewares/transmit/compression.js

use std::io::{Read, Write};

use flate2::{
    Compression as Level,
    read::{DeflateDecoder, GzDecoder, ZlibDecoder},
    write::{DeflateEncoder, GzEncoder, ZlibEncoder},
};

use crate::{Codec, CodecError, Transmit};

/// Compression method, named like the JS `method` option.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompressionMethod {
    /// zlib format (JS `deflate`).
    #[default]
    Deflate,
    /// Raw deflate (JS `deflateRaw`).
    DeflateRaw,
    /// gzip.
    Gzip,
}

/// Packets shorter than this many bytes are sent stored, as in Moleculer JS (`threshold: "1KB"`).
const DEFAULT_THRESHOLD: usize = 1024;

/// Default cap on what a received packet may inflate to: deflate expands about 1000 times,
/// so a small packet could otherwise cost hundreds of MiB of memory and CPU.
const DEFAULT_MAX_INFLATED: usize = 8 * 1024 * 1024;

/// Wire format: 1 flag byte (`0` stored, `1` compressed) followed by the payload.
#[derive(Debug, Clone)]
pub struct CompressionCodec {
    method: CompressionMethod,
    threshold: Option<usize>,
    max_inflated: usize,
}

/// Compresses packets like the JS `Compression` middleware.
///
/// ```
/// use moleculer_rs_transmit::{Compression, CompressionMethod};
///
/// // A transporter is any `Transporter`; `()` stands in here.
/// let packed = Compression::new((), CompressionMethod::Gzip)
///     .threshold(512)
///     .max_inflated_size(1 << 20);
/// ```
pub type Compression<T> = Transmit<T, CompressionCodec>;

impl<T> Transmit<T, CompressionCodec> {
    /// Wraps `inner`. Packets shorter than 1024 bytes are sent stored, as in Moleculer JS;
    /// see [`threshold`](Self::threshold).
    pub fn new(inner: T, method: CompressionMethod) -> Self {
        Self::wrap(
            inner,
            CompressionCodec {
                method,
                threshold: Some(DEFAULT_THRESHOLD),
                max_inflated: DEFAULT_MAX_INFLATED,
            },
        )
    }

    /// Sets the size below which a packet is sent stored, not compressed. Default: 1024 bytes.
    /// `0` compresses every packet.
    pub fn threshold(self, bytes: usize) -> Self {
        let threshold = Some(bytes).filter(|bytes| *bytes > 0);
        let codec = CompressionCodec {
            threshold,
            ..(*self.codec).clone()
        };
        Self::wrap(self.inner, codec)
    }

    /// Sets the most bytes a received packet may inflate to (default 8 MiB). A bigger packet
    /// is dropped with a warning, like any packet that fails to decode. Raise it only if your
    /// services really exchange packets above this size once uncompressed.
    ///
    /// Behaviour change: this cap used to be a fixed 256 MiB.
    pub fn max_inflated_size(self, bytes: usize) -> Self {
        let codec = CompressionCodec {
            max_inflated: bytes,
            ..(*self.codec).clone()
        };
        Self::wrap(self.inner, codec)
    }
}

impl Codec for CompressionCodec {
    fn encode(&self, data: Vec<u8>) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::with_capacity(data.len() / 2 + 8);
        if self.threshold.is_some_and(|t| data.len() < t) {
            out.push(0);
            out.extend_from_slice(&data);
            return Ok(out);
        }
        out.push(1);
        let err = |e: std::io::Error| CodecError::Failed(e.to_string());
        match self.method {
            CompressionMethod::Deflate => {
                let mut w = ZlibEncoder::new(out, Level::default());
                w.write_all(&data).map_err(err)?;
                w.finish().map_err(err)
            }
            CompressionMethod::DeflateRaw => {
                let mut w = DeflateEncoder::new(out, Level::default());
                w.write_all(&data).map_err(err)?;
                w.finish().map_err(err)
            }
            CompressionMethod::Gzip => {
                let mut w = GzEncoder::new(out, Level::default());
                w.write_all(&data).map_err(err)?;
                w.finish().map_err(err)
            }
        }
    }

    fn decode(&self, data: &[u8]) -> Result<Vec<u8>, CodecError> {
        let (flag, body) = data.split_first().ok_or(CodecError::EmptyPacket)?;
        if *flag == 0 {
            return Ok(body.to_vec());
        }
        let (mut out, max) = (Vec::new(), self.max_inflated);
        match self.method {
            CompressionMethod::Deflate => inflate(ZlibDecoder::new(body), &mut out, max),
            CompressionMethod::DeflateRaw => inflate(DeflateDecoder::new(body), &mut out, max),
            CompressionMethod::Gzip => inflate(GzDecoder::new(body), &mut out, max),
        }?;
        Ok(out)
    }
}

/// Reads at most `max + 1` bytes, so an oversized packet stops there and fails.
fn inflate(decoder: impl Read, out: &mut Vec<u8>, max: usize) -> Result<(), CodecError> {
    decoder
        .take((max as u64).saturating_add(1))
        .read_to_end(out)
        .map_err(|e| CodecError::Failed(e.to_string()))?;
    match out.len() > max {
        true => Err(CodecError::Inflated { limit: max }),
        false => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn codec(method: CompressionMethod) -> Compression<()> {
        Compression::new((), method)
    }

    #[test]
    fn packets_below_the_threshold_are_stored() {
        let packed = codec(CompressionMethod::Deflate);
        assert_eq!(packed.codec.encode(vec![7; 10]).unwrap()[0], 0);
        assert_eq!(packed.codec.encode(vec![7; 2000]).unwrap()[0], 1);
        let always = codec(CompressionMethod::Deflate).threshold(0);
        assert_eq!(always.codec.encode(vec![7; 10]).unwrap()[0], 1);
        let higher = codec(CompressionMethod::Deflate).threshold(5000);
        assert_eq!(higher.codec.encode(vec![7; 2000]).unwrap()[0], 0);
    }

    #[test]
    fn every_method_round_trips() {
        for method in [
            CompressionMethod::Deflate,
            CompressionMethod::DeflateRaw,
            CompressionMethod::Gzip,
        ] {
            let packed = codec(method).threshold(0);
            let sent = packed.codec.encode(b"hello hello hello".to_vec()).unwrap();
            assert_eq!(packed.codec.decode(&sent).unwrap(), b"hello hello hello");
        }
    }

    #[test]
    fn errors_are_typed() {
        let packed = codec(CompressionMethod::Gzip)
            .threshold(0)
            .max_inflated_size(10);
        assert_eq!(packed.codec.decode(&[]), Err(CodecError::EmptyPacket));
        let sent = packed.codec.encode(vec![0; 100]).unwrap();
        let err = packed.codec.decode(&sent).unwrap_err();
        assert_eq!(err, CodecError::Inflated { limit: 10 });
        assert_eq!(err.to_string(), "packet inflates to more than 10 bytes");
    }
}

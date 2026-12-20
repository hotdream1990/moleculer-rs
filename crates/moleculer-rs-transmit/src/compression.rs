// Ported from moleculerjs/moleculer src/middlewares/transmit/compression.js

use std::io::{Read, Write};

use flate2::{
    Compression as Level,
    read::{DeflateDecoder, GzDecoder, ZlibDecoder},
    write::{DeflateEncoder, GzEncoder, ZlibEncoder},
};

use crate::{Codec, Transmit};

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
pub type Compression<T> = Transmit<T, CompressionCodec>;

impl<T> Transmit<T, CompressionCodec> {
    /// Wraps `inner`. Packets shorter than `threshold` bytes are sent stored
    /// (JS default is `Some(1024)`; `None` always compresses).
    pub fn new(inner: T, method: CompressionMethod, threshold: Option<usize>) -> Self {
        Self::wrap(
            inner,
            CompressionCodec {
                method,
                threshold,
                max_inflated: DEFAULT_MAX_INFLATED,
            },
        )
    }

    /// Sets the most bytes a received packet may inflate to (default 8 MiB). A bigger packet
    /// is dropped with a warning, like any packet that fails to decode. Raise it only if your
    /// services really exchange packets above this size once uncompressed.
    ///
    /// Behaviour change: this cap used to be a fixed 256 MiB.
    pub fn with_max_inflated(self, bytes: usize) -> Self {
        let codec = CompressionCodec {
            max_inflated: bytes,
            ..(*self.codec).clone()
        };
        Self::wrap(self.inner, codec)
    }
}

impl Codec for CompressionCodec {
    fn encode(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        let mut out = Vec::with_capacity(data.len() / 2 + 8);
        if self.threshold.is_some_and(|t| data.len() < t) {
            out.push(0);
            out.extend_from_slice(&data);
            return Ok(out);
        }
        out.push(1);
        let err = |e: std::io::Error| e.to_string();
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

    fn decode(&self, data: &[u8]) -> Result<Vec<u8>, String> {
        let (flag, body) = data.split_first().ok_or("empty packet")?;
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
fn inflate(decoder: impl Read, out: &mut Vec<u8>, max: usize) -> Result<(), String> {
    decoder
        .take(max as u64 + 1)
        .read_to_end(out)
        .map_err(|e| e.to_string())?;
    match out.len() > max {
        true => Err(format!("packet inflates to more than {max} bytes")),
        false => Ok(()),
    }
}

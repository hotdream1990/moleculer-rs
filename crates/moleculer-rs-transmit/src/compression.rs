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
pub enum CompressionMethod {
    /// zlib format (JS `deflate`).
    #[default]
    Deflate,
    /// Raw deflate (JS `deflateRaw`).
    DeflateRaw,
    /// gzip.
    Gzip,
}

/// The most a received packet may inflate to: a few bytes of deflate expand to gigabytes.
/// (Packets are far smaller: NATS caps them at 64 MB, JS strings at 512 MB.)
const MAX_INFLATED: u64 = 256 * 1024 * 1024;

/// Wire format: 1 flag byte (`0` stored, `1` compressed) followed by the payload.
#[derive(Debug, Clone)]
pub struct CompressionCodec {
    method: CompressionMethod,
    threshold: Option<usize>,
}

/// Compresses packets like the JS `Compression` middleware.
pub type Compression<T> = Transmit<T, CompressionCodec>;

impl<T> Transmit<T, CompressionCodec> {
    /// Wraps `inner`. Packets shorter than `threshold` bytes are sent stored
    /// (JS default is `Some(1024)`; `None` always compresses).
    pub fn new(inner: T, method: CompressionMethod, threshold: Option<usize>) -> Self {
        Self::wrap(inner, CompressionCodec { method, threshold })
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
        let mut out = Vec::new();
        match self.method {
            CompressionMethod::Deflate => inflate(ZlibDecoder::new(body), &mut out),
            CompressionMethod::DeflateRaw => inflate(DeflateDecoder::new(body), &mut out),
            CompressionMethod::Gzip => inflate(GzDecoder::new(body), &mut out),
        }?;
        Ok(out)
    }
}

fn inflate(decoder: impl Read, out: &mut Vec<u8>) -> Result<(), String> {
    decoder
        .take(MAX_INFLATED + 1)
        .read_to_end(out)
        .map_err(|e| e.to_string())?;
    match out.len() as u64 > MAX_INFLATED {
        true => Err(format!("packet inflates to more than {MAX_INFLATED} bytes")),
        false => Ok(()),
    }
}

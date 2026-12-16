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
            CompressionMethod::Deflate => ZlibDecoder::new(body).read_to_end(&mut out),
            CompressionMethod::DeflateRaw => DeflateDecoder::new(body).read_to_end(&mut out),
            CompressionMethod::Gzip => GzDecoder::new(body).read_to_end(&mut out),
        }
        .map_err(|e| e.to_string())?;
        Ok(out)
    }
}

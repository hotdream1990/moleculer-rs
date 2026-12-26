// Ported from body-parser 2: decompressing `gzip`, `deflate`, `br` and `zstd` request bodies,
// with zlib's errors.

use std::io::{ErrorKind, Read};

use flate2::read::{MultiGzDecoder, ZlibDecoder};
use moleculer_rs_core::Error;
use ruzstd::decoding::{
    FrameDecoder, StreamingDecoder,
    errors::{FrameDecoderError, ReadFrameHeaderError},
};

use crate::errors::{body_error, zlib_error};

/// Content codings the gateway can inflate, as body-parser on a Node with zstd.
pub(crate) fn supported(encoding: &str) -> bool {
    matches!(encoding, "gzip" | "deflate" | "br" | "zstd")
}

/// Inflates `data`; more than `limit` bytes of output is a 413, as in raw-body.
pub(crate) fn inflate(encoding: &str, data: &[u8], limit: usize) -> Result<Vec<u8>, Error> {
    match encoding {
        "br" => {
            return decoded(
                brotli(data, limit),
                limit,
                "Decompression failed",
                BROTLI_CODE,
            );
        }
        "zstd" => return decoded(zstd(data, limit), limit, ZSTD_MESSAGE, ZSTD_CODE),
        _ => {}
    }
    let gzip = encoding == "gzip";
    check_header(gzip, data)?;
    let mut out = Vec::new();
    let max = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    let read = if gzip {
        MultiGzDecoder::new(data).take(max).read_to_end(&mut out)
    } else {
        ZlibDecoder::new(data).take(max).read_to_end(&mut out)
    };
    match read {
        Ok(_) if out.len() > limit => Err(body_error(
            "request entity too large",
            413,
            "entity.too.large",
        )),
        Ok(_) => Ok(out),
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => Err(unexpected_end()),
        Err(e) => {
            let msg = e.to_string().to_ascii_lowercase();
            let reason = if msg.contains("crc") || msg.contains("checksum") {
                "incorrect data check"
            } else {
                "invalid block type"
            };
            Err(zlib_error(reason, "Z_DATA_ERROR"))
        }
    }
}

// What Node reports for a body that is not Brotli or zstd data at all.
const BROTLI_CODE: &str = "ERR__ERROR_FORMAT_PADDING_2";
const ZSTD_MESSAGE: &str = "Unknown frame descriptor";
const ZSTD_CODE: &str = "ZSTD_error_prefix_unknown";

fn brotli(data: &[u8], limit: usize) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    brotli_decompressor::Decompressor::new(data, 4096)
        .take(max_read(limit))
        .read_to_end(&mut out)?;
    Ok(out)
}

/// Every frame of `data`, as zlib on Node reads them.
fn zstd(mut data: &[u8], limit: usize) -> std::io::Result<Vec<u8>> {
    let invalid = |e: String| std::io::Error::new(ErrorKind::InvalidData, e);
    // A decoder buffers a whole window before it gives anything back, past any `limit`.
    let mut decoder = FrameDecoder::new();
    decoder.set_max_window_size(max_read(limit).max(ZSTD_WINDOW));
    let mut out = Vec::new();
    loop {
        match StreamingDecoder::new_with_decoder(&mut data, &mut decoder) {
            Ok(frame) => {
                let left = max_read(limit).saturating_sub(out.len() as u64);
                frame.take(left).read_to_end(&mut out)?;
            }
            Err(FrameDecoderError::ReadFrameHeaderError(ReadFrameHeaderError::SkipFrame {
                length,
                ..
            })) => {
                data = usize::try_from(length)
                    .ok()
                    .and_then(|n| data.get(n..))
                    .ok_or_else(|| invalid("Truncated skippable frame".into()))?;
            }
            Err(e) => return Err(invalid(e.to_string())),
        }
        if data.is_empty() || out.len() > limit {
            return Ok(out);
        }
    }
}

/// The window every zstd encoder level up to 19 stays within.
const ZSTD_WINDOW: u64 = 8 * 1024 * 1024;

/// One byte past `limit`, to tell a body at the limit from one over it.
fn max_read(limit: usize) -> u64 {
    u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1)
}

/// The result of a Brotli or zstd decoder, with body-parser's 413 and Node's error.
fn decoded(
    res: std::io::Result<Vec<u8>>,
    limit: usize,
    message: &str,
    code: &str,
) -> Result<Vec<u8>, Error> {
    match res {
        Ok(out) if out.len() > limit => Err(body_error(
            "request entity too large",
            413,
            "entity.too.large",
        )),
        Ok(out) => Ok(out),
        Err(_) => Err(zlib_error(message, code)),
    }
}

fn unexpected_end() -> Error {
    zlib_error("unexpected end of file", "Z_BUF_ERROR")
}

/// The header checks of zlib's `inflate`, whose messages Node shows.
fn check_header(gzip: bool, data: &[u8]) -> Result<(), Error> {
    let [first, second, ..] = *data else {
        return Err(unexpected_end());
    };
    let bad = |reason| Err(zlib_error(reason, "Z_DATA_ERROR"));
    if gzip {
        return match (first, second, data.get(2)) {
            (0x1f, 0x8b, None) => Err(unexpected_end()),
            (0x1f, 0x8b, Some(8)) => Ok(()),
            (0x1f, 0x8b, Some(_)) => bad("unknown compression method"),
            _ => bad("incorrect header check"),
        };
    }
    if ((u16::from(first) << 8) + u16::from(second)) % 31 != 0 {
        bad("incorrect header check")
    } else if first & 0x0f != 8 {
        bad("unknown compression method")
    } else if (first >> 4) > 7 {
        bad("invalid window size")
    } else {
        Ok(())
    }
}

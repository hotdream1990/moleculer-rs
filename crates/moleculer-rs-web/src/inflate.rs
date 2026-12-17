// Ported from body-parser 2: decompressing `gzip` and `deflate` request bodies, with zlib's errors.

use std::io::{ErrorKind, Read};

use flate2::read::{MultiGzDecoder, ZlibDecoder};
use moleculer_rs_core::Error;

use crate::errors::{body_error, zlib_error};

/// Content codings the gateway can inflate. `br` and `zstd` are not supported.
pub(crate) fn supported(encoding: &str) -> bool {
    matches!(encoding, "gzip" | "deflate")
}

/// Inflates `data`; more than `limit` bytes of output is a 413, as in raw-body.
pub(crate) fn inflate(encoding: &str, data: &[u8], limit: usize) -> Result<Vec<u8>, Error> {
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

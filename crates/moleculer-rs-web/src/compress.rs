// Response compression, behaving like the `compression` middleware of Express: br, gzip and
// deflate, only for compressible types, streams flushed chunk by chunk.

use std::io::Write;

use bytes::Bytes;
use flate2::write::{GzEncoder, ZlibEncoder};
use futures_util::{StreamExt, stream::BoxStream};
use hyper::{
    HeaderMap, Method,
    body::Frame,
    header::{
        ACCEPT_ENCODING, ACCEPT_RANGES, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH,
        CONTENT_RANGE, CONTENT_TYPE, ETAG, HeaderValue, VARY,
    },
};

use crate::{
    response::{Body, Resp},
    server::{file_frames, stream_frames},
};

/// Bodies above this are compressed on a blocking thread.
const BLOCKING: usize = 128 * 1024;

/// Compression of responses with `br`, `gzip` or `deflate`, whichever the client accepts (`br`
/// first). Off unless set, on the gateway ([`Settings::compression`](crate::Settings)), a route
/// ([`RouteConfig::compression`](crate::RouteConfig)) or the static files
/// ([`AssetsOptions::compression`](crate::AssetsOptions)).
///
/// Only compressible types are compressed (text, JSON, JavaScript, XML, SVG, wasm, ...). A
/// response with `Cache-Control: no-transform` or its own `Content-Encoding`, a `206` and a
/// `HEAD` are sent as they are. A stream reply is flushed after each chunk, so server-sent
/// events arrive as they are sent.
///
/// Do not turn it on behind a proxy that compresses already. Compressing a response that holds
/// both a secret and text the requester chose can leak the secret through its size (BREACH):
/// leave such routes off.
///
/// ```
/// use moleculer_rs_web::{Compression, RouteConfig, Settings};
///
/// let mut settings = Settings::default();
/// settings.compression = Some(Compression::default());
/// // Except here.
/// settings.routes = vec![RouteConfig::new("/auth").compression(Compression::off())];
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Compression {
    /// Default: true. [`Compression::off`] sets false, to turn it off below a gateway-wide one.
    pub enabled: bool,
    /// A body of known length under this is sent as it is. Default: 1024 bytes.
    pub threshold: usize,
    /// Brotli quality, 0 to 11. Default: 4.
    pub brotli_quality: u32,
    /// gzip and deflate level, 0 to 9. Default: 6.
    pub gzip_level: u32,
}

impl Default for Compression {
    fn default() -> Self {
        Self {
            enabled: true,
            threshold: 1024,
            brotli_quality: 4,
            gzip_level: 6,
        }
    }
}

impl Compression {
    /// No compression.
    #[must_use]
    pub fn off() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }

    /// Sets [`threshold`](Self::threshold).
    #[must_use]
    pub fn threshold(mut self, bytes: usize) -> Self {
        self.threshold = bytes;
        self
    }

    /// Sets [`brotli_quality`](Self::brotli_quality).
    #[must_use]
    pub fn brotli_quality(mut self, quality: u32) -> Self {
        self.brotli_quality = quality.min(11);
        self
    }

    /// Sets [`gzip_level`](Self::gzip_level).
    #[must_use]
    pub fn gzip_level(mut self, level: u32) -> Self {
        self.gzip_level = level.min(9);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Coding {
    Br,
    Gzip,
    Deflate,
}

impl Coding {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Br => "br",
            Self::Gzip => "gzip",
            Self::Deflate => "deflate",
        }
    }
}

/// The codings the client accepts, the preferred first: highest `q`, then br, gzip, deflate.
/// None above an `identity` it asks for more.
pub(crate) fn accepted(headers: &HeaderMap) -> Vec<Coding> {
    let listed: Vec<(String, f32)> = headers
        .get_all(ACCEPT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|item| {
            let mut parts = item.split(';');
            let name = parts.next()?.trim().to_ascii_lowercase();
            let q = parts
                .find_map(|p| p.trim().strip_prefix("q="))
                .map_or(Some(1.0), |q| q.parse().ok())?;
            (!name.is_empty()).then_some((name, q))
        })
        .collect();
    let q = |name: &str| listed.iter().find(|(n, _)| n == name).map(|(_, q)| *q);
    let identity = q("identity").unwrap_or(0.0);
    let mut out: Vec<(Coding, f32)> = [Coding::Br, Coding::Gzip, Coding::Deflate]
        .into_iter()
        .filter_map(|c| Some((c, q(c.name()).or_else(|| q("*"))?)))
        .filter(|&(_, q)| q > 0.0 && q >= identity)
        .collect();
    // Stable: equal `q` keeps the order above.
    out.sort_by(|a, b| b.1.total_cmp(&a.1));
    out.into_iter().map(|(c, _)| c).collect()
}

/// Whether a `Content-Type` is worth compressing, as the `compressible` package tells.
pub(crate) fn compressible(content_type: &str) -> bool {
    let kind = content_type.split(';').next().unwrap_or_default().trim();
    let kind = kind.to_ascii_lowercase();
    kind.starts_with("text/")
        || ["+json", "+xml", "+text"].iter().any(|s| kind.ends_with(s))
        || matches!(
            kind.as_str(),
            "application/json"
                | "application/javascript"
                | "application/x-javascript"
                | "application/xml"
                | "application/wasm"
                | "application/rtf"
                | "application/vnd.ms-fontobject"
                | "font/ttf"
                | "font/otf"
                | "image/bmp"
                | "image/x-icon"
                | "image/vnd.microsoft.icon"
        )
}

/// `Vary: Accept-Encoding`, unless the response names it already.
pub(crate) fn vary(headers: &mut HeaderMap) {
    let named = headers
        .get_all(VARY)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|t| t.trim() == "*" || t.trim().eq_ignore_ascii_case("accept-encoding"));
    if !named {
        headers.append(VARY, HeaderValue::from_static("Accept-Encoding"));
    }
}

/// Compresses the response when the setting, the request and the response allow it.
pub(crate) async fn apply(
    mut resp: Resp,
    setting: Option<Compression>,
    method: &Method,
    request: &HeaderMap,
) -> Resp {
    let Some(setting) = setting.filter(|s| s.enabled) else {
        return resp;
    };
    if resp.status == 304 {
        vary(&mut resp.headers);
        return resp;
    }
    if resp.status < 200 || matches!(resp.status, 204 | 206) || !transformable(&resp.headers) {
        return resp;
    }
    vary(&mut resp.headers);
    let length = match &resp.body {
        Body::Bytes(bytes) => Some(bytes.len()),
        Body::File(_, len) => usize::try_from(*len).ok(),
        Body::Stream(_) | Body::Frames(_) => None,
    };
    if method == Method::HEAD || length.is_some_and(|l| l == 0 || l < setting.threshold) {
        return resp;
    }
    let Some(coding) = accepted(request).first().copied() else {
        return resp;
    };
    resp.headers
        .insert(CONTENT_ENCODING, HeaderValue::from_static(coding.name()));
    resp.headers.remove(CONTENT_LENGTH);
    // Ranges are of the bytes before compression.
    resp.headers.remove(ACCEPT_RANGES);
    weaken_etag(&mut resp.headers);
    let encoder = Encoder::new(coding, setting);
    resp.body = match resp.body {
        Body::Bytes(bytes) => Body::Bytes(all(encoder, bytes).await),
        Body::File(file, len) => {
            Body::Frames(encoded(file_frames(file, len).boxed(), encoder, false))
        }
        Body::Stream(stream) => Body::Frames(encoded(stream_frames(stream).boxed(), encoder, true)),
        frames @ Body::Frames(_) => frames,
    };
    resp
}

fn transformable(headers: &HeaderMap) -> bool {
    let text = |name| {
        headers
            .get(name)
            .and_then(|v: &HeaderValue| v.to_str().ok())
    };
    !headers.contains_key(CONTENT_RANGE)
        && text(CONTENT_ENCODING).is_none_or(|e| e.eq_ignore_ascii_case("identity"))
        && !text(CACHE_CONTROL).is_some_and(|c| {
            c.split(',')
                .any(|d| d.trim().eq_ignore_ascii_case("no-transform"))
        })
        && text(CONTENT_TYPE).is_some_and(compressible)
}

/// The compressed bytes are not those a strong `ETag` was made of.
fn weaken_etag(headers: &mut HeaderMap) {
    let weak = headers
        .get(ETAG)
        .and_then(|v| v.to_str().ok())
        .filter(|tag| !tag.starts_with("W/"))
        .and_then(|tag| HeaderValue::from_str(&format!("W/{tag}")).ok());
    if let Some(tag) = weak {
        headers.insert(ETAG, tag);
    }
}

/// Writes go to a buffer, which is taken after each step. Writing to a `Vec` does not fail.
enum Encoder {
    Br(Box<brotli::CompressorWriter<Vec<u8>>>),
    Gzip(GzEncoder<Vec<u8>>),
    Deflate(ZlibEncoder<Vec<u8>>),
}

impl Encoder {
    fn new(coding: Coding, setting: Compression) -> Self {
        let level = flate2::Compression::new(setting.gzip_level.min(9));
        match coding {
            Coding::Br => Self::Br(Box::new(brotli::CompressorWriter::new(
                Vec::new(),
                4096,
                setting.brotli_quality.min(11),
                22,
            ))),
            Coding::Gzip => Self::Gzip(GzEncoder::new(Vec::new(), level)),
            Coding::Deflate => Self::Deflate(ZlibEncoder::new(Vec::new(), level)),
        }
    }

    fn push(&mut self, data: &[u8], flush: bool) -> std::io::Result<Bytes> {
        let writer: &mut dyn Write = match self {
            Self::Br(w) => w,
            Self::Gzip(w) => w,
            Self::Deflate(w) => w,
        };
        writer.write_all(data)?;
        if flush {
            writer.flush()?;
        }
        let out = match self {
            Self::Br(w) => w.get_mut(),
            Self::Gzip(w) => w.get_mut(),
            Self::Deflate(w) => w.get_mut(),
        };
        Ok(std::mem::take(out).into())
    }

    fn finish(self) -> std::io::Result<Bytes> {
        Ok(match self {
            Self::Br(w) => w.into_inner(),
            Self::Gzip(w) => w.finish()?,
            Self::Deflate(w) => w.finish()?,
        }
        .into())
    }
}

async fn all(mut encoder: Encoder, data: Bytes) -> Bytes {
    let large = data.len() > BLOCKING;
    let run = move || {
        let mut out = encoder.push(&data, false).unwrap_or_default().to_vec();
        out.extend_from_slice(&encoder.finish().unwrap_or_default());
        Bytes::from(out)
    };
    match large {
        true => tokio::task::spawn_blocking(run).await.unwrap_or_default(),
        false => run(),
    }
}

/// The frames of a body, compressed as they come; `flush` sends each on at once.
fn encoded(
    frames: BoxStream<'static, std::io::Result<Frame<Bytes>>>,
    encoder: Encoder,
    flush: bool,
) -> BoxStream<'static, std::io::Result<Frame<Bytes>>> {
    futures_util::stream::unfold(Some((frames, encoder)), move |state| async move {
        let (mut frames, mut encoder) = state?;
        loop {
            let (out, state) = match frames.next().await {
                Some(Ok(frame)) => {
                    let data = frame.into_data().unwrap_or_default();
                    match encoder.push(&data, flush) {
                        // An empty chunk would end a chunked body.
                        Ok(out) if out.is_empty() => continue,
                        Ok(out) => (Ok(out), Some((frames, encoder))),
                        Err(err) => (Err(err), None),
                    }
                }
                // The response is aborted: no end of the compressed stream is written.
                Some(Err(err)) => (Err(err), None),
                None => match encoder.finish() {
                    Ok(out) if out.is_empty() => return None,
                    out => (out, None),
                },
            };
            return Some((out.map(Frame::data), state));
        }
    })
    .boxed()
}

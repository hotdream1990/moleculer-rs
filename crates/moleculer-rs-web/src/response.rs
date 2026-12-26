// Ported from moleculer-web `sendResponse` and `sendError`: how a value or error becomes HTTP.

use bytes::Bytes;
use futures_util::stream::BoxStream;
use hyper::{
    HeaderMap,
    body::Frame,
    header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderName, HeaderValue, TRANSFER_ENCODING},
};
use moleculer_rs_core::{Error, Map, Stream, Value};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Serialize, Serializer, ser::SerializeMap, ser::SerializeSeq};

use crate::{
    errors::{error_body, status_of},
    etag::Etag,
    static_http::is_fresh,
};

const JSON_TYPE: &str = "application/json; charset=utf-8";
/// Characters `encodeURI` keeps.
const URI_SAFE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b';')
    .remove(b',')
    .remove(b'/')
    .remove(b'?')
    .remove(b':')
    .remove(b'@')
    .remove(b'&')
    .remove(b'=')
    .remove(b'+')
    .remove(b'$')
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'!')
    .remove(b'~')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')')
    .remove(b'#');

/// A finished response.
pub(crate) struct Resp {
    pub status: u16,
    pub reason: Option<String>,
    pub headers: HeaderMap,
    pub body: Body,
}

/// What a response carries: bytes, a part of a file sent as it is read, or the stream an
/// action answered with.
pub(crate) enum Body {
    Bytes(Bytes),
    File(tokio::fs::File, u64),
    Stream(Stream),
    /// A file or stream being compressed.
    Frames(BoxStream<'static, std::io::Result<Frame<Bytes>>>),
}

/// `responseType` and `responseHeaders` of the action schema.
#[derive(Default)]
pub(crate) struct Schema {
    pub response_type: Option<String>,
    pub headers: Map<String, Value>,
}

impl Schema {
    /// Reads the custom properties of an action definition.
    pub(crate) fn of(props: &Map<String, Value>) -> Self {
        Self {
            response_type: meta_str(props, "responseType"),
            headers: match props.get("responseHeaders") {
                Some(Value::Object(list)) => list.clone(),
                _ => Map::new(),
            },
        }
    }
}

/// What `response` needs besides the meta, headers and data.
pub(crate) struct Reply<'a> {
    pub head: bool,
    pub etag: &'a Etag,
    /// Headers of the request, for `etag` and freshness.
    pub req: &'a HeaderMap,
    pub schema: Schema,
    /// The stream the action answered with.
    pub stream: Option<Stream>,
}

impl From<Bytes> for Body {
    fn from(bytes: Bytes) -> Self {
        Self::Bytes(bytes)
    }
}

/// `JSON.stringify`: whole floats print as integers.
pub(crate) fn to_json(value: &Value) -> String {
    moleculer_rs_core::serde_json::to_string(&Js(value)).unwrap_or_default()
}

struct Js<'a>(&'a Value);

impl Serialize for Js<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Number(n) => match n
                .as_f64()
                .filter(|f| n.is_f64() && f.fract() == 0.0 && f.abs() < 9e15)
            {
                Some(f) => s.serialize_i64(f as i64),
                None => n.serialize(s),
            },
            Value::Array(a) => {
                let mut seq = s.serialize_seq(Some(a.len()))?;
                a.iter().try_for_each(|v| seq.serialize_element(&Js(v)))?;
                seq.end()
            }
            Value::Object(o) => {
                let mut map = s.serialize_map(Some(o.len()))?;
                o.iter()
                    .try_for_each(|(k, v)| map.serialize_entry(k, &Js(v)))?;
                map.end()
            }
            other => other.serialize(s),
        }
    }
}

/// `res.setHeader`: arrays make several lines; a bad value is `encodeURI`d.
pub(crate) fn set_header(headers: &mut HeaderMap, name: &str, value: &Value) {
    let Ok(name) = HeaderName::from_bytes(name.as_bytes()) else {
        return;
    };
    headers.remove(&name);
    let items = match value {
        Value::Array(a) => a.iter().map(text).collect(),
        v => vec![text(v)],
    };
    for item in items {
        if let Some(v) = header_value(&item) {
            headers.append(name.clone(), v);
        }
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        v => to_json(v),
    }
}

fn header_value(s: &str) -> Option<HeaderValue> {
    let valid = s
        .chars()
        .all(|c| c == '\t' || matches!(c, ' '..='~' | '\u{80}'..='\u{ff}'));
    if valid {
        let bytes: Vec<u8> = s.chars().map(|c| c as u8).collect();
        return HeaderValue::from_bytes(&bytes).ok();
    }
    HeaderValue::from_str(&utf8_percent_encode(s, URI_SAFE).to_string()).ok()
}

/// Truthy string of a meta value.
fn meta_str(meta: &Map<String, Value>, key: &str) -> Option<String> {
    meta.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Applies `$responseHeaders` and returns the `Content-Type` it asks for, if `kind` is unset.
fn apply_meta_headers(
    meta: &Map<String, Value>,
    headers: &mut HeaderMap,
    kind: &mut Option<String>,
) {
    let Some(Value::Object(list)) = meta.get("$responseHeaders") else {
        return;
    };
    for (key, value) in list {
        if key == "Content-Type" && kind.is_none() {
            *kind = Some(text(value));
        } else {
            set_header(headers, key, value);
        }
    }
}

/// `sendResponse`.
pub(crate) fn response(
    meta: Map<String, Value>,
    mut headers: HeaderMap,
    data: &Value,
    reply: Reply<'_>,
) -> Resp {
    let Reply {
        head,
        etag,
        req,
        schema,
        stream,
    } = reply;
    let mut status = match meta.get("$statusCode") {
        Some(Value::Number(n)) => n.as_u64(),
        Some(Value::String(s)) => s.trim().parse().ok(),
        _ => None,
    }
    .and_then(|c| u16::try_from(c).ok())
    // A 1xx cannot be the final status of a response.
    .filter(|c| (200..1000).contains(c))
    .unwrap_or(200);
    if status == 201 || ((300..400).contains(&status) && status != 304) {
        match meta
            .get("$location")
            .filter(|l| !l.is_null() && *l != &Value::String(String::new()))
        {
            Some(loc) => set_header(&mut headers, "Location", loc),
            None => {
                tracing::warn!("The 'ctx.meta.$location' is missing for status code '{status}'!")
            }
        }
    }
    // Headers of the action schema first; the meta overrides them.
    let mut kind = schema.response_type;
    for (key, value) in &schema.headers {
        set_header(&mut headers, key, value);
        if key == "Content-Type" && kind.is_none() {
            kind = Some(text(value));
        }
    }
    if let Some(custom) = meta_str(&meta, "$responseType") {
        kind = Some(custom);
    }
    apply_meta_headers(&meta, &mut headers, &mut kind);
    let mut buffer = false;
    let (ctype, body): (Option<String>, Vec<u8>) = match data {
        _ if stream.is_some() => (
            Some(kind.unwrap_or_else(|| "application/octet-stream".into())),
            Vec::new(),
        ),
        Value::Null => (None, Vec::new()),
        Value::Object(o)
            if o.get("type") == Some(&Value::String("Buffer".into()))
                && o.get("data").is_some_and(Value::is_array) =>
        {
            let bytes = o["data"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|b| b.as_f64().unwrap_or(0.0) as i64 as u8)
                .collect();
            buffer = true;
            (
                Some(kind.unwrap_or_else(|| "application/octet-stream".into())),
                bytes,
            )
        }
        Value::Object(_) | Value::Array(_) => (
            Some(kind.unwrap_or_else(|| JSON_TYPE.into())),
            to_json(data).into_bytes(),
        ),
        Value::String(s) if kind.is_some() => (kind, s.clone().into_bytes()),
        other => match kind {
            Some(kind) => (Some(kind), to_json(other).into_bytes()),
            None => (Some(JSON_TYPE.into()), to_json(other).into_bytes()),
        },
    };
    if let Some(ctype) = ctype.as_deref().and_then(header_value) {
        headers.insert(CONTENT_TYPE, ctype);
    }
    if buffer {
        headers.insert(CONTENT_LENGTH, body.len().into());
    }
    // Like JS, an empty string is no chunk, but an empty Buffer is; a stream gets no ETag.
    if (buffer || !body.is_empty())
        && !headers.contains_key("etag")
        && let Some(tag) = etag.generate(&body)
    {
        set_header(&mut headers, "ETag", &Value::String(tag));
    }
    // `data == null` ends the response before the freshness check.
    if (!data.is_null() || stream.is_some())
        && ((200..300).contains(&status) || status == 304)
        && is_fresh(
            req,
            headers.get("etag").and_then(|v| v.to_str().ok()),
            headers.get("last-modified").and_then(|v| v.to_str().ok()),
        )
    {
        status = 304;
    }
    let mut body = Bytes::from(body);
    let mut stream = stream;
    if status == 204 || status == 304 {
        headers.remove(CONTENT_TYPE);
        headers.remove(CONTENT_LENGTH);
        headers.remove(TRANSFER_ENCODING);
        body = Bytes::new();
        stream = None;
    }
    // HEAD ends the response unread; a Buffer keeps its `Content-Length`.
    if head {
        body = Bytes::new();
        stream = None;
    }
    Resp {
        status,
        reason: meta_str(&meta, "$statusMessage"),
        headers,
        body: stream.map_or_else(|| body.into(), Body::Stream),
    }
}

/// `sendError`: JSON body of the error, status from its code.
pub(crate) fn error_response(
    meta: Map<String, Value>,
    mut headers: HeaderMap,
    err: &Error,
) -> Resp {
    let mut kind = Some(JSON_TYPE.to_owned());
    if let Some(custom) = meta_str(&meta, "$responseType") {
        kind = Some(custom);
    }
    apply_meta_headers(&meta, &mut headers, &mut kind);
    if let Some(v) = kind.as_deref().and_then(header_value) {
        headers.insert(CONTENT_TYPE, v);
    }
    Resp {
        status: status_of(err),
        reason: None,
        headers,
        body: Bytes::from(error_body(err)).into(),
    }
}

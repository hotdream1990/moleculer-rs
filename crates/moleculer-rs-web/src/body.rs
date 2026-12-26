// Ported from body-parser 2 (json and urlencoded) as moleculer-web runs it, errors included.

use std::time::Instant;

use bytes::Bytes;
use http_body_util::{BodyExt, Limited};
use hyper::{
    HeaderMap,
    header::{CONTENT_LENGTH, CONTENT_TYPE},
    http::request::Parts,
};
use moleculer_rs_core::{Error, Serializer, Value, json};

use crate::{
    errors::body_error,
    inflate, mime,
    query::{self, Mode, QsOptions},
    request_body::RequestBody,
    settings::{BodyParsers, VerifyFn},
};

const JSON_TYPE: &str = "application/json";
const FORM_TYPE: &str = "application/x-www-form-urlencoded";
const RAW_TYPE: &str = "application/octet-stream";
const TEXT_TYPE: &str = "text/plain";
const TOO_LARGE: &str = "request entity too large";
const FORM_DEPTH: usize = 32;
const CONTEXT: usize = 10;

/// When the request must be fully received, set by the server from `requestTimeout`.
#[derive(Clone, Copy)]
pub(crate) struct Deadline(pub Instant);

/// The receive deadline of a request, if the server set one.
pub(crate) fn deadline(parts: &Parts) -> Option<Instant> {
    parts.extensions.get::<Deadline>().map(|d| d.0)
}

/// Reads and parses the body when a parser matches; `None` leaves `req.body` unset.
pub(crate) async fn parse(
    parsers: &BodyParsers,
    headers: &HeaderMap,
    body: &mut Option<RequestBody>,
    deadline: Option<Instant>,
) -> Result<Option<Value>, Error> {
    let has_body = headers.contains_key("transfer-encoding")
        || headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.trim().is_empty() || v.trim().parse::<f64>().is_ok());
    if !has_body {
        return Ok(None);
    }
    let ctype = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let media = ctype
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let Some(pick) = pick(parsers, &media) else {
        return Ok(None);
    };
    let (kind, limit, verify) = (pick.kind, pick.limit, pick.verify);
    let charset = ctype
        .split(';')
        .skip(1)
        .find_map(|p| {
            p.split_once('=')
                .filter(|(k, _)| k.trim().eq_ignore_ascii_case("charset"))
        })
        .map_or_else(
            || pick.default_charset.to_ascii_lowercase(),
            |(_, v)| v.trim().trim_matches('"').to_ascii_lowercase(),
        );
    let supported = match kind {
        Kind::Json => charset.starts_with("utf-"),
        Kind::Form => charset == "utf-8" || charset == "iso-8859-1",
        Kind::Raw | Kind::Text => true,
    };
    if !supported {
        return Err(unsupported_charset(&charset));
    }
    let encoding = content_encoding(headers);
    let identity = encoding == "identity";
    if !identity && !pick.inflate {
        return Err(body_error(
            "content encoding unsupported",
            415,
            "encoding.unsupported",
        ));
    }
    if !identity && !inflate::supported(&encoding) {
        return Err(body_error(
            format!("unsupported content encoding \"{encoding}\""),
            415,
            "encoding.unsupported",
        ));
    }
    // raw-body refuses a charset iconv does not know before it reads anything.
    if kind != Kind::Raw && !charset_known(&charset) {
        return Err(unsupported_charset(&charset));
    }
    // The declared length is of the compressed body, which raw-body does not check.
    let declared = headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<usize>().ok());
    if identity && declared.is_some_and(|n| n > limit) {
        return Err(body_error(TOO_LARGE, 413, "entity.too.large"));
    }
    let Some(incoming) = body.take() else {
        return Ok(None);
    };
    // A compressed body that is larger than the limit itself cannot inflate within it.
    let raw_limit = if identity {
        limit
    } else {
        limit.saturating_add(limit / 16 + 1024)
    };
    let raw = collect(incoming, raw_limit, deadline).await?;
    let raw = if identity {
        raw.to_vec()
    } else {
        inflate::inflate(&encoding, &raw, limit)?
    };
    if let Some(verify) = verify {
        (verify.0)(headers, &raw).map_err(verify_error)?;
    }
    if kind == Kind::Raw {
        // A Node.js `Buffer`, as it serializes to JSON.
        let data = Value::Array(raw.into_iter().map(Value::from).collect());
        return Ok(Some(json!({ "type": "Buffer", "data": data })));
    }
    let text = decode(&raw, &charset);
    match kind {
        Kind::Json => parse_json(&text, parsers.json.as_ref().is_some_and(|j| j.strict)),
        Kind::Form => {
            let form = parsers.urlencoded.as_ref();
            parse_form(
                &text,
                form.is_some_and(|u| u.extended),
                form.map_or(1000, |u| u.parameter_limit),
                charset == "iso-8859-1",
            )
        }
        _ => Ok(Value::String(text)),
    }
    .map(Some)
}

/// Whether the parser that takes a request with these headers is the raw one.
pub(crate) fn takes_raw(parsers: &BodyParsers, headers: &HeaderMap) -> bool {
    let ctype = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let media = ctype
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    pick(parsers, &media).is_some_and(|p| p.kind == Kind::Raw)
}

/// What body-parser makes of an error thrown by `verify`: a `MoleculerError` with the error's
/// code (403 if it has none) and type (`entity.verify.failed` if it has none).
fn verify_error(err: Error) -> Error {
    let code = if err.code == 0 { 403 } else { err.code };
    let kind = match err.kind.is_empty() {
        true => "entity.verify.failed",
        false => &err.kind,
    };
    body_error(err.message.clone(), code, kind)
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Json,
    Form,
    Raw,
    Text,
}

/// The parser that takes the request, in the order json, urlencoded, raw, text.
struct Pick<'a> {
    kind: Kind,
    limit: usize,
    inflate: bool,
    default_charset: &'a str,
    verify: Option<&'a VerifyFn>,
}

fn pick<'a>(parsers: &'a BodyParsers, media: &str) -> Option<Pick<'a>> {
    let accepts = |types: &Option<Vec<String>>, default: &str| match types {
        Some(list) => list.iter().any(|t| type_is(media, t)),
        None => type_is(media, default),
    };
    let make = |kind, limit, inflate, default_charset, verify| Pick {
        kind,
        limit,
        inflate,
        default_charset,
        verify,
    };
    if let Some(o) = parsers
        .json
        .as_ref()
        .filter(|o| accepts(&o.types, JSON_TYPE))
    {
        return Some(make(
            Kind::Json,
            o.limit,
            o.inflate,
            "utf-8",
            o.verify.as_ref(),
        ));
    }
    if let Some(o) = parsers
        .urlencoded
        .as_ref()
        .filter(|o| accepts(&o.types, FORM_TYPE))
    {
        return Some(make(
            Kind::Form,
            o.limit,
            o.inflate,
            "utf-8",
            o.verify.as_ref(),
        ));
    }
    if let Some(o) = parsers.raw.as_ref().filter(|o| accepts(&o.types, RAW_TYPE)) {
        return Some(make(
            Kind::Raw,
            o.limit,
            o.inflate,
            "utf-8",
            o.verify.as_ref(),
        ));
    }
    let o = parsers
        .text
        .as_ref()
        .filter(|o| accepts(&o.types, TEXT_TYPE))?;
    Some(make(
        Kind::Text,
        o.limit,
        o.inflate,
        &o.default_charset,
        o.verify.as_ref(),
    ))
}

fn unsupported_charset(charset: &str) -> Error {
    body_error(
        format!("unsupported charset \"{}\"", charset.to_uppercase()),
        415,
        "charset.unsupported",
    )
}

/// `type-is`: whether the lower-case media type matches an expected type, which may be an
/// extension (`json`), `urlencoded`, `multipart`, `+suffix`, or hold `*` wildcards.
fn type_is(media: &str, expected: &str) -> bool {
    let full = match expected {
        "urlencoded" => FORM_TYPE.to_owned(),
        "multipart" => "multipart/*".to_owned(),
        e if e.starts_with('+') => format!("*/*{e}"),
        e if !e.contains('/') => match mime::lookup(e) {
            Some(t) => t.to_owned(),
            None => return false,
        },
        e => e.to_owned(),
    };
    let (actual, want): (Vec<&str>, Vec<&str>) =
        (media.split('/').collect(), full.split('/').collect());
    if actual.len() != 2 || want.len() != 2 || media.is_empty() {
        return false;
    }
    if want[0] != "*" && want[0] != actual[0] {
        return false;
    }
    if let Some(suffix) = want[1].strip_prefix("*+") {
        return actual[1].len() + 1 >= want[1].len() && actual[1].ends_with(&format!("+{suffix}"));
    }
    want[1] == "*" || want[1] == actual[1]
}

/// Whether iconv-lite knows the charset.
fn charset_known(charset: &str) -> bool {
    matches!(
        charset,
        "utf-8"
            | "utf8"
            | "latin1"
            | "iso-8859-1"
            | "binary"
            | "ascii"
            | "us-ascii"
            | "utf-16le"
            | "utf16le"
            | "ucs2"
            | "ucs-2"
            | "utf-16be"
            | "utf16be"
            | "utf-16"
            | "utf16"
            | "windows-1252"
            | "windows1252"
            | "cp1252"
    )
}

/// Windows-1252 bytes 0x80 to 0x9F, which differ from ISO-8859-1 (the unused ones are U+FFFD, as iconv-lite has them).
const WINDOWS_1252: [char; 32] = [
    '€', '\u{fffd}', '‚', 'ƒ', '„', '…', '†', '‡', 'ˆ', '‰', 'Š', '‹', 'Œ', '\u{fffd}', 'Ž',
    '\u{fffd}', '\u{fffd}', '‘', '’', '“', '”', '•', '–', '—', '˜', '™', 'š', '›', 'œ', '\u{fffd}',
    'ž', 'Ÿ',
];

/// Decodes the body as iconv-lite does: a BOM is dropped, bad bytes become U+FFFD.
fn decode(bytes: &[u8], charset: &str) -> String {
    let units = |be: bool, data: &[u8]| {
        let words = data.as_chunks::<2>().0.iter().map(|&pair| match be {
            true => u16::from_be_bytes(pair),
            false => u16::from_le_bytes(pair),
        });
        char::decode_utf16(words)
            .map(|r| r.unwrap_or(char::REPLACEMENT_CHARACTER))
            .collect::<String>()
    };
    let text = match charset {
        "latin1" | "iso-8859-1" | "binary" | "ascii" | "us-ascii" => {
            bytes.iter().map(|&b| char::from(b)).collect()
        }
        "windows-1252" | "windows1252" | "cp1252" => bytes
            .iter()
            .map(|&b| match b {
                0x80..=0x9f => WINDOWS_1252[usize::from(b - 0x80)],
                _ => char::from(b),
            })
            .collect(),
        "utf-16le" | "utf16le" | "ucs2" | "ucs-2" => units(false, bytes),
        "utf-16be" | "utf16be" => units(true, bytes),
        "utf-16" | "utf16" => match bytes {
            [0xFE, 0xFF, rest @ ..] => units(true, rest),
            [0xFF, 0xFE, rest @ ..] => units(false, rest),
            _ => units(false, bytes),
        },
        _ => String::from_utf8_lossy(bytes).into_owned(),
    };
    match text.strip_prefix('\u{FEFF}') {
        Some(rest) => rest.to_owned(),
        None => text,
    }
}

/// `Content-Encoding`, lowercased; several header lines join with a comma as in Node.
fn content_encoding(headers: &HeaderMap) -> String {
    let all: Vec<&str> = headers
        .get_all("content-encoding")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    match all.join(", ").to_ascii_lowercase() {
        e if e.is_empty() => "identity".to_owned(),
        e => e,
    }
}

/// Reads the body up to `limit` bytes before `deadline`.
async fn collect(
    incoming: RequestBody,
    limit: usize,
    deadline: Option<Instant>,
) -> Result<Bytes, Error> {
    let read = Limited::new(incoming, limit).collect();
    let result = match deadline {
        Some(at) => tokio::time::timeout_at(at.into(), read)
            .await
            .map_err(|_| body_error("Request Timeout", 408, "request.timeout"))?,
        None => read.await,
    };
    result.map(|b| b.to_bytes()).map_err(|e| {
        if e.downcast_ref::<http_body_util::LengthLimitError>()
            .is_some()
        {
            body_error(TOO_LARGE, 413, "entity.too.large")
        } else {
            body_error("request aborted", 400, "request.aborted")
        }
    })
}

fn parse_form(
    text: &str,
    extended: bool,
    parameter_limit: usize,
    latin1: bool,
) -> Result<Value, Error> {
    if text.is_empty() {
        return Ok(Value::Object(Default::default()));
    }
    let count = query::param_count(text);
    if count > parameter_limit {
        return Err(body_error(
            "too many parameters",
            413,
            "parameters.too.many",
        ));
    }
    // As body-parser: one array item per parameter, at least 100 when extended.
    let opts = QsOptions {
        depth: if extended { FORM_DEPTH } else { 0 },
        array_limit: if extended { count.max(100) } else { count },
        parameter_limit,
        ..QsOptions::default()
    };
    let mode = Mode {
        allow_prototypes: true,
        strict_depth: true,
        latin1,
    };
    query::parse(text, &opts, mode)
        .map(Value::Object)
        .map_err(|()| {
            body_error(
                "The input exceeded the depth",
                400,
                "querystring.parse.rangeError",
            )
        })
}

fn parse_json(text: &str, strict: bool) -> Result<Value, Error> {
    if text.is_empty() {
        return Ok(Value::Object(Default::default()));
    }
    let fail = |msg: String| body_error(msg, 400, "entity.parse.failed");
    let chars: Vec<char> = text.chars().collect();
    if strict {
        match chars
            .iter()
            .position(|c| !matches!(c, ' ' | '\t' | '\n' | '\r'))
        {
            None => return Err(fail("Unexpected end of JSON input".into())),
            Some(i) if chars[i] != '{' && chars[i] != '[' => {
                return Err(fail(unexpected(&chars, i)));
            }
            _ => {}
        }
    }
    let err = match moleculer_rs_core::serde_json::from_str::<Value>(text) {
        Ok(value) => return Ok(value),
        Err(err) => err,
    };
    // `JSON.stringify` writes a lone surrogate (a cut emoji) as an escape a Rust string cannot
    // hold: it is read as U+FFFD, as for the packets of the cluster.
    let cut = text.contains("\\ud") || text.contains("\\uD");
    match cut.then(|| Serializer::Json.decode::<Value>(text.as_bytes())) {
        Some(Ok(value)) => Ok(value),
        _ => Err(fail(v8_message(&chars, &err))),
    }
}

/// V8's wording of a JSON syntax error, as far as serde_json's errors allow.
fn v8_message(chars: &[char], err: &moleculer_rs_core::serde_json::Error) -> String {
    let pos = {
        let (mut line, mut col) = (1, 0);
        chars.iter().position(|&c| {
            col += 1;
            let hit = line == err.line() && col == err.column();
            if c == '\n' {
                line += 1;
                col = 0;
            }
            hit
        })
    }
    .unwrap_or(chars.len());
    if err.to_string().starts_with("recursion limit exceeded") {
        return "JSON is nested too deeply (at most 127 levels)".into();
    }
    if err.is_eof() || pos >= chars.len() {
        return "Unexpected end of JSON input".into();
    }
    if err.to_string().starts_with("trailing characters") {
        return format!("Unexpected non-whitespace character after JSON at position {pos}");
    }
    unexpected(chars, pos)
}

fn unexpected(chars: &[char], pos: usize) -> String {
    let len = chars.len();
    let token = chars[pos];
    let part = |from: usize, to: usize| chars[from..to].iter().collect::<String>();
    if len < CONTEXT * 2 + 1 {
        return format!(
            "Unexpected token '{token}', \"{}\" is not valid JSON",
            part(0, len)
        );
    }
    if pos < CONTEXT {
        format!(
            "Unexpected token '{token}', \"{}\"... is not valid JSON",
            part(0, pos + CONTEXT)
        )
    } else if pos < len - CONTEXT {
        format!(
            "Unexpected token '{token}', ...\"{}\"... is not valid JSON",
            part(pos - CONTEXT, pos + CONTEXT)
        )
    } else {
        format!(
            "Unexpected token '{token}', ...\"{}\" is not valid JSON",
            part(pos - CONTEXT, len)
        )
    }
}

// Ported from body-parser 2 (json and urlencoded) as moleculer-web runs it, errors included.

use std::time::Instant;

use bytes::Bytes;
use http_body_util::{BodyExt, Limited};
use hyper::{
    HeaderMap,
    body::Incoming,
    header::{CONTENT_LENGTH, CONTENT_TYPE},
    http::request::Parts,
};
use moleculer_rs_core::{Error, Value};

use crate::{errors::body_error, inflate, query, settings::BodyParsers};

const JSON_TYPE: &str = "application/json";
const FORM_TYPE: &str = "application/x-www-form-urlencoded";
const TOO_LARGE: &str = "request entity too large";
const PARAMETER_LIMIT: usize = 1000;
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
    body: &mut Option<Incoming>,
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
    let (json, limit, allow_inflate) = match (&parsers.json, &parsers.urlencoded) {
        (Some(j), _) if media == JSON_TYPE => (true, j.limit, j.inflate),
        (_, Some(u)) if media == FORM_TYPE => (false, u.limit, u.inflate),
        _ => return Ok(None),
    };
    let charset = ctype
        .split(';')
        .skip(1)
        .find_map(|p| {
            p.split_once('=')
                .filter(|(k, _)| k.trim().eq_ignore_ascii_case("charset"))
        })
        .map_or_else(
            || "utf-8".to_owned(),
            |(_, v)| v.trim().trim_matches('"').to_ascii_lowercase(),
        );
    let supported = if json {
        charset.starts_with("utf-")
    } else {
        charset == "utf-8" || charset == "iso-8859-1"
    };
    if !supported {
        return Err(body_error(
            format!("unsupported charset \"{}\"", charset.to_uppercase()),
            415,
            "charset.unsupported",
        ));
    }
    let encoding = content_encoding(headers);
    let identity = encoding == "identity";
    if !identity && !allow_inflate {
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
        limit + limit / 16 + 1024
    };
    let raw = collect(incoming, raw_limit, deadline).await?;
    let raw = if identity {
        raw.to_vec()
    } else {
        inflate::inflate(&encoding, &raw, limit)?
    };
    let text = String::from_utf8_lossy(&raw).into_owned();
    if json {
        let strict = parsers.json.as_ref().is_some_and(|j| j.strict);
        return parse_json(&text, strict).map(Some);
    }
    let extended = parsers.urlencoded.as_ref().is_some_and(|u| u.extended);
    parse_form(&text, extended).map(Some)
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
    incoming: Incoming,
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

fn parse_form(text: &str, extended: bool) -> Result<Value, Error> {
    if text.is_empty() {
        return Ok(Value::Object(Default::default()));
    }
    if query::param_count(text) > PARAMETER_LIMIT {
        return Err(body_error(
            "too many parameters",
            413,
            "parameters.too.many",
        ));
    }
    let depth = if extended { FORM_DEPTH } else { 0 };
    query::parse(text, depth, true)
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
    moleculer_rs_core::serde_json::from_str(text).map_err(|e| fail(v8_message(&chars, &e)))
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

//! Errors of moleculer-web, for hooks to return.

// Ported from moleculer-web src/errors.js and the error half of `sendError`.

use moleculer_rs_core::{Error, Map, Value};

use crate::response::to_json;

/// `UnAuthorizedError`: 401, type `INVALID_TOKEN` unless given.
pub fn unauthorized(kind: Option<&str>, data: Option<Value>) -> Error {
    make(
        "UnAuthorizedError",
        "Unauthorized",
        401,
        kind.or(Some("INVALID_TOKEN")),
        data,
    )
}

/// `ForbiddenError`: 403.
pub fn forbidden(kind: Option<&str>, data: Option<Value>) -> Error {
    make("ForbiddenError", "Forbidden", 403, kind, data)
}

/// `BadRequestError`: 400.
pub fn bad_request(kind: Option<&str>, data: Option<Value>) -> Error {
    make("BadRequestError", "Bad request", 400, kind, data)
}

/// `NotFoundError`: 404, type `NOT_FOUND` unless given.
pub fn not_found(kind: Option<&str>, data: Option<Value>) -> Error {
    make(
        "NotFoundError",
        "Not found",
        404,
        kind.or(Some("NOT_FOUND")),
        data,
    )
}

/// `RateLimitExceeded`: 429.
pub fn rate_limit_exceeded() -> Error {
    make("RateLimitExceeded", "Rate limit exceeded", 429, None, None)
}

/// `ServiceUnavailableError`: 503.
pub fn service_unavailable() -> Error {
    make(
        "ServiceUnavailableError",
        "Service unavailable",
        503,
        None,
        None,
    )
}

/// A body parser error, which moleculer-web wraps into a plain `MoleculerError`.
pub(crate) fn body_error(message: impl Into<String>, code: u16, kind: &str) -> Error {
    make("MoleculerError", message.into(), code, Some(kind), None)
}

/// A zlib error of a request body: shown as a 500 whose `code` is zlib's name (`Z_DATA_ERROR`).
pub(crate) fn zlib_error(message: &str, zcode: &str) -> Error {
    make(
        "MoleculerError",
        message,
        0,
        None,
        Some(Value::Object(Map::from_iter([(
            ZLIB_KEY.to_owned(),
            Value::String(zcode.to_owned()),
        )]))),
    )
}

/// Marks the data of a zlib error.
const ZLIB_KEY: &str = "$zlib";

/// `PayloadTooLarge`: 413, `PAYLOAD_TOO_LARGE`.
pub(crate) fn payload_too_large(data: Value) -> Error {
    make(
        "PayloadTooLarge",
        "Payload too large",
        413,
        Some("PAYLOAD_TOO_LARGE"),
        Some(data),
    )
}

/// `MoleculerClientError`: 400.
pub(crate) fn client_error(message: &str) -> Error {
    make("MoleculerClientError", message, 400, None, None)
}

/// A plain JS `Error`, which has no `code`: code 0 here, left out of the body.
pub(crate) fn plain_error(message: &str) -> Error {
    make("Error", message, 0, None, None)
}

/// A JS `TypeError`, as busboy throws for a request without Content-Type.
pub(crate) fn type_error(message: &str) -> Error {
    make("TypeError", message, 0, None, None)
}

/// A missing action behind a defined alias is a 503; any other error stays.
pub(crate) fn call_error(err: Error, action: &str, defined: bool) -> Error {
    let missing = err.name == "ServiceNotFoundError"
        && err
            .data
            .as_ref()
            .and_then(|d| d.get("action"))
            .and_then(Value::as_str)
            == Some(action);
    if defined && missing {
        service_unavailable()
    } else {
        err
    }
}

fn make(
    name: &str,
    message: impl Into<String>,
    code: u16,
    kind: Option<&str>,
    data: Option<Value>,
) -> Error {
    let mut err = Error::new(message, code, kind.unwrap_or_default());
    err.name = name.into();
    err.data = data;
    err
}

/// Status of an error response: its code when 400 to 598, else 500.
pub(crate) fn status_of(err: &Error) -> u16 {
    if (400..599).contains(&err.code) {
        err.code
    } else {
        500
    }
}

/// `reformatError`: `name`, `message`, `code`, `type` and `data`, in that order. `sendError`
/// wraps errors without a code in a `MoleculerError`, so they show code 500.
pub(crate) fn error_body(err: &Error) -> String {
    let zlib = err
        .data
        .as_ref()
        .and_then(|d| d.get(ZLIB_KEY))
        .and_then(Value::as_str);
    let code = match zlib {
        Some(name) => to_json(&name.into()),
        None => (if err.code == 0 { 500 } else { err.code }).to_string(),
    };
    let mut out = format!(
        "{{\"name\":{},\"message\":{},\"code\":{code}",
        to_json(&err.name.as_str().into()),
        to_json(&err.message.as_str().into()),
    );
    if !err.kind.is_empty() {
        out.push_str(&format!(",\"type\":{}", to_json(&err.kind.as_str().into())));
    }
    if let Some(data) = err.data.as_ref().filter(|_| zlib.is_none()) {
        let mut data = data.clone();
        // A missing node ID is `undefined` in JS, so it never shows.
        if let Some(map) = data
            .as_object_mut()
            .filter(|m| m.get("nodeID") == Some(&Value::Null))
        {
            map.remove("nodeID");
        }
        out.push_str(&format!(",\"data\":{}", to_json(&data)));
    }
    out.push('}');
    out
}

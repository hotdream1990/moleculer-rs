// The `onError` hook of moleculer-web: builds the HTTP answer to an error itself.

use std::sync::Arc;

use bytes::Bytes;
use hyper::{HeaderMap, header::CONTENT_TYPE};
use moleculer_rs_core::{Error, Value};

use crate::{
    response::{Resp, set_header, to_json},
    settings::Request,
};

/// `onError`: gets the request and the error; `None` leaves the default error response.
pub(crate) type OnError = Arc<dyn Fn(&Request, &Error) -> Option<ErrorReply> + Send + Sync>;

/// An HTTP answer built by an `onError` hook. Headers already set for the request (CORS,
/// `X-Request-ID`) stay unless the reply sets them again.
///
/// Build it with [`ErrorReply::new`], [`json`](ErrorReply::json) or [`text`](ErrorReply::text)
/// and the setters; the type is `#[non_exhaustive]`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ErrorReply {
    /// Status code.
    pub status: u16,
    /// Headers to set.
    pub headers: Vec<(String, String)>,
    /// Body.
    pub body: Vec<u8>,
}

impl ErrorReply {
    /// An empty answer with `status`.
    pub fn new(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    /// A JSON answer.
    pub fn json(status: u16, body: &Value) -> Self {
        Self::new(status)
            .header("Content-Type", "application/json; charset=utf-8")
            .body(to_json(body))
    }

    /// A plain text answer.
    pub fn text(status: u16, body: impl Into<String>) -> Self {
        Self::new(status)
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(body.into())
    }

    /// Sets a header.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Sets the body.
    pub fn body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }

    pub(crate) fn into_resp(self, mut headers: HeaderMap) -> Resp {
        headers.remove(CONTENT_TYPE);
        for (name, value) in &self.headers {
            set_header(&mut headers, name, &Value::String(value.clone()));
        }
        Resp {
            status: self.status,
            reason: None,
            headers,
            body: Bytes::from(self.body).into(),
        }
    }
}

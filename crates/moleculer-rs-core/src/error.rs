// Ported from moleculerjs/moleculer src/errors.js

use std::{
    fmt,
    ops::{Deref, DerefMut},
};

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

/// Result with the Moleculer [`Error`] by default.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Moleculer-compatible error, boxed to keep `Result` small. Serializes like Moleculer JS errors.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Error(Box<ErrorDetails>);

/// Fields of an [`Error`], reachable through `Deref`.
/// Deserialization is lenient: JS errors may carry `null` or string codes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ErrorDetails {
    /// Error class name, e.g. `ServiceNotFoundError`.
    #[serde(default, deserialize_with = "or_default")]
    pub name: String,
    /// Human readable message.
    #[serde(default, deserialize_with = "or_default")]
    pub message: String,
    /// HTTP-like status code.
    #[serde(default = "server_code", deserialize_with = "code")]
    pub code: u16,
    /// Machine readable type, e.g. `SERVICE_NOT_FOUND`.
    #[serde(
        rename = "type",
        default,
        deserialize_with = "or_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub kind: String,
    /// Extra data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    /// Whether the call can be retried.
    #[serde(default, deserialize_with = "or_default")]
    pub retryable: bool,
    /// Node where the error happened.
    #[serde(rename = "nodeID", default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

impl Error {
    fn of(name: &str, message: String, code: u16, kind: &str, data: Option<Value>) -> Self {
        Self(Box::new(ErrorDetails {
            name: name.into(),
            message,
            code,
            kind: kind.into(),
            data,
            retryable: false,
            node_id: None,
        }))
    }

    /// Marks the error as retryable, like `MoleculerRetryableError`.
    pub fn retryable(mut self) -> Self {
        self.retryable = true;
        self
    }

    /// Generic error (`MoleculerError`).
    pub fn new(message: impl Into<String>, code: u16, kind: impl Into<String>) -> Self {
        Self::of("MoleculerError", message.into(), code, "", None).with_kind(kind)
    }

    /// Client error (`MoleculerClientError`, code 400).
    pub fn client(message: impl Into<String>, kind: impl Into<String>) -> Self {
        Self::of("MoleculerClientError", message.into(), 400, "", None).with_kind(kind)
    }

    /// Retryable server error (`MoleculerServerError`, code 500).
    pub fn server(message: impl Into<String>) -> Self {
        Self::of("MoleculerServerError", message.into(), 500, "", None).retryable()
    }

    /// Invalid params (`ValidationError`, code 422).
    pub fn validation(message: impl Into<String>, data: Option<Value>) -> Self {
        Self::of(
            "ValidationError",
            message.into(),
            422,
            "VALIDATION_ERROR",
            data,
        )
    }

    /// No service registered for the action.
    pub fn service_not_found(action: &str, node_id: Option<&str>) -> Self {
        let message = match node_id {
            Some(node) => format!("Service '{action}' is not found on '{node}' node."),
            None => format!("Service '{action}' is not found."),
        };
        let data = json!({ "action": action, "nodeID": node_id });
        Self::of(
            "ServiceNotFoundError",
            message,
            404,
            "SERVICE_NOT_FOUND",
            Some(data),
        )
        .retryable()
    }

    /// Registered, but no endpoint is available.
    pub fn service_not_available(action: &str, node_id: Option<&str>) -> Self {
        let message = match node_id {
            Some(node) => format!("Service '{action}' is not available on '{node}' node."),
            None => format!("Service '{action}' is not available."),
        };
        let data = json!({ "action": action, "nodeID": node_id });
        Self::of(
            "ServiceNotAvailableError",
            message,
            404,
            "SERVICE_NOT_AVAILABLE",
            Some(data),
        )
        .retryable()
    }

    /// The call did not finish in time.
    pub fn request_timeout(action: &str, node_id: &str) -> Self {
        let message =
            format!("Request is timed out when call '{action}' action on '{node_id}' node.");
        let data = json!({ "action": action, "nodeID": node_id });
        Self::of(
            "RequestTimeoutError",
            message,
            504,
            "REQUEST_TIMEOUT",
            Some(data),
        )
        .retryable()
    }

    /// The target node left before answering.
    pub fn request_rejected(action: &str, node_id: &str) -> Self {
        let message =
            format!("Request is rejected when call '{action}' action on '{node_id}' node.");
        let data = json!({ "action": action, "nodeID": node_id });
        Self::of(
            "RequestRejectedError",
            message,
            503,
            "REQUEST_REJECTED",
            Some(data),
        )
        .retryable()
    }

    /// A bulkhead or request queue is full; `data` holds `action` (or `event`) and `nodeID`.
    pub fn queue_is_full(data: Value) -> Self {
        // As Moleculer, the message reads `action` even for an event's queue.
        let field = |key| match data.get(key) {
            Some(Value::String(s)) => s.clone(),
            _ => "undefined".to_owned(),
        };
        let message = format!(
            "Queue is full. Request '{}' action on '{}' node is rejected.",
            field("action"),
            field("nodeID")
        );
        Self::of("QueueIsFullError", message, 429, "QUEUE_FULL", Some(data)).retryable()
    }

    /// The transporter lost its connection (`BrokerDisconnectedError`, 502, retryable).
    pub fn broker_disconnected() -> Self {
        let message = "The broker's transporter has disconnected. Please try again when a connection is reestablished.";
        Self::of(
            "BrokerDisconnectedError",
            message.into(),
            502,
            "BAD_GATEWAY",
            None,
        )
        .retryable()
    }

    /// The parent context ran out of time before this call started.
    pub fn request_skipped(action: &str, node_id: &str) -> Self {
        let message =
            format!("Calling '{action}' is skipped because timeout reached on '{node_id}' node.");
        let data = json!({ "action": action, "nodeID": node_id });
        Self::of(
            "RequestSkippedError",
            message,
            514,
            "REQUEST_SKIPPED",
            Some(data),
        )
    }

    /// Nested calls went deeper than `max_call_level`.
    pub fn max_call_level(node_id: &str, level: u32) -> Self {
        let message = format!("Request level is reached the limit ({level}) on '{node_id}' node.");
        let data = json!({ "nodeID": node_id, "level": level });
        Self::of(
            "MaxCallLevelError",
            message,
            500,
            "MAX_CALL_LEVEL",
            Some(data),
        )
    }

    /// Sets the type.
    pub fn with_kind(mut self, kind: impl Into<String>) -> Self {
        self.kind = kind.into();
        self
    }

    /// Sets the extra data.
    pub fn with_data(mut self, data: Value) -> Self {
        self.data = Some(data);
        self
    }
}

impl Deref for Error {
    type Target = ErrorDetails;

    fn deref(&self) -> &ErrorDetails {
        &self.0
    }
}

impl DerefMut for Error {
    fn deref_mut(&mut self) -> &mut ErrorDetails {
        &mut self.0
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.name, self.message)
    }
}

impl std::error::Error for Error {}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Self::server(err.to_string())
    }
}

pub(crate) fn or_default<'de, D: Deserializer<'de>, T: Default + Deserialize<'de>>(
    d: D,
) -> Result<T, D::Error> {
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

fn server_code() -> u16 {
    500
}

fn code<'de, D: Deserializer<'de>>(d: D) -> Result<u16, D::Error> {
    let code = Option::<Value>::deserialize(d)?.and_then(|v| v.as_u64());
    Ok(code.and_then(|c| u16::try_from(c).ok()).unwrap_or(500))
}

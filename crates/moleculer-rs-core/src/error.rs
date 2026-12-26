// Ported from moleculerjs/moleculer src/errors.js

use std::{
    fmt,
    ops::{Deref, DerefMut},
};

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};

use crate::wire::any_value;

/// Result with the Moleculer [`Error`] by default.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Moleculer-compatible error, boxed to keep `Result` small. Serializes like Moleculer JS errors.
///
/// `{:?}`, which a `main` that returns this error prints, gives the name, the message and the
/// fields that are set on one line, then the stack; `{:#?}` gives every field.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Error(Box<ErrorDetails>);

/// Names [`ErrorDetails`] sends itself.
const STANDARD_FIELDS: [&str; 8] = [
    "name",
    "message",
    "code",
    "type",
    "data",
    "retryable",
    "nodeID",
    "stack",
];

/// Fields of an [`Error`], reachable through `Deref`.
/// Deserialization is lenient: JS errors may carry `null` or string codes, and any value
/// where a string belongs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ErrorDetails {
    /// Error class name, e.g. `ServiceNotFoundError`.
    #[serde(default, deserialize_with = "text")]
    pub name: String,
    /// Human readable message.
    #[serde(default, deserialize_with = "text")]
    pub message: String,
    /// HTTP-like status code.
    #[serde(default = "server_code", deserialize_with = "code")]
    pub code: u16,
    /// Machine readable type, e.g. `SERVICE_NOT_FOUND`.
    #[serde(
        rename = "type",
        default,
        deserialize_with = "text",
        skip_serializing_if = "String::is_empty"
    )]
    pub kind: String,
    /// Extra data.
    #[serde(
        default,
        deserialize_with = "data",
        skip_serializing_if = "Option::is_none"
    )]
    pub data: Option<Value>,
    /// Whether the call can be retried.
    #[serde(default, deserialize_with = "truthy")]
    pub retryable: bool,
    /// Node where the error happened.
    #[serde(
        rename = "nodeID",
        default,
        deserialize_with = "opt_text",
        skip_serializing_if = "Option::is_none"
    )]
    pub node_id: Option<String>,
    /// Stack trace as text, kept when a node sends one.
    #[serde(
        default,
        deserialize_with = "opt_text",
        skip_serializing_if = "Option::is_none"
    )]
    pub stack: Option<String>,
    /// Fields beyond the ones above, e.g. the `timestamp` a JS node adds with a custom
    /// `Regenerator`. They are kept so the error can travel on with them.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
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
            stack: None,
            extra: Map::new(),
        }))
    }

    /// Marks the error as retryable. A plain `MoleculerError` becomes a
    /// `MoleculerRetryableError`, as in Moleculer; other classes keep their name.
    pub fn retryable(mut self) -> Self {
        self.retryable = true;
        if self.name == "MoleculerError" {
            self.name = "MoleculerRetryableError".into();
        }
        self
    }

    /// Generic error (`MoleculerError`). Code `0` means 500, as `code || 500` in Moleculer.
    pub fn new(message: impl Into<String>, code: u16, kind: impl Into<String>) -> Self {
        let code = if code == 0 { 500 } else { code };
        Self::of("MoleculerError", message.into(), code, "", None).with_kind(kind)
    }

    /// Generic error that can be retried (`MoleculerRetryableError`).
    pub fn retryable_error(message: impl Into<String>, code: u16, kind: impl Into<String>) -> Self {
        Self::new(message, code, kind).retryable()
    }

    /// A service schema is wrong (`ServiceSchemaError`, 500).
    pub fn service_schema(message: impl Into<String>, data: Option<Value>) -> Self {
        let message = message.into();
        Self::of(
            "ServiceSchemaError",
            message,
            500,
            "SERVICE_SCHEMA_ERROR",
            data,
        )
    }

    /// The broker options are wrong (`BrokerOptionsError`, 500).
    pub fn broker_options(message: impl Into<String>, data: Option<Value>) -> Self {
        let message = message.into();
        Self::of(
            "BrokerOptionsError",
            message,
            500,
            "BROKER_OPTIONS_ERROR",
            data,
        )
    }

    /// A service, or the whole broker when `service` is `None`, did not stop in time
    /// (`GracefulStopTimeoutError`, 500). `service` is its name and version.
    pub fn graceful_stop_timeout(service: Option<(&str, Option<&str>)>) -> Self {
        let Some((name, version)) = service else {
            let message = "Unable to stop ServiceBroker gracefully.";
            return Self::of(
                "GracefulStopTimeoutError",
                message.into(),
                500,
                "GRACEFUL_STOP_TIMEOUT",
                None,
            );
        };
        let mut data = json!({ "name": name });
        if let Some(version) = version {
            data["version"] = version.into();
        }
        Self::of(
            "GracefulStopTimeoutError",
            format!("Unable to stop '{name}' service gracefully."),
            500,
            "GRACEFUL_STOP_TIMEOUT",
            Some(data),
        )
    }

    /// A node speaks another protocol version (`ProtocolVersionMismatchError`, 500). Moleculer
    /// sends `{ nodeID, actual, received }` as `data`.
    pub fn protocol_version_mismatch(data: Value) -> Self {
        Self::of(
            "ProtocolVersionMismatchError",
            "Protocol version mismatch.".into(),
            500,
            "PROTOCOL_VERSION_MISMATCH",
            Some(data),
        )
    }

    /// A packet cannot be read (`InvalidPacketDataError`, 500).
    pub fn invalid_packet_data(data: Option<Value>) -> Self {
        Self::of(
            "InvalidPacketDataError",
            "Invalid packet data.".into(),
            500,
            "INVALID_PACKET_DATA",
            data,
        )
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
        let data = action_data(action, node_id);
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
        let data = action_data(action, node_id);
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

    /// Sets the class name (`err.name`), as a subclass of `MoleculerClientError` has in Moleculer.
    /// See [`error_class!`](crate::error_class).
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Sets the HTTP-like status code.
    pub fn with_code(mut self, code: u16) -> Self {
        self.code = code;
        self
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

    /// Sets the stack trace text.
    pub fn with_stack(mut self, stack: impl Into<String>) -> Self {
        self.stack = Some(stack.into());
        self
    }

    /// Adds a field that is sent beside `name`, `message`, `code` and the rest. The name of one
    /// of those fields is ignored, as it would be sent twice; use its setter.
    pub fn with_extra(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        let key = key.into();
        if !STANDARD_FIELDS.contains(&key.as_str()) {
            self.extra.insert(key, value.into());
        }
        self
    }

    /// Fields beyond the standard ones, as a JS node sent them or as added with
    /// [`with_extra`](Self::with_extra).
    pub fn extra(&self) -> &Map<String, Value> {
        &self.extra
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

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            return f.debug_tuple("Error").field(&self.0).finish();
        }
        write!(f, "{}: {} (code {}", self.name, self.message, self.code)?;
        if !self.kind.is_empty() {
            write!(f, ", type {}", self.kind)?;
        }
        if self.retryable {
            f.write_str(", retryable")?;
        }
        if let Some(node) = &self.node_id {
            write!(f, ", nodeID {node}")?;
        }
        f.write_str(")")?;
        if let Some(data) = &self.data {
            write!(f, " data={data}")?;
        }
        for (key, value) in &self.extra {
            write!(f, " {key}={value}")?;
        }
        match &self.stack {
            Some(stack) => write!(f, "\n{stack}"),
            None => Ok(()),
        }
    }
}

impl std::error::Error for Error {}

/// `{ action, nodeID }`, without `nodeID` when there is none, as JSON drops an undefined one.
fn action_data(action: &str, node_id: Option<&str>) -> Value {
    match node_id {
        Some(node) => json!({ "action": action, "nodeID": node }),
        None => json!({ "action": action }),
    }
}

/// Like a plain JS `Error`: code 500 and not retryable.
impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Self::of("Error", err.to_string(), 500, "", None)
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

/// A whole number that fits `u16`, else 500: Node.js system errors carry string codes.
fn code<'de, D: Deserializer<'de>>(d: D) -> Result<u16, D::Error> {
    let number = |v: Value| {
        let float = |f: f64| (f.fract() == 0.0 && f >= 0.0).then_some(f as u64);
        v.as_u64().or_else(|| v.as_f64().and_then(float))
    };
    let code = any_value(d).map(number)?;
    Ok(code.and_then(|c| u16::try_from(c).ok()).unwrap_or(500))
}

/// A string where JS may have put anything: `throw { a: 1 }` becomes the `message` of a
/// MoleculerError as it is. Other values are read as their JSON text, `null` as empty.
fn text<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    Ok(match any_value(d)? {
        Value::String(s) => s,
        Value::Null => String::new(),
        other => other.to_string(),
    })
}

/// A string, or none for `null`, an empty string (Moleculer reads `nodeID || sender`) and
/// anything else.
fn opt_text<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Ok(match any_value(d)? {
        Value::String(s) if !s.is_empty() => Some(s),
        _ => None,
    })
}

/// JS truthiness of `retryable`.
fn truthy<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    Ok(match any_value(d)? {
        Value::Null => false,
        Value::Bool(b) => b,
        Value::Number(n) => n.as_f64().is_some_and(|n| n != 0.0),
        Value::String(s) => !s.is_empty(),
        _ => true,
    })
}

/// `data` as sent, with binary values kept; `null` is none.
fn data<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Ok(Some(any_value(d)?).filter(|v| !v.is_null()))
}

/// Declares an error class that extends `MoleculerClientError`, as `class NotFoundError extends
/// MoleculerClientError` does in Moleculer. `NotFoundError::new(message)` builds an [`Error`] named
/// `NotFoundError` with the given code and type; chain [`with_data`](Error::with_data) for data.
///
/// ```
/// # use moleculer_rs_core as moleculer_rs;
/// use moleculer_rs::{Error, error_class};
///
/// error_class!(pub NotFoundError, client, 404, "NOT_FOUND");
///
/// let err: Error = NotFoundError::new("No such user");
/// assert_eq!((err.name.as_str(), err.code, err.kind.as_str()), ("NotFoundError", 404, "NOT_FOUND"));
/// ```
#[macro_export]
macro_rules! error_class {
    ($(#[$meta:meta])* $vis:vis $name:ident, client, $code:expr, $kind:expr) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy)]
        $vis struct $name;

        impl $name {
            /// Builds the error.
            $vis fn new(message: impl ::core::convert::Into<::std::string::String>) -> $crate::Error {
                $crate::Error::client(message, $kind)
                    .with_code($code)
                    .named(::core::stringify!($name))
            }
        }
    };
}

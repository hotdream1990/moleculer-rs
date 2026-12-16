// Ported from moleculerjs/moleculer src/transit.js (streams), as ctx.stream in Moleculer 0.15

use std::{
    fmt,
    pin::Pin,
    sync::{Arc, Mutex},
};

use futures_util::{StreamExt, stream::BoxStream};
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, mpsc};

use crate::{Error, Result};

/// A piece of a stream: bytes, or any value in object mode.
#[derive(Debug, Clone, PartialEq)]
pub enum Chunk {
    /// Binary data, a `Buffer` on Node.js.
    Bytes(Vec<u8>),
    /// A value of an object-mode stream.
    Value(Value),
}

impl From<Vec<u8>> for Chunk {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(bytes)
    }
}

impl From<&[u8]> for Chunk {
    fn from(bytes: &[u8]) -> Self {
        Self::Bytes(bytes.to_vec())
    }
}

impl From<&str> for Chunk {
    fn from(text: &str) -> Self {
        Self::Bytes(text.as_bytes().to_vec())
    }
}

impl From<Value> for Chunk {
    fn from(value: Value) -> Self {
        Self::Value(value)
    }
}

impl Chunk {
    /// Wire form: Node's JSON shape of a `Buffer`, or the value itself.
    pub(crate) fn into_value(self) -> Value {
        match self {
            Self::Bytes(data) => json!({ "type": "Buffer", "data": data }),
            Self::Value(value) => value,
        }
    }

    /// Reads a chunk received from the wire.
    pub(crate) fn from_wire(value: Value, object_mode: bool) -> Self {
        if object_mode {
            return Self::Value(value);
        }
        match value {
            Value::Object(ref obj) if obj.get("type").and_then(Value::as_str) == Some("Buffer") => {
                let data = obj.get("data").and_then(Value::as_array);
                let bytes = data.map(|d| d.iter().filter_map(|b| b.as_u64()).map(|b| b as u8));
                Self::Bytes(bytes.map(Iterator::collect).unwrap_or_default())
            }
            Value::String(text) => Self::Bytes(text.into_bytes()),
            other => Self::Value(other),
        }
    }
}

/// A stream between services, read chunk by chunk. Clones share one reader.
///
/// Pass one to a call with [`CallOptions::stream`](crate::CallOptions::stream); read the
/// incoming one from [`Context::stream`](crate::Context::stream); answer with one through
/// [`Context::reply_stream`](crate::Context::reply_stream).
#[derive(Clone)]
pub struct Stream {
    inner: Arc<AsyncMutex<BoxStream<'static, Result<Chunk>>>>,
    object_mode: bool,
}

impl fmt::Debug for Stream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stream")
            .field("object_mode", &self.object_mode)
            .finish_non_exhaustive()
    }
}

impl Stream {
    /// A stream fed by the returned sender; it ends when the sender is dropped.
    pub fn channel(capacity: usize, object_mode: bool) -> (StreamSender, Self) {
        let (tx, mut rx) = mpsc::channel(capacity.max(1));
        let inner = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
        (StreamSender(tx), Self::wrap(inner, object_mode))
    }

    /// Wraps any stream of chunks.
    pub fn from_stream(
        stream: impl futures_util::Stream<Item = Result<Chunk>> + Send + 'static,
        object_mode: bool,
    ) -> Self {
        Self::wrap(stream, object_mode)
    }

    /// A stream of the given chunks.
    pub fn from_chunks(chunks: impl IntoIterator<Item = Chunk>, object_mode: bool) -> Self {
        let items: Vec<Result<Chunk>> = chunks.into_iter().map(Ok).collect();
        Self::wrap(futures_util::stream::iter(items), object_mode)
    }

    /// Unbounded stream for data arriving from the network.
    pub(crate) fn unbounded(object_mode: bool) -> (mpsc::UnboundedSender<Result<Chunk>>, Self) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let inner = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
        (tx, Self::wrap(inner, object_mode))
    }

    fn wrap(
        stream: impl futures_util::Stream<Item = Result<Chunk>> + Send + 'static,
        object_mode: bool,
    ) -> Self {
        let boxed: Pin<Box<_>> = Box::pin(stream);
        Self {
            inner: Arc::new(AsyncMutex::new(boxed)),
            object_mode,
        }
    }

    /// Whether chunks are values rather than bytes.
    pub fn object_mode(&self) -> bool {
        self.object_mode
    }

    /// Next chunk; `None` at the end.
    pub async fn next(&self) -> Option<Result<Chunk>> {
        self.inner.lock().await.next().await
    }

    /// Reads the rest of a byte stream.
    pub async fn bytes(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        while let Some(chunk) = self.next().await {
            match chunk? {
                Chunk::Bytes(bytes) => out.extend(bytes),
                Chunk::Value(value) => out.extend(value.to_string().into_bytes()),
            }
        }
        Ok(out)
    }
}

/// Writes into a [`Stream`] made by [`Stream::channel`]. Dropping it ends the stream.
#[derive(Debug, Clone)]
pub struct StreamSender(mpsc::Sender<Result<Chunk>>);

impl StreamSender {
    /// Sends a chunk, waiting while the reader is behind.
    pub async fn send(&self, chunk: impl Into<Chunk>) -> Result<()> {
        self.0
            .send(Ok(chunk.into()))
            .await
            .map_err(|_| Error::server("Stream reader is gone"))
    }

    /// Ends the stream with an error.
    pub async fn fail(self, err: Error) {
        let _ = self.0.send(Err(err)).await;
    }
}

/// Slot where a handler leaves its response stream.
#[derive(Clone, Default)]
pub(crate) struct Reply(Arc<Mutex<Option<Stream>>>);

impl Reply {
    pub fn set(&self, stream: Stream) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(stream);
    }

    pub fn take(&self) -> Option<Stream> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

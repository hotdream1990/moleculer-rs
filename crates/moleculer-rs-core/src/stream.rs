// Ported from moleculerjs/moleculer src/transit.js (streams), as ctx.stream in Moleculer 0.15

use std::{fmt, pin::Pin, sync::Arc};

use futures_util::{StreamExt, stream::BoxStream};
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, mpsc};

use crate::{Error, Result, payload::Payload};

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
    /// What a packet carries for the chunk.
    pub(crate) fn into_payload(self) -> Payload {
        match self {
            Self::Bytes(data) => Payload::Bytes(data),
            Self::Value(value) => Payload::Json(value),
        }
    }

    /// Reads a chunk received from the wire.
    pub(crate) fn from_wire(payload: Payload, object_mode: bool) -> Self {
        match payload {
            payload if object_mode => Self::Value(payload.into_json()),
            Payload::Bytes(data) => Self::Bytes(data),
            Payload::Json(Value::String(text)) => Self::Bytes(text.into_bytes()),
            Payload::Json(Value::Object(ref obj))
                if obj.get("type").and_then(Value::as_str) == Some("Buffer") =>
            {
                let data = obj.get("data").and_then(Value::as_array);
                let bytes = data.map(|d| d.iter().filter_map(|b| b.as_u64()).map(|b| b as u8));
                Self::Bytes(bytes.map(Iterator::collect).unwrap_or_default())
            }
            Payload::Json(other) => Self::Value(other),
        }
    }
}

/// A stream between services, read chunk by chunk. Clones share one reader.
///
/// Pass one to a call with [`CallOptions::stream`](crate::CallOptions::stream); read the
/// incoming one from [`Context::stream`](crate::Context::stream); answer with one through
/// [`Context::reply_stream`](crate::Context::reply_stream).
///
/// A node holds up to 1024 incoming request streams and as many response streams; a call that
/// would open one more fails with a retryable `TOO_MANY_STREAMS`. A quiet stream stays open,
/// unless it was silent for 5 minutes when room is needed. A call that ends before its answer
/// ends its request stream with an error on the other node, and `stop` ends the streams still
/// coming in.
///
/// The protocol has no back pressure: incoming chunks are buffered until read, with no limit.
/// Only those that arrive out of order are limited, to an estimated 16 MiB per stream and 64 MiB
/// per node.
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

/// Why [`StreamSender::try_send`] did not take a chunk; the chunk is handed back.
#[derive(Debug, Clone, PartialEq)]
pub enum TrySendError {
    /// The reader is behind and the buffer is full; a later try may work.
    Full(Chunk),
    /// The reader is gone; nothing can be sent any more.
    Closed(Chunk),
}

impl fmt::Display for TrySendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Full(_) => "Stream buffer is full",
            Self::Closed(_) => "Stream reader is gone",
        })
    }
}

impl std::error::Error for TrySendError {}

impl From<TrySendError> for Error {
    fn from(err: TrySendError) -> Self {
        Error::server(err.to_string())
    }
}

/// Writes into a [`Stream`] made by [`Stream::channel`]. Dropping it ends the stream.
///
/// From code that cannot wait, such as a callback, use [`try_send`](Self::try_send). To stop
/// producing as soon as nobody reads, also while there is nothing to send, wait on
/// [`closed`](Self::closed):
///
/// ```
/// # use moleculer_rs_core::{Stream, TrySendError};
/// # async fn run(mut events: tokio::sync::mpsc::Receiver<String>) {
/// let (tx, stream) = Stream::channel(16, false);
/// tokio::spawn(async move {
///     loop {
///         tokio::select! {
///             _ = tx.closed() => break,
///             event = events.recv() => {
///                 let Some(event) = event else { break };
///                 if let Err(TrySendError::Closed(_)) = tx.try_send(event.as_str()) {
///                     break;
///                 }
///             }
///         }
///     }
/// });
/// # drop(stream);
/// # }
/// ```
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

    /// Sends a chunk without waiting. It fails when the buffer of [`Stream::channel`] is full
    /// or the reader is gone, and gives the chunk back.
    pub fn try_send(&self, chunk: impl Into<Chunk>) -> std::result::Result<(), TrySendError> {
        // Only chunks are sent this way, so the item handed back is always `Ok`.
        let chunk_of = |item: Result<Chunk>| item.unwrap_or_else(|_| Chunk::Bytes(Vec::new()));
        self.0.try_send(Ok(chunk.into())).map_err(|err| match err {
            mpsc::error::TrySendError::Full(item) => TrySendError::Full(chunk_of(item)),
            mpsc::error::TrySendError::Closed(item) => TrySendError::Closed(chunk_of(item)),
        })
    }

    /// Waits until the reader is gone: every clone of the [`Stream`] was dropped, as when the
    /// HTTP client of a gateway on this node disconnects.
    ///
    /// A stream that crosses nodes is read here by the broker, which sends it on: the protocol
    /// has no packet to cancel a stream, so dropping it on the other node does not complete
    /// this, and the chunks are still sent until the stream ends. End such a stream yourself,
    /// for example after a time limit. Only a streamed answer whose caller's node leaves the
    /// cluster, or whose own broker stops, is given up, which completes this.
    pub async fn closed(&self) {
        self.0.closed().await;
    }

    /// Ends the stream with an error.
    pub async fn fail(self, err: Error) {
        let _ = self.0.send(Err(err)).await;
    }
}

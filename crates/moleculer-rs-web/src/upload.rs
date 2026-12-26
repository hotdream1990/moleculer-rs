// Ported from moleculer-web src/index.js `callAction` with `opts.stream = req`: the request body
// goes to the action as a stream, read while it arrives.

use std::time::Instant;

use http_body_util::BodyExt;
use hyper::body::Body;
use moleculer_rs_core::{CallOptions, Context, Error, Stream, StreamSender, Value};

use crate::{errors::body_error, request_body::RequestBody};

/// Chunks buffered between the socket and the action.
pub(crate) const STREAM_CAPACITY: usize = 16;

/// Calls `action` with the body as its stream; the answer and the stream it replied with. A body
/// not fully received by `deadline` (`requestTimeout`) fails the stream with the 408 of the body
/// parsers.
pub(crate) async fn call_stream(
    ctx: &Context,
    action: &str,
    params: Value,
    mut opts: CallOptions,
    body: Option<RequestBody>,
    deadline: Option<Instant>,
) -> Result<(Value, Option<Stream>), Error> {
    // A body already read by a body parser leaves an empty stream.
    let Some(body) = body else {
        opts.stream = Some(Stream::from_chunks([], false));
        return ctx.call_with_stream(action, params, opts).await;
    };
    let (tx, stream) = Stream::channel(STREAM_CAPACITY, false);
    opts.stream = Some(stream);
    // Its own task: the action may answer while the stream is still being read, as with a
    // reply stream made from it, and the rest of the body must still arrive.
    tokio::spawn(pump(body, tx, deadline));
    ctx.call_with_stream(action, params, opts).await
}

/// Copies the body into the stream until it ends or the reader is gone; a broken or late body
/// fails the stream. A closed connection (also when the gateway stops) breaks the body.
async fn pump(mut body: RequestBody, tx: StreamSender, deadline: Option<Instant>) {
    let failed = match deadline {
        Some(at) => tokio::time::timeout_at(at.into(), copy(&mut body, &tx))
            .await
            .unwrap_or_else(|_| Some(body_error("Request Timeout", 408, "request.timeout"))),
        None => copy(&mut body, &tx).await,
    };
    // Frees the connection before waiting for a slow reader to take the error.
    drop(body);
    if let Some(err) = failed {
        tx.fail(err).await;
    }
}

/// The error of a broken body.
async fn copy(body: &mut RequestBody, tx: &StreamSender) -> Option<Error> {
    // A body with a length is complete with its last byte: a client that closes right after
    // it, having the answer already, has not aborted anything.
    while !body.is_end_stream() {
        let next = tokio::select! {
            next = body.frame() => next,
            () = tx.closed() => return None,
        };
        match next {
            None => return None,
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data()
                    && tx.send(data.to_vec()).await.is_err()
                {
                    return None;
                }
            }
            Some(Err(_)) => return Some(Error::server("request aborted")),
        }
    }
    None
}

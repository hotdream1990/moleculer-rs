// Ported from moleculer-web src/index.js `callAction` with `opts.stream = req`: the request body
// goes to the action as a stream, read while it arrives.

use std::time::Instant;

use http_body_util::BodyExt;
use hyper::body::Incoming;
use moleculer_rs_core::{CallOptions, Context, Error, Stream, StreamSender, Value};

use crate::errors::body_error;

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
    body: Option<Incoming>,
    deadline: Option<Instant>,
) -> Result<(Value, Option<Stream>), Error> {
    // A body already read by a body parser leaves an empty stream.
    let Some(body) = body else {
        opts.stream = Some(Stream::from_chunks([], false));
        return ctx.call_with_stream(action, params, opts).await;
    };
    let (tx, stream) = Stream::channel(STREAM_CAPACITY, false);
    opts.stream = Some(stream);
    let call = ctx.call_with_stream(action, params, opts);
    let pump = pump(body, tx, deadline);
    tokio::pin!(call, pump);
    let mut pumping = true;
    loop {
        tokio::select! {
            result = &mut call => return result,
            () = &mut pump, if pumping => pumping = false,
        }
    }
}

/// Copies the body into the stream; a broken or late body fails the stream.
async fn pump(mut body: Incoming, tx: StreamSender, deadline: Option<Instant>) {
    loop {
        let next = match deadline {
            Some(at) => match tokio::time::timeout_at(at.into(), body.frame()).await {
                Ok(next) => next,
                Err(_) => {
                    return tx
                        .fail(body_error("Request Timeout", 408, "request.timeout"))
                        .await;
                }
            },
            None => body.frame().await,
        };
        match next {
            None => return,
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data()
                    && tx.send(data.to_vec()).await.is_err()
                {
                    return;
                }
            }
            Some(Err(_)) => return tx.fail(Error::server("request aborted")).await,
        }
    }
}

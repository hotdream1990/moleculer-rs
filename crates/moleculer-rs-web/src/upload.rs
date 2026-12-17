// Ported from moleculer-web src/index.js `callAction` with `opts.stream = req`: the request body
// goes to the action as a stream, read while it arrives.

use http_body_util::BodyExt;
use hyper::body::Incoming;
use moleculer_rs_core::{CallOptions, Context, Error, Stream, StreamSender, Value};

/// Chunks buffered between the socket and the action.
pub(crate) const STREAM_CAPACITY: usize = 16;

/// Calls `action` with the body as its stream; the call ends the pumping when it answers.
pub(crate) async fn call_stream(
    ctx: &Context,
    action: &str,
    params: Value,
    mut opts: CallOptions,
    body: Option<Incoming>,
) -> Result<Value, Error> {
    // A body already read by a body parser leaves an empty stream.
    let Some(body) = body else {
        opts.stream = Some(Stream::from_chunks([], false));
        return ctx.call_with(action, params, opts).await;
    };
    let (tx, stream) = Stream::channel(STREAM_CAPACITY, false);
    opts.stream = Some(stream);
    let call = ctx.call_with(action, params, opts);
    let pump = pump(body, tx);
    tokio::pin!(call, pump);
    let mut pumping = true;
    loop {
        tokio::select! {
            result = &mut call => return result,
            () = &mut pump, if pumping => pumping = false,
        }
    }
}

/// Copies the body into the stream; a broken body fails the stream.
async fn pump(mut body: Incoming, tx: StreamSender) {
    while let Some(frame) = body.frame().await {
        match frame {
            Ok(frame) => {
                if let Ok(data) = frame.into_data()
                    && tx.send(data.to_vec()).await.is_err()
                {
                    return;
                }
            }
            Err(_) => return tx.fail(Error::server("request aborted")).await,
        }
    }
}

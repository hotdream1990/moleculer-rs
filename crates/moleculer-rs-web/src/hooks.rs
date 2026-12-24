// Runs a list of middlewares in order, as moleculer-web's `composeThen`.

use hyper::HeaderMap;
use moleculer_rs_core::Error;

use crate::{
    response::Resp,
    settings::{Flow, Middleware, MiddlewareCall},
};

/// How a list of middlewares ended.
pub(crate) enum Ended {
    /// Every middleware called `next`: go on with the call as the last one left it.
    Next(Box<MiddlewareCall>),
    /// A middleware answered the request.
    Answered(Resp),
}

/// Runs `list`; a failing middleware ends the request with its error, and `out` then holds the
/// response headers that the middlewares before it left.
pub(crate) async fn run(
    list: &[Middleware],
    mut call: MiddlewareCall,
    out: &mut HeaderMap,
) -> Result<Ended, Error> {
    for (i, middleware) in list.iter().enumerate() {
        // The first one gets the headers that `out` already holds.
        if i > 0 {
            out.clone_from(&call.response_headers);
        }
        match middleware(call).await? {
            Flow::Next(next) => call = next,
            Flow::Reply(last, reply) => {
                return Ok(Ended::Answered(reply.into_resp(last.response_headers)));
            }
        }
    }
    Ok(Ended::Next(Box::new(call)))
}

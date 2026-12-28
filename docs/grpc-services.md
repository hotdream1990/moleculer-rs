# gRPC services next to the cluster

A gRPC service that you do not want to rewrite can stay as it is: one action per method calls it, and the
other nodes see an ordinary action, with load balancing, retries, cache, metrics and the HTTP gateway.
Here with [tonic](https://docs.rs/tonic) 0.14 and the standard health service (`tonic-health`):

```rust,ignore
use moleculer_rs::prelude::*;
use tonic::{Code, Request, Status, transport::{Channel, Endpoint}};
use tonic_health::pb::{HealthCheckRequest, health_client::HealthClient};

struct Upstream {
    client: HealthClient<Channel>,
}

#[service(name = "upstream")]
impl Upstream {
    #[action(rest = "GET /status", timeout = 1000)]
    async fn status(&self, ctx: Context, service: String) -> Result<i32> {
        let mut request = Request::new(HealthCheckRequest { service });
        if let Some(timeout) = ctx.timeout.filter(|t| !t.is_zero()) {
            request.set_timeout(timeout); // the gRPC deadline
        }
        // A clone of the client shares its connection.
        let reply = self.client.clone().check(request).await.map_err(from_grpc)?;
        Ok(reply.into_inner().status)
    }
}

// Connects on the first call, so the node also starts while the gRPC server is down.
let channel = Endpoint::from_static("http://127.0.0.1:50051").connect_lazy();
broker.add_service(Upstream { client: HealthClient::new(channel) }).await?;
```

## Deadline

`ctx.timeout` is the time the caller gives this request, or else the timeout of the action or the broker. A
call made with `ctx.call` gets what is left of its parent's, so the gRPC server stops working when nobody
waits any more. Set the deadline first in the handler: the value does not go down while the handler runs.

## Errors

A `Status` does not turn into an `Error` by itself. Which errors are `retryable` decides what a
[retry policy](calling-actions.md#timeout-and-retries) repeats:

```rust,ignore
fn from_grpc(status: Status) -> Error {
    let text = status.message();
    match status.code() {
        Code::InvalidArgument => Error::validation(text, None),
        Code::Unauthenticated => Error::new(text, 401, "UNAUTHENTICATED"),
        Code::PermissionDenied => Error::new(text, 403, "PERMISSION_DENIED"),
        Code::NotFound => Error::new(text, 404, "NOT_FOUND"),
        Code::AlreadyExists => Error::new(text, 409, "ALREADY_EXISTS"),
        code => {
            // The text may name hosts and other internals: it is for the log.
            tracing::error!(%status, "gRPC call failed");
            match code {
                Code::Unavailable => Error::retryable_error("Upstream is unavailable", 503, "UNAVAILABLE"),
                Code::ResourceExhausted => Error::retryable_error("Upstream is busy", 429, "RESOURCE_EXHAUSTED"),
                // tonic answers `Cancelled` when the deadline passes on the client's side.
                Code::DeadlineExceeded | Code::Cancelled => {
                    Error::retryable_error("Upstream timed out", 504, "DEADLINE_EXCEEDED")
                }
                _ => Error::new("Upstream failed", 502, "UPSTREAM_ERROR"),
            }
        }
    }
}
```

After a deadline the gRPC server may have done the work all the same. For a method that must not run twice,
make that error with `Error::new`, so that it is not repeated.

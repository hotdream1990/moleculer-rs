// The body of a request, read off when it is left unread. Node does it once the response is sent
// (`req._dump()` in `resOnFinish`), so the client can finish sending and the connection is kept.
// hyper closes the connection instead, and a client that is still sending then gets a broken pipe,
// often before it has read the response.

use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Instant,
};

use bytes::Bytes;
use http_body_util::{BodyExt, combinators::UnsyncBoxBody};
use hyper::{
    Version,
    body::{Body, Frame, Incoming, SizeHint},
    header::EXPECT,
    http::request::Parts,
};
use tokio::runtime::Handle;

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Where a body comes from: a connection of the gateway, or the server of the application.
enum Source {
    Own(Incoming),
    Given(UnsyncBoxBody<Bytes, BoxError>),
}

impl Body for Source {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        match self.get_mut() {
            Self::Own(body) => Pin::new(body).poll_frame(cx).map_err(Into::into),
            Self::Given(body) => Pin::new(body).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Own(body) => body.is_end_stream(),
            Self::Given(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Own(body) => body.size_hint(),
            Self::Given(body) => body.size_hint(),
        }
    }
}

pub(crate) struct RequestBody {
    /// Taken when dropped.
    incoming: Option<Source>,
    /// When the request must be fully received; the rest is not read off any longer than this.
    deadline: Option<Instant>,
    /// Whether what is left must be read off: not with HTTP/2, which ends one stream alone, nor
    /// for a client that waits for `100 Continue`, as reading would ask it to send the body.
    drains: bool,
    /// The last frame or an error was read.
    ended: bool,
}

impl RequestBody {
    pub(crate) fn new(incoming: Incoming, parts: &Parts, deadline: Option<Instant>) -> Self {
        Self::of(Source::Own(incoming), parts, deadline)
    }

    /// The body of a request that another server received.
    pub(crate) fn given<B>(body: B, parts: &Parts, deadline: Option<Instant>) -> Self
    where
        B: Body<Data = Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        let body = body.map_err(Into::into).boxed_unsync();
        Self::of(Source::Given(body), parts, deadline)
    }

    fn of(incoming: Source, parts: &Parts, deadline: Option<Instant>) -> Self {
        let waits = parts
            .headers
            .get(EXPECT)
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"100-continue"));
        Self {
            incoming: Some(incoming),
            deadline,
            drains: parts.version < Version::HTTP_2 && !waits,
            ended: false,
        }
    }

    /// Sets when the request must be fully received, for a route with a timeout of its own.
    pub(crate) fn until(mut self, deadline: Option<Instant>) -> Self {
        self.deadline = deadline;
        self
    }
}

impl Body for RequestBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let Some(incoming) = self.incoming.as_mut() else {
            return Poll::Ready(None);
        };
        let next = Pin::new(incoming).poll_frame(cx);
        self.ended = matches!(next, Poll::Ready(None | Some(Err(_))));
        next
    }

    fn is_end_stream(&self) -> bool {
        self.incoming.as_ref().is_none_or(Body::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        self.incoming
            .as_ref()
            .map_or_else(SizeHint::default, Body::size_hint)
    }
}

impl Drop for RequestBody {
    fn drop(&mut self) {
        if !self.drains || self.ended || self.is_end_stream() {
            return;
        }
        let (Some(mut incoming), Ok(runtime)) = (self.incoming.take(), Handle::try_current())
        else {
            return;
        };
        let deadline = self.deadline;
        // It ends with the connection too, as the body then fails.
        runtime.spawn(async move {
            let rest = async { while let Some(Ok(_)) = incoming.frame().await {} };
            match deadline {
                Some(at) => {
                    let _ = tokio::time::timeout_at(at.into(), rest).await;
                }
                None => rest.await,
            }
        });
    }
}

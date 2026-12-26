// Ported from moleculerjs/moleculer src/middleware.js (wrapMethod for call, emit, broadcast)

use std::sync::{Arc, Weak};

use crate::{CallHandler, EmitHandler, Error, EventType, Middleware, ServiceBroker, broker::Inner};

/// Outgoing calls and events as wrapped by the middlewares; `None` when none wraps them, so
/// plain calls take no detour.
pub(crate) struct Outgoing {
    pub call: Option<CallHandler>,
    pub emit: Option<EmitHandler>,
    pub broadcast: Option<EmitHandler>,
    pub broadcast_local: Option<EmitHandler>,
}

impl Outgoing {
    pub fn new(broker: &Weak<Inner>, middlewares: &[Arc<dyn Middleware>]) -> Self {
        let weak = broker.clone();
        let call: CallHandler = Arc::new(move |req| {
            let broker = weak.upgrade().map(ServiceBroker);
            Box::pin(async move {
                let broker = broker.ok_or_else(gone)?;
                let parent = req.parent.as_ref();
                let mut opts = req.opts;
                let Some(slot) = opts.reply.take() else {
                    return broker
                        .call_inner(&req.action, req.params, opts, parent, false)
                        .await;
                };
                let (value, stream) = broker
                    .call_full(&req.action, req.params, opts, parent, false)
                    .await?;
                // A hook may call more than once: the last answer is the one returned.
                *slot.lock().unwrap_or_else(|e| e.into_inner()) = stream;
                Ok(value)
            })
        });
        let event = |kind: EventType| -> EmitHandler {
            let weak = broker.clone();
            Arc::new(move |req| {
                let broker = weak.upgrade().map(ServiceBroker);
                Box::pin(async move {
                    let broker = broker.ok_or_else(gone)?;
                    let parent = req.parent.as_ref();
                    broker
                        .event_inner(&req.event, req.data, req.opts, kind, parent, false)
                        .await
                })
            })
        };
        Self {
            call: wrap(call, middlewares, |mw, next| mw.call(next)),
            emit: wrap(event(EventType::Emit), middlewares, |mw, next| {
                mw.emit(next)
            }),
            broadcast: wrap(event(EventType::Broadcast), middlewares, |mw, next| {
                mw.broadcast(next)
            }),
            broadcast_local: wrap(event(EventType::BroadcastLocal), middlewares, |mw, next| {
                mw.broadcast_local(next)
            }),
        }
    }
}

/// Wraps `base` in every middleware, later ones outside; `None` when none changed it.
fn wrap<T: ?Sized>(
    base: Arc<T>,
    middlewares: &[Arc<dyn Middleware>],
    hook: impl Fn(&dyn Middleware, Arc<T>) -> Arc<T>,
) -> Option<Arc<T>> {
    let wrapped = middlewares
        .iter()
        .fold(base.clone(), |next, mw| hook(mw.as_ref(), next));
    (!Arc::ptr_eq(&wrapped, &base)).then_some(wrapped)
}

fn gone() -> Error {
    Error::server("broker is gone")
}

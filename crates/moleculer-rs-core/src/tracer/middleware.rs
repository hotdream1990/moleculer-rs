// Ported from moleculerjs/moleculer src/middlewares/tracing.js

use std::sync::Arc;

use serde_json::{Map, Value, json};

use super::{Fields, HandlerTracing, Span, SpanOptions, SpanService, Tracer, options::Picks};
use crate::{
    ActionDef, ActionHandler, Context, Error, EventDef, EventHandler, EventType, Middleware,
};

use crate::cacher::CACHED_RESULT;

/// Wraps local action and event handlers in spans.
pub(crate) struct TracingMiddleware(pub Tracer);

impl Middleware for TracingMiddleware {
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        let fields = match &action.tracing {
            _ if !self.0.opts().actions => return next,
            Some(HandlerTracing::Off) => return next,
            Some(HandlerTracing::Tags(own)) => self.0.opts().action_tags.resolve(Some(own)),
            None => self.0.opts().action_tags.resolve(None),
        };
        let (tracer, action) = (self.0.clone(), action.clone());
        let service = SpanService::from_full_name(&action.service);
        let raw_name = action
            .name
            .strip_prefix(&*action.service)
            .and_then(|n| n.strip_prefix('.'))
            .unwrap_or(&action.name)
            .to_owned();
        Arc::new(move |mut ctx: Context| {
            let Some(span) = begin(
                &tracer,
                &mut ctx,
                "action",
                &service,
                &fields,
                |ctx, tags| {
                    tags.insert(
                        "action".into(),
                        json!({ "name": action.name, "rawName": raw_name }),
                    );
                    let mut options = Map::new();
                    if let Some(t) = ctx.timeout {
                        options.insert("timeout".into(), (t.as_secs_f64() * 1000.0).into());
                    }
                    if let Some(retries) = ctx.local(super::RETRIES_KEY) {
                        options.insert("retries".into(), retries);
                    }
                    tags.insert("options".into(), options.into());
                    format!("action '{}'", action.name)
                },
            ) else {
                return next(ctx);
            };
            // the cacher marks a cache hit in the locals, shared with this clone of the meta
            let meta = ctx.meta.clone();
            let mut span = Finish::new(span);
            let (fut, picks) = (next(ctx), fields.clone());
            Box::pin(async move {
                let res = fut.await;
                span.done = true;
                match &res {
                    Ok(value) => {
                        let cached = meta.local(CACHED_RESULT) == Some(Value::Bool(true));
                        span.span.add_tag("fromCache", cached);
                        if let Some(r) = picks.response.pick(value) {
                            span.span.add_tag("response", r);
                        }
                    }
                    Err(err) => {
                        span.span.set_error(err);
                    }
                }
                res
            })
        })
    }

    fn local_event(&self, next: EventHandler, event: &EventDef) -> EventHandler {
        let fields = match &event.tracing {
            _ if !self.0.opts().events => return next,
            Some(HandlerTracing::Off) => return next,
            Some(HandlerTracing::Tags(own)) => self.0.opts().event_tags.resolve(Some(own)),
            None => self.0.opts().event_tags.resolve(None),
        };
        let (tracer, event) = (self.0.clone(), event.clone());
        let service = SpanService::from_full_name(&event.service);
        Arc::new(move |mut ctx: Context| {
            let Some(span) = begin(
                &tracer,
                &mut ctx,
                "event",
                &service,
                &fields,
                |ctx, tags| {
                    let name = ctx.event.as_ref().map_or("", |e| &e.name).to_owned();
                    tags.insert(
                        "event".into(),
                        json!({ "name": event.name, "group": event.group }),
                    );
                    tags.insert("eventName".into(), name.clone().into());
                    tags.insert("eventType".into(), event_type(ctx).into());
                    format!("event '{name}' in '{}'", event.service)
                },
            ) else {
                return next(ctx);
            };
            let mut span = Finish::new(span);
            let fut = next(ctx);
            Box::pin(async move {
                let res = fut.await;
                span.done = true;
                if let Err(err) = &res {
                    span.span.set_error(err);
                }
                res
            })
        })
    }
}

/// Finishes the span when dropped: after the handler, and also when a panic or the caller ends
/// the call before the handler returns, so the trace still reaches the exporters.
struct Finish {
    span: Span,
    /// The handler returned.
    done: bool,
}

impl Finish {
    fn new(span: Span) -> Self {
        Self { span, done: false }
    }
}

impl Drop for Finish {
    fn drop(&mut self) {
        if !self.done {
            if std::thread::panicking() {
                let err = Error::new("The handler panicked", 500, "");
                self.span.set_error(&err);
            } else {
                self.span.add_tag("cancelled", true);
            }
        }
        self.span.finish();
    }
}

/// Samples the trace and starts the span of this context. `None` when not sampled.
fn begin(
    tracer: &Tracer,
    ctx: &mut Context,
    kind: &str,
    service: &SpanService,
    fields: &Picks,
    extra: impl FnOnce(&Context, &mut Map<String, Value>) -> String,
) -> Option<Span> {
    let sampled = *ctx.tracing.get_or_insert_with(|| tracer.should_sample(5));
    if !sampled {
        return None;
    }
    let broker_node = ctx.broker.node_id();
    let mut tags = Map::new();
    tags.insert("callingLevel".into(), ctx.level.into());
    tags.insert("remoteCall".into(), (*ctx.node_id != *broker_node).into());
    tags.insert("callerNodeID".into(), (*ctx.node_id).into());
    tags.insert("nodeID".into(), broker_node.into());
    tags.insert("requestID".into(), (*ctx.request_id).into());
    let name = extra(ctx, &mut tags);
    if let Some(params) = fields.params.pick(&ctx.params) {
        tags.insert("params".into(), params);
    }
    if fields.meta != Fields::None
        && let Some(meta) = fields.meta.pick(&Value::Object(ctx.meta.to_map()))
    {
        tags.insert("meta".into(), meta);
    }
    let span = tracer.start_span(
        name,
        SpanOptions {
            id: Some(ctx.id.clone()),
            kind: Some(kind.into()),
            trace_id: Some(ctx.request_id.clone()),
            parent_id: ctx.parent_id.clone(),
            service: Some(service.clone()),
            sampled: Some(true),
            tags,
            ..SpanOptions::default()
        },
    );
    ctx.span = Some(span.clone());
    Some(span)
}

fn event_type(ctx: &Context) -> &'static str {
    match ctx.event.as_ref().map(|e| e.kind) {
        Some(EventType::Broadcast) => "broadcast",
        Some(EventType::BroadcastLocal) => "broadcastLocal",
        _ => "emit",
    }
}

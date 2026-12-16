// Ported from moleculerjs/moleculer src/service-broker.js (call, emit, broadcast)

use std::{future::Future, sync::Arc};

use futures_util::future::join_all;
use serde_json::Value;

use crate::{
    CallOptions, Context, EventInfo, EventOptions, EventType, Result, ServiceBroker, context::uid,
    registry::EventEndpoint,
};

impl ServiceBroker {
    /// Calls an action. The endpoint is picked right away; await the result.
    pub fn call<'a>(
        &'a self,
        action: &'a str,
        params: impl Into<Value>,
    ) -> impl Future<Output = Result<Value>> + Send + 'a {
        self.call_inner(action, params.into(), CallOptions::default(), None)
    }

    /// Calls an action with options.
    pub fn call_with<'a>(
        &'a self,
        action: &'a str,
        params: impl Into<Value>,
        opts: CallOptions,
    ) -> impl Future<Output = Result<Value>> + Send + 'a {
        self.call_inner(action, params.into(), opts, None)
    }

    /// Emits a balanced event: one handler per group receives it.
    pub async fn emit(&self, event: &str, data: impl Into<Value>) -> Result<()> {
        self.event_inner(
            event,
            data.into(),
            EventOptions::default(),
            EventType::Emit,
            None,
        )
        .await
    }

    /// Emits a balanced event with options.
    pub async fn emit_with(
        &self,
        event: &str,
        data: impl Into<Value>,
        opts: EventOptions,
    ) -> Result<()> {
        self.event_inner(event, data.into(), opts, EventType::Emit, None)
            .await
    }

    /// Sends an event to every handler on every node.
    pub async fn broadcast(&self, event: &str, data: impl Into<Value>) -> Result<()> {
        self.event_inner(
            event,
            data.into(),
            EventOptions::default(),
            EventType::Broadcast,
            None,
        )
        .await
    }

    /// Broadcasts an event with options.
    pub async fn broadcast_with(
        &self,
        event: &str,
        data: impl Into<Value>,
        opts: EventOptions,
    ) -> Result<()> {
        self.event_inner(event, data.into(), opts, EventType::Broadcast, None)
            .await
    }

    /// Sends an event to every handler on this node only.
    pub async fn broadcast_local(&self, event: &str, data: impl Into<Value>) -> Result<()> {
        let opts = EventOptions::default();
        self.event_inner(event, data.into(), opts, EventType::BroadcastLocal, None)
            .await
    }

    pub(crate) async fn event_inner(
        &self,
        event: &str,
        data: Value,
        opts: EventOptions,
        kind: EventType,
        parent: Option<&Context>,
    ) -> Result<()> {
        let broadcast = kind != EventType::Emit;
        let local_only = kind == EventType::BroadcastLocal;
        let mut base = Context::create(self, data, opts.meta, None, parent);
        let hint = self.hint(&base);
        let endpoints = self
            .registry()
            .events(event, &opts.groups, broadcast, local_only, &hint);
        if endpoints.is_empty() {
            return Ok(());
        }
        base.event = Some(EventInfo {
            name: Arc::from(event),
            kind,
            groups: opts.groups,
        });
        self.send_remote_events(&base, &endpoints, broadcast)
            .await?;
        deliver_local(base, &endpoints).await;
        Ok(())
    }
}

/// Calls the local handlers of `endpoints`, each with its own copy of `base`.
pub(crate) async fn deliver_local(base: Context, endpoints: &[Arc<EventEndpoint>]) {
    let deliveries = endpoints.iter().filter_map(|ep| {
        let handler = ep.handler.as_ref()?;
        let mut ctx = base.clone();
        ctx.id = uid();
        ctx.service = Some(ep.def.service.clone());
        Some(handler(ctx))
    });
    for err in join_all(deliveries)
        .await
        .into_iter()
        .filter_map(Result::err)
    {
        let event = base.event.as_ref().map_or("", |e| &e.name);
        tracing::error!(event, %err, "event handler failed");
    }
}

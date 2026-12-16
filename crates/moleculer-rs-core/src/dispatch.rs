// Ported from moleculerjs/moleculer src/service-broker.js (call, emit, broadcast)

use std::sync::Arc;

use futures_util::future::join_all;
use serde_json::{Map, Value};

use crate::{
    CallOptions, Context, EventInfo, EventOptions, EventType, Result, ServiceBroker, context::uid,
    registry::EventEndpoint,
};

impl ServiceBroker {
    /// Calls an action.
    pub async fn call(&self, action: &str, params: impl Into<Value>) -> Result<Value> {
        self.call_inner(action, params.into(), CallOptions::default(), None)
            .await
    }

    /// Calls an action with options.
    pub async fn call_with(
        &self,
        action: &str,
        params: impl Into<Value>,
        opts: CallOptions,
    ) -> Result<Value> {
        self.call_inner(action, params.into(), opts, None).await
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

    pub(crate) async fn call_inner(
        &self,
        action: &str,
        params: Value,
        opts: CallOptions,
        parent: Option<&Context>,
    ) -> Result<Value> {
        let ep = self
            .registry()
            .action(action, opts.node_id.as_deref())
            .inspect_err(|err| tracing::warn!("{}", err.message))?;
        // Moleculer calls without params get `{}`.
        let params = if params.is_null() {
            Value::Object(Map::new())
        } else {
            params
        };
        let mut ctx = Context::create(self, params, opts.meta, opts.timeout, parent);
        ctx.node_id = ep.node_id.clone();
        ctx.action = Some(ep.def.name.clone());
        ctx.service = Some(ep.def.service.clone());
        let meta = ctx.meta.clone();
        let result = (ep.handler)(ctx).await;
        if let Some(parent) = parent {
            parent.meta.extend(meta.to_map());
        }
        result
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
        let endpoints = self
            .registry()
            .events(event, &opts.groups, broadcast, local_only);
        if endpoints.is_empty() {
            return Ok(());
        }
        let mut base = Context::create(self, data, opts.meta, None, parent);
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

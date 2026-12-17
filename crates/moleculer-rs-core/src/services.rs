// Ported from moleculerjs/moleculer src/service-broker.js (createService, destroyService)

use std::sync::{Arc, MutexGuard, atomic::Ordering};

use serde_json::{Map, Value, json};

use crate::{
    CallOptions, Context, Error, Result, Service, ServiceBroker,
    prepare::{Prepared, prepare_with},
    registry::ActionEndpoint,
};

/// A service hook of the middlewares; see [`ServiceBroker::run_service_hook`].
#[allow(dead_code)] // built by the lifecycle
#[derive(Debug, Clone, Copy)]
pub(crate) enum ServiceHook {
    Starting,
    Started,
    Stopping,
    Stopped,
}

impl ServiceBroker {
    /// Adds a service at run time, as Moleculer's `createService`: it starts now if the
    /// broker runs, and other nodes learn about it from a new INFO.
    pub async fn add_service(&self, service: impl Into<Service>) -> Result<()> {
        let inner = &self.0;
        let user = inner.user_middlewares;
        let svc = Arc::new(prepare_with(
            service.into(),
            &inner.node_id,
            &inner.middlewares,
            user,
            &inner.options,
        ));
        // Atomic with the snapshot `start` takes of the services, so none is started twice
        // or missed.
        let running = {
            let mut services = self.services();
            services.push(svc.clone());
            self.is_started() || inner.starting.load(Ordering::Acquire)
        };
        if running {
            if let Err(err) = self.start_service(&svc).await {
                tracing::error!(service = %svc.entry.name, %err, "unable to start the service");
                let payload = json!({
                    "error": err.to_string(),
                    "module": "broker",
                    "type": "failedServiceRestart",
                });
                self.emit_internal("$broker.error", payload).await;
                return Err(err);
            }
            // While `start` runs, its INFO comes at the end and has this service.
            if self.is_started() {
                self.republish().await?;
            }
        }
        Ok(())
    }

    /// Stops and removes a local service by its full name (e.g. `v2.math`), as Moleculer's
    /// `destroyService`: other nodes stop calling it, then its `stopped` hooks run.
    pub async fn remove_service(&self, name: &str) -> Result<()> {
        let svc = {
            let mut services = self.services();
            let at = services.iter().position(|s| &*s.entry.name == name);
            at.map(|at| services.remove(at))
        };
        let svc = svc.ok_or_else(|| Error::service_not_found(name, None))?;
        self.0
            .registry
            .unregister(&svc.entry.node_id, &svc.entry.name);
        if self.is_started() {
            self.republish().await?;
        }
        if let Err(err) = self.run_stopped(&svc).await {
            tracing::error!(service = %svc.entry.name, %err, "unable to stop the service");
            let payload = json!({
                "error": err.to_string(),
                "module": "broker",
                "type": "failedServiceDestruction",
            });
            self.emit_internal("$broker.error", payload).await;
        }
        let changed = json!({ "localService": true });
        self.emit_internal("$services.changed", changed).await;
        Ok(())
    }

    /// Calls an action of a service on this node by its full name (`users.secret`), private
    /// actions included, as `this.actions.secret()` does in Moleculer. The call goes through
    /// the whole local pipeline (middlewares, hooks, validation, cache, fallback) but not the
    /// registry: no balancing, no visibility check, no retry.
    pub async fn call_local(
        &self,
        action: &str,
        params: impl Into<Value>,
        opts: CallOptions,
    ) -> Result<Value> {
        self.call_local_inner(None, action, params.into(), opts)
            .await
    }

    /// [`call_local`](Self::call_local) from a running handler: the call is a child of `parent`.
    pub async fn call_local_from(
        &self,
        parent: &Context,
        action: &str,
        params: impl Into<Value>,
        opts: CallOptions,
    ) -> Result<Value> {
        self.call_local_inner(Some(parent), action, params.into(), opts)
            .await
    }

    async fn call_local_inner(
        &self,
        parent: Option<&Context>,
        action: &str,
        params: Value,
        opts: CallOptions,
    ) -> Result<Value> {
        let ep = self
            .local_endpoint(action)
            .ok_or_else(|| Error::service_not_found(action, Some(self.node_id())))?;
        // Moleculer calls without params get `{}`.
        let params = match params.is_null() {
            true => Value::Object(Map::new()),
            false => params,
        };
        let mut ctx = Context::create(self, params, opts.meta, opts.timeout, parent);
        ctx.stream = opts.stream;
        if let Some(headers) = opts.headers {
            ctx.meta.set_headers(headers);
        }
        ctx.apply_ids(&opts.request_id, &opts.caller);
        ctx.apply_tracking(opts.tracking);
        ctx.apply_retries(opts.retries);
        ctx.node_id = ep.node_id.clone();
        ctx.action = Some(ep.def.name.clone());
        ctx.service = Some(ep.def.service.clone());
        let meta = ctx.meta.clone();
        let copy = ep.fallback.as_ref().map(|_| ctx.clone());
        let res = (ep.handler)(ctx).await;
        if let Some(parent) = parent {
            parent.meta.extend(meta.to_map());
        }
        match (res, &ep.fallback, copy) {
            (Err(err), Some(fallback), Some(ctx)) => {
                tracing::warn!(action, %err, "call failed, running action fallback");
                fallback(ctx, err).await
            }
            (res, ..) => res,
        }
    }

    /// An action of this node's services, private ones included.
    fn local_endpoint(&self, action: &str) -> Option<Arc<ActionEndpoint>> {
        let services = self.services();
        services.iter().find_map(|svc| {
            let mut all = svc.private.iter().chain(&svc.entry.actions);
            all.find(|ep| &*ep.def.name == action).cloned()
        })
    }

    /// Runs the broker `created` hooks of the middlewares; to call right after the build.
    #[allow(dead_code)] // called by the builder
    pub(crate) fn run_created(&self) {
        for mw in self.middlewares() {
            mw.created(self);
        }
    }

    /// Runs the broker `starting` hooks of the middlewares; to call first thing in `start`.
    #[allow(dead_code)] // called by the lifecycle
    pub(crate) async fn run_starting(&self) -> Result<()> {
        for mw in self.middlewares() {
            mw.starting(self).await?;
        }
        Ok(())
    }

    /// Runs the broker `stopping` hooks of the middlewares, last middleware first; to call
    /// first thing in `stop`.
    #[allow(dead_code)] // called by the lifecycle
    pub(crate) async fn run_stopping(&self) -> Result<()> {
        for mw in self.middlewares().iter().rev() {
            mw.stopping(self).await?;
        }
        Ok(())
    }

    /// Runs a service hook of the middlewares (`stopping` and `stopped` last middleware
    /// first): `Starting` before the service waits for its dependencies, `Started` after it
    /// is registered, `Stopping` before its `stopped` hooks, `Stopped` after them.
    #[allow(dead_code)] // called by the lifecycle
    pub(crate) async fn run_service_hook(&self, svc: &Prepared, hook: ServiceHook) -> Result<()> {
        let def = &svc.def;
        let reverse = matches!(hook, ServiceHook::Stopping | ServiceHook::Stopped);
        let order: Vec<_> = match reverse {
            true => self.middlewares().iter().rev().collect(),
            false => self.middlewares().iter().collect(),
        };
        for mw in order {
            match hook {
                ServiceHook::Starting => mw.service_starting(def).await?,
                ServiceHook::Started => mw.service_started(def).await?,
                ServiceHook::Stopping => mw.service_stopping(def).await?,
                ServiceHook::Stopped => mw.service_stopped(def).await?,
            }
        }
        Ok(())
    }

    /// The local services, internal ones included.
    pub(crate) fn local_services(&self) -> Vec<Arc<Prepared>> {
        self.services().clone()
    }

    /// The local services `start` is about to start; services added from now on start at once.
    pub(crate) fn begin_starting(&self) -> Vec<Arc<Prepared>> {
        let services = self.services();
        self.0.starting.store(true, Ordering::Release);
        services.clone()
    }

    fn services(&self) -> MutexGuard<'_, Vec<Arc<Prepared>>> {
        self.0.services.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Sends the changed services to the other nodes, with the balanced queues they need.
    async fn republish(&self) -> Result<()> {
        let Some(transit) = self.transit() else {
            return Ok(());
        };
        if self.options().disable_balancer {
            transit
                .subscribe_balanced(&self.local_services_info())
                .await?;
        }
        transit.services_changed();
        self.send_info(None).await
    }
}

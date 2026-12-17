// Ported from moleculerjs/moleculer src/service-broker.js (start, stop, waitForServices),
// src/service.js (_start, _stop) and src/middlewares/context-tracker.js

use std::{sync::atomic::Ordering, time::Duration};

use futures_util::future::{join_all, try_join_all};
use serde_json::{Value, json};

use crate::{Error, Result, ServiceBroker, prepare::Prepared};

const SERVICE_POLL: Duration = Duration::from_millis(100);

impl ServiceBroker {
    /// Connects the transporter, starts the services, then publishes them.
    pub async fn start(&self) -> Result<()> {
        tracing::info!(node_id = self.node_id(), "starting broker");
        if let Some(registry) = self.metrics() {
            try_join_all(
                self.0
                    .reporters
                    .iter()
                    .map(|r| r.start(registry.clone(), self.clone())),
            )
            .await?;
        }
        if let Some(tracer) = self.tracer() {
            tracer.init(self);
        }
        if let Some(transit) = self.transit() {
            transit.connect(self).await?;
        }
        let services = self.local_services();
        try_join_all(services.iter().map(|svc| self.start_service(svc))).await?;
        // Without the balancer, join the queues before any INFO lists the services.
        if let Some(transit) = self.transit().filter(|_| self.options().disable_balancer) {
            transit
                .subscribe_balanced(&self.local_services_info())
                .await?;
        }
        self.0.started.store(true, Ordering::Release);
        self.0.stopping.store(false, Ordering::Release);
        self.emit_internal("$broker.started", Value::Null).await;
        if let Some(transit) = self.transit() {
            transit.services_changed();
            self.send_info(None).await?;
        }
        for mw in self.middlewares() {
            mw.started(self).await?;
        }
        tracing::info!(services = services.len(), "broker started");
        Ok(())
    }

    /// Waits for the dependencies, runs the `started` hooks, then registers the service.
    pub(crate) async fn start_service(&self, svc: &Prepared) -> Result<()> {
        if !svc.dependencies.is_empty() {
            let deps: Vec<&str> = svc.dependencies.iter().map(String::as_str).collect();
            tracing::info!(service = %svc.entry.name, ?deps, "waiting for dependencies");
            let timeout = svc
                .dependency_timeout
                .unwrap_or(self.options().dependency_timeout);
            self.wait_for_services(&deps, timeout).await?;
        }
        for hook in &svc.started {
            hook(self.clone()).await?;
        }
        self.0.registry.register(svc.entry.clone());
        let changed = json!({ "localService": true });
        self.emit_internal("$services.changed", changed).await;
        Ok(())
    }

    /// Unpublishes the services, waits for running requests, runs the `stopped` hooks, then
    /// disconnects.
    pub async fn stop(&self) -> Result<()> {
        self.0.started.store(false, Ordering::Release);
        if let Some(transit) = self.transit() {
            if self.options().disable_balancer {
                transit.subscribe_balanced(&[]).await?;
            }
            transit.services_changed();
            self.send_info(None).await?;
            tokio::time::sleep(self.options().stop_delay).await;
        }
        self.0.stopping.store(true, Ordering::Release);
        // `stopping` hook: the outgoing remote requests; the services wait for their own in
        // `run_stopped`.
        if let Some(tracker) = &self.0.tracker {
            let timeout = self.options().shutdown_timeout;
            if !tracker.drained_broker(timeout).await {
                tracing::error!(?timeout, "graceful stop timed out, active requests remain");
            }
        }
        let services = self.local_services();
        let results = join_all(services.iter().map(|svc| self.run_stopped(svc))).await;
        // Reporters stop first: a last report must not hit a closed transporter.
        let reporters = join_all(self.0.reporters.iter().map(|r| r.stop())).await;
        if let Some(transit) = self.transit() {
            transit.disconnect(self).await?;
        }
        if let Some(tracer) = self.tracer() {
            tracer.stop();
        }
        self.emit_internal("$broker.stopped", Value::Null).await;
        for svc in &services {
            self.0
                .registry
                .unregister(&svc.entry.node_id, &svc.entry.name);
        }
        let mut stopped = Vec::new();
        for mw in self.middlewares().iter().rev() {
            stopped.push(mw.stopped(self).await);
        }
        tracing::info!("broker stopped");
        results
            .into_iter()
            .chain(reporters)
            .chain(stopped)
            .collect()
    }

    /// Runs the `stopped` hooks of a service one after another, the last added (the service's
    /// own) first, then the mixins'; stops at the first failure, as Moleculer.
    pub(crate) async fn run_stopped(&self, svc: &Prepared) -> Result<()> {
        // `serviceStopping`: wait for the service's own contexts, up to `$shutdownTimeout`.
        if let Some(tracker) = &self.0.tracker {
            let timeout = svc
                .shutdown_timeout
                .unwrap_or(self.options().shutdown_timeout);
            if !tracker.drained_service(&svc.entry.name, timeout).await {
                tracing::error!(service = %svc.entry.name, ?timeout, "graceful stop timed out, active requests remain");
            }
        }
        for hook in svc.stopped.iter().rev() {
            hook(self.clone()).await?;
        }
        Ok(())
    }

    /// Waits until every service (full name) is published by some node. A zero timeout waits
    /// forever.
    pub async fn wait_for_services(&self, services: &[&str], timeout: Duration) -> Result<()> {
        let deadline = (!timeout.is_zero()).then(|| tokio::time::Instant::now() + timeout);
        while !services.iter().all(|s| self.0.registry.has_service(s)) {
            if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                let statuses: Vec<_> = services
                    .iter()
                    .map(|s| json!({ "name": s, "available": self.0.registry.has_service(s) }))
                    .collect();
                let message = "Services waiting is timed out.";
                let data = json!({ "services": services, "statuses": statuses });
                return Err(Error::server(message)
                    .with_kind("WAITFOR_SERVICES")
                    .with_data(data));
            }
            tokio::time::sleep(SERVICE_POLL).await;
        }
        Ok(())
    }

    /// Starts, waits for Ctrl+C or SIGTERM, then stops.
    pub async fn run(&self) -> Result<()> {
        self.start().await?;
        shutdown_signal().await;
        self.stop().await
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

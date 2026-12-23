// Ported from moleculerjs/moleculer src/service-broker.js (start, stop, waitForServices),
// src/service.js (_start, _stop) and src/middlewares/context-tracker.js

use std::{sync::atomic::Ordering, time::Duration};

use futures_util::future::{join_all, try_join_all};
use serde_json::{Value, json};

use crate::{Error, Result, ServiceBroker, prepare::Prepared, services::ServiceHook};

/// Whether a service waited for by [`ServiceBroker::wait_for_services`] is published by some
/// node.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ServiceStatus {
    /// Full service name.
    pub name: String,
    /// Whether some node publishes it.
    pub available: bool,
}

impl ServiceBroker {
    /// Connects the transporter, starts the services, then publishes them. Does nothing when
    /// the broker is already started.
    ///
    /// Without `disable_reconnect`, a transporter that does not connect is tried again every
    /// 5 s, so `start` waits until it does or [`stop`](Self::stop) is called. A `stop` called
    /// before `start` has finished makes it end with an error.
    pub async fn start(&self) -> Result<()> {
        if self.is_started() {
            tracing::warn!("the broker is already started");
            return Ok(());
        }
        let result = self.start_all().await;
        self.0.starting.store(false, Ordering::Release);
        result
    }

    async fn start_all(&self) -> Result<()> {
        tracing::info!(node_id = self.node_id(), "starting broker");
        let stops = self.0.stops.load(Ordering::SeqCst);
        *self.0.fatal.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.0.stopped.send_replace(false);
        if let Some(transit) = self.transit() {
            transit.reset_interrupt();
        }
        self.run_starting().await?;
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
        self.check_not_stopped(stops)?;
        let services = self.begin_starting();
        try_join_all(services.iter().map(|svc| self.start_service(svc))).await?;
        self.check_not_stopped(stops)?;
        // Without the balancer, join the queues before any INFO lists the services.
        if let Some(transit) = self.transit().filter(|_| self.options().disable_balancer) {
            transit
                .subscribe_balanced(&self.local_services_info())
                .await?;
        }
        self.0.stopping.store(false, Ordering::Release);
        self.0.started.store(true, Ordering::SeqCst);
        // Checked after the store: a concurrent `stop` is seen here, or its own store wins.
        self.check_not_stopped(stops)?;
        self.emit_internal("$broker.started", Value::Null).await;
        self.check_not_stopped(stops)?;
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

    /// Fails a `start` that a `stop` has overtaken since `stops` was read.
    fn check_not_stopped(&self, stops: u64) -> Result<()> {
        if self.0.stops.load(Ordering::SeqCst) == stops {
            return Ok(());
        }
        self.0.started.store(false, Ordering::SeqCst);
        // A `stop` still running unregisters the services itself; a finished one has missed
        // those registered after it.
        if *self.0.stopped.borrow() {
            for svc in self.local_services() {
                self.0
                    .registry
                    .unregister(&svc.entry.node_id, &svc.entry.name);
            }
        }
        Err(Error::new(
            "The broker was stopped while starting.",
            500,
            "START_INTERRUPTED",
        ))
    }

    /// Waits for the dependencies, runs the `started` hooks, then registers the service.
    pub(crate) async fn start_service(&self, svc: &Prepared) -> Result<()> {
        self.run_service_hook(svc, ServiceHook::Starting).await?;
        if !svc.dependencies.is_empty() {
            let deps: Vec<&str> = svc.dependencies.iter().map(String::as_str).collect();
            tracing::info!(service = %svc.entry.name, ?deps, "waiting for dependencies");
            let timeout = svc
                .dependency_timeout
                .unwrap_or(self.options().dependency_timeout);
            let interval = svc
                .dependency_interval
                .unwrap_or(self.options().dependency_interval);
            self.wait_for_services_every(&deps, timeout, interval)
                .await?;
        }
        for hook in &svc.started {
            hook(self.clone()).await?;
        }
        self.0.registry.register(svc.entry.clone());
        self.run_service_hook(svc, ServiceHook::Started).await?;
        let changed = json!({ "localService": true });
        self.emit_internal("$services.changed", changed).await;
        Ok(())
    }

    /// Unpublishes the services, waits for running requests, runs the `stopped` hooks, then
    /// disconnects.
    ///
    /// As in Moleculer, it always finishes the stop and resolves: a failing `stopped` hook
    /// is logged and sent as `$broker.error` (type `failedServicesStop`), other failures are
    /// logged. A `start` still trying to connect to the transporter ends with an error. Does
    /// nothing when the broker is already stopped.
    pub async fn stop(&self) -> Result<()> {
        if *self.0.stopped.borrow() {
            return Ok(());
        }
        self.0.stops.fetch_add(1, Ordering::SeqCst);
        self.0.started.store(false, Ordering::SeqCst);
        self.0.starting.store(false, Ordering::Release);
        if let Some(transit) = self.transit() {
            transit.interrupt_connect();
            if let Err(err) = self.unpublish().await {
                tracing::error!(%err, "unable to unpublish the services");
            }
            tokio::time::sleep(self.options().stop_delay).await;
        }
        self.0.stopping.store(true, Ordering::Release);
        if let Err(err) = self.run_stopping().await {
            tracing::error!(%err, "a middleware stopping hook failed");
        }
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
        // Like `Promise.all`, only the first failure is reported.
        if let Some(err) = results.into_iter().find_map(Result::err) {
            tracing::error!(%err, "unable to stop all services");
            let error = json!({
                "name": err.name,
                "message": err.message,
                "code": err.code,
                "type": err.kind,
                "data": err.data,
            });
            let payload =
                json!({ "error": error, "module": "broker", "type": "failedServicesStop" });
            self.emit_internal("$broker.error", payload).await;
        }
        // Reporters stop first: a last report must not hit a closed transporter.
        let reporters = join_all(self.0.reporters.iter().map(|r| r.stop())).await;
        for err in reporters.into_iter().filter_map(Result::err) {
            tracing::error!(%err, "unable to stop a metrics reporter");
        }
        if let Some(transit) = self.transit()
            && let Err(err) = transit.disconnect(self).await
        {
            tracing::error!(%err, "unable to disconnect the transporter");
        }
        if let Some(tracer) = self.tracer() {
            tracer.stop();
        }
        for mw in self.middlewares().iter().rev() {
            if let Err(err) = mw.stopped(self).await {
                tracing::error!(%err, "a middleware failed to stop");
            }
        }
        tracing::info!("broker stopped");
        // After the middlewares and while the services are still registered, so their
        // `$broker.stopped` handlers run, as in Moleculer.
        self.emit_internal("$broker.stopped", Value::Null).await;
        for svc in &services {
            self.0
                .registry
                .unregister(&svc.entry.node_id, &svc.entry.name);
        }
        self.0.stopped.send_replace(true);
        Ok(())
    }

    /// Tells the other nodes that this one no longer serves requests.
    async fn unpublish(&self) -> Result<()> {
        let Some(transit) = self.transit() else {
            return Ok(());
        };
        if self.options().disable_balancer {
            transit.subscribe_balanced(&[]).await?;
        }
        transit.services_changed();
        self.send_info(None).await
    }

    /// Runs the `stopped` hooks of a service one after another, the last added (the service's
    /// own) first, then the mixins'; stops at the first failure, as Moleculer.
    pub(crate) async fn run_stopped(&self, svc: &Prepared) -> Result<()> {
        self.run_service_hook(svc, ServiceHook::Stopping).await?;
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
        self.run_service_hook(svc, ServiceHook::Stopped).await
    }

    /// Waits until every service (full name) is published by some node, and tells which are.
    /// A zero timeout waits forever. Services are looked for every
    /// [`dependency_interval`](crate::BrokerOptions::dependency_interval), and one last time
    /// when the timeout ends.
    pub async fn wait_for_services(
        &self,
        services: &[&str],
        timeout: Duration,
    ) -> Result<Vec<ServiceStatus>> {
        let interval = self.options().dependency_interval;
        self.wait_for_services_every(services, timeout, interval)
            .await
    }

    /// [`wait_for_services`](Self::wait_for_services) with its own check interval.
    pub async fn wait_for_services_every(
        &self,
        services: &[&str],
        timeout: Duration,
        interval: Duration,
    ) -> Result<Vec<ServiceStatus>> {
        let mut names: Vec<&str> = Vec::with_capacity(services.len());
        for name in services {
            if !names.contains(name) {
                names.push(name);
            }
        }
        if names.is_empty() {
            return Ok(Vec::new());
        }
        tracing::info!(services = ?names, "waiting for services");
        let status = || -> Vec<ServiceStatus> {
            let published = |name: &&str| self.0.registry.has_service(name);
            let available = |name| ServiceStatus {
                name: String::from(name),
                available: published(&name),
            };
            names.iter().copied().map(available).collect()
        };
        // A timeout the clock cannot add to now (`Duration::MAX`) means no deadline.
        let deadline = match timeout.is_zero() {
            true => None,
            false => tokio::time::Instant::now().checked_add(timeout),
        };
        loop {
            let statuses = status();
            if statuses.iter().all(|s| s.available) {
                tracing::info!(services = ?names, "services are available");
                return Ok(statuses);
            }
            let remaining =
                deadline.map(|d| d.saturating_duration_since(tokio::time::Instant::now()));
            if remaining.is_some_and(|left| left.is_zero()) {
                let message = "Services waiting is timed out.";
                let list: Vec<Value> = statuses
                    .iter()
                    .map(|s| json!({ "name": s.name, "available": s.available }))
                    .collect();
                let data = json!({ "services": names, "statuses": list });
                return Err(Error::server(message)
                    .with_kind("WAITFOR_SERVICES")
                    .with_data(data));
            }
            // Never sleep past the deadline: the last check happens when it ends.
            let pause = remaining.map_or(interval, |left| interval.min(left));
            tokio::time::sleep(pause).await;
        }
    }

    /// Starts, waits for Ctrl+C or SIGTERM, then stops. It also returns when the broker
    /// stops itself: with an error when another node has the same node ID, which Moleculer
    /// answers by exiting the process.
    ///
    /// With [`skip_process_event_registration`](crate::BrokerBuilder::skip_process_event_registration)
    /// the signals are left to the application, and `run` returns once the broker stops.
    ///
    /// An application with work to do between the start and the wait calls `start`, then
    /// `run`: on a started broker `run` only waits. Waiting for a signal of your own instead
    /// leaves the process alive after the broker has stopped itself.
    pub async fn run(&self) -> Result<()> {
        // It stopped itself after `start`: report that instead of starting it again.
        if let Some(err) = self.fatal_error() {
            return Err(err);
        }
        let mut stopped = self.0.stopped.subscribe();
        let signal = shutdown_signal(self.options().skip_process_event_registration);
        tokio::pin!(signal);
        if !self.is_started() {
            // A signal while starting (e.g. the transporter does not connect) also stops.
            tokio::select! {
                // A broker that stopped itself while starting reports why.
                result = self.start() => result.map_err(|err| self.fatal_error().unwrap_or(err))?,
                () = &mut signal => return self.stop().await,
            }
        }
        tokio::select! {
            () = &mut signal => self.stop().await,
            _ = stopped.wait_for(|stopped| *stopped) => {
                self.fatal_error().map_or(Ok(()), Err)
            }
        }
    }

    /// Why the broker stopped itself, once.
    fn fatal_error(&self) -> Option<Error> {
        let fatal = self
            .0
            .fatal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        fatal.map(|reason| Error::new(reason, 500, "NODEID_CONFLICT"))
    }
}

async fn shutdown_signal(skip: bool) {
    if skip {
        return std::future::pending().await;
    }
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

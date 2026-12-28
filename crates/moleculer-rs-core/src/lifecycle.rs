// Ported from moleculerjs/moleculer src/service-broker.js (start, stop, waitForServices),
// src/service.js (_start, _stop) and src/middlewares/context-tracker.js

use std::{
    future::Future,
    pin::pin,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};

use futures_util::future::{join_all, try_join_all};
use serde_json::{Value, json};
use tokio::sync::watch;

use crate::{
    Error, Result, ServiceBroker, dispatch::CatchPanic, prepare::Prepared, services::ServiceHook,
};

/// What `stop` still gives the answers to leave when its timeout is used up.
const ANSWER_GRACE: Duration = Duration::from_millis(100);

tokio::task_local! {
    /// The broker this task is stopping, so a `stop` from one of its hooks does not wait for
    /// itself.
    static STOPPING: usize;
    /// The services whose `started` hooks this task is running, so a `stop` or a
    /// `remove_service` from one of them does not wait for it.
    static STARTING: Vec<usize>;
}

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
    /// before `start` has finished makes it end with an error. A `start` called while another
    /// one or a `stop` runs waits for it.
    ///
    /// A `params` schema that does not compile fails `start` with a `ServiceSchemaError`
    /// before anything is connected or started, unless the validator is off.
    ///
    /// When a service does not start, `start` waits for the `started` hooks already running,
    /// gives up on the services still waiting for dependencies and returns the first error.
    /// What has started keeps running: call [`stop`](Self::stop) to release it. Calling
    /// `start` again instead starts only what is not started yet.
    pub async fn start(&self) -> Result<()> {
        // A running `stop` would unpublish and disconnect what this starts. One of its own
        // hooks must not wait: the `stop` is waiting for it.
        if !self.in_own_stop() {
            drop(self.0.stop_turn.lock().await);
        }
        let stops = *self.0.stops.borrow();
        let _turn = match self.is_started() {
            true => None,
            false => Some(self.0.start_turn.lock().await),
        };
        if self.is_started() {
            tracing::warn!("the broker is already started");
            return Ok(());
        }
        if *self.0.stops.borrow() != stops {
            return Err(start_interrupted());
        }
        let result = self.start_all(stops).await;
        self.0.starting.store(false, Ordering::Release);
        result
    }

    async fn start_all(&self, stops: u64) -> Result<()> {
        if let Some(err) = self.local_services().iter().find_map(|s| s.invalid.clone()) {
            return Err(err);
        }
        tracing::info!(node_id = self.node_id(), "starting broker");
        *self.0.fatal.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.0.stopped.send_replace(false);
        if let Some(transit) = self.transit() {
            transit.reset_interrupt();
        }
        self.run_starting().await?;
        // A `start` retried without a `stop` finds these running: started twice, they would
        // leave a second set of timers and subscriptions.
        if !self.0.reporting.load(Ordering::Acquire) {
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
            self.0.reporting.store(true, Ordering::Release);
        }
        if let Some(transit) = self.transit()
            && !self.0.linked.load(Ordering::Acquire)
        {
            transit.connect(self).await?;
            self.0.linked.store(true, Ordering::Release);
        }
        self.check_not_stopped(stops)?;
        let services = self.begin_starting();
        // Not `try_join_all`: it would drop the other `started` hooks half way.
        let failed = watch::Sender::new(false);
        let first_error = Mutex::new(None);
        join_all(services.iter().map(|svc| async {
            if let Err(err) = self.start_service(svc, stops, Some(&failed)).await {
                let mut first = first_error.lock().unwrap_or_else(|e| e.into_inner());
                first.get_or_insert(err);
                failed.send_replace(true);
            }
        }))
        .await;
        self.check_not_stopped(stops)?;
        if let Some(err) = first_error.into_inner().unwrap_or_else(|e| e.into_inner()) {
            return Err(err);
        }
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
        // Joins the queues of the services added while the others were starting, too.
        self.send_services().await?;
        for mw in self.middlewares() {
            mw.started(self).await?;
        }
        tracing::info!(services = services.len(), "broker started");
        Ok(())
    }

    /// Fails a `start` that a `stop` has overtaken since `stops` was read.
    fn check_not_stopped(&self, stops: u64) -> Result<()> {
        if *self.0.stops.borrow() == stops {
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
        Err(start_interrupted())
    }

    /// Waits for the dependencies, runs the `started` hooks, then registers the service.
    /// `stops` is what the stop count was when this was asked for: a later `stop` ends it
    /// with an error. `failed` ends the wait for dependencies once another service failed.
    pub(crate) async fn start_service(
        &self,
        svc: &Prepared,
        stops: u64,
        failed: Option<&watch::Sender<bool>>,
    ) -> Result<()> {
        // Started since the last `stop`: a retried `start` leaves it alone.
        if svc.up.load(Ordering::Acquire) == stops + 1 {
            return Ok(());
        }
        let mut stopping = self.0.stops.subscribe();
        let mut removed = svc.removed.subscribe();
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
            let other_failed = async {
                let Some(failed) = failed else {
                    return std::future::pending().await;
                };
                let _ = failed.subscribe().wait_for(|failed| *failed).await;
            };
            tokio::select! {
                result = self.wait_for_services_every(&deps, timeout, interval) => {
                    result?;
                }
                _ = stopping.wait_for(|now| *now != stops) => return Err(start_interrupted()),
                _ = removed.wait_for(|removed| *removed) => return Ok(()),
                () = other_failed => return Ok(()),
            }
        }
        if !svc.started.is_empty() {
            let mut here = STARTING.try_with(Vec::clone).unwrap_or_default();
            here.push(std::ptr::from_ref(svc) as usize);
            let hooks = STARTING.scope(here, self.run_started_hooks(svc, stops));
            if !hooks.await? {
                return Ok(());
            }
        }
        if *self.0.stops.borrow() != stops {
            return Err(start_interrupted());
        }
        if !self.register_unless_removed(svc) {
            return Ok(());
        }
        svc.up.store(stops + 1, Ordering::Release);
        self.run_service_hook(svc, ServiceHook::Started).await?;
        let changed = json!({ "localService": true });
        self.emit_internal("$services.changed", changed).await;
        Ok(())
    }

    /// The `started` hooks one after another; `false` when the service was removed meanwhile.
    async fn run_started_hooks(&self, svc: &Prepared, stops: u64) -> Result<bool> {
        let _starting = svc.starting.lock().await;
        for hook in &svc.started {
            if *self.0.stops.borrow() != stops {
                return Err(start_interrupted());
            }
            if *svc.removed.borrow() {
                return Ok(false);
            }
            hook(self.clone()).await?;
        }
        Ok(true)
    }

    /// Unpublishes the services, waits for running requests, runs the `stopped` hooks, then
    /// disconnects.
    ///
    /// As in Moleculer, it always finishes the stop and resolves: a failing `stopped` hook
    /// is logged and sent as `$broker.error` (type `failedServicesStop`), other failures are
    /// logged, and a panicking hook counts as a failing one. A `start` that has not finished
    /// ends with an error. A `started` hook still running is waited for, up to the shutdown
    /// timeout, so that the `stopped` hooks can release what it opens. Does nothing when the
    /// broker is already stopped or when one of its own stop hooks calls it; while another
    /// `stop` runs, waits for it.
    pub async fn stop(&self) -> Result<()> {
        if *self.0.stopped.borrow() || self.in_own_stop() {
            return Ok(());
        }
        let _turn = self.0.stop_turn.lock().await;
        if *self.0.stopped.borrow() {
            return Ok(());
        }
        let this = Arc::as_ptr(&self.0) as usize;
        STOPPING.scope(this, self.stop_all()).await
    }

    /// Whether this task is stopping this broker.
    fn in_own_stop(&self) -> bool {
        let this = Arc::as_ptr(&self.0) as usize;
        STOPPING.try_with(|broker| *broker == this).unwrap_or(false)
    }

    async fn stop_all(&self) -> Result<()> {
        self.0.stops.send_modify(|stops| *stops += 1);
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
        if let Err(err) = guarded(self.run_stopping()).await {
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
        let deadline = tokio::time::Instant::now().checked_add(self.options().shutdown_timeout);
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
        // The last handlers have ended, their answers may still be on the way out: they must
        // leave before the DISCONNECT, which makes the callers give up.
        if let Some(tracker) = &self.0.tracker {
            let left = deadline.map_or(Duration::MAX, |d| {
                d.saturating_duration_since(tokio::time::Instant::now())
            });
            // A handler over the timeout was reported above; no second full wait for it.
            if !tracker.drained_answers(left.max(ANSWER_GRACE)).await {
                tracing::warn!("some requests were not answered before the disconnect");
            }
        }
        // Reporters stop first: a last report must not hit a closed transporter.
        let reporters = self.0.reporters.iter();
        let reporters = join_all(reporters.map(|r| guarded(async { r.stop().await }))).await;
        for err in reporters.into_iter().filter_map(Result::err) {
            tracing::error!(%err, "unable to stop a metrics reporter");
        }
        if let Some(transit) = self.transit()
            && let Err(err) = transit.disconnect(self).await
        {
            tracing::error!(%err, "unable to disconnect the transporter");
        }
        self.0.linked.store(false, Ordering::Release);
        self.0.reporting.store(false, Ordering::Release);
        if let Some(tracer) = self.tracer() {
            tracer.stop();
        }
        for mw in self.middlewares().iter().rev() {
            if let Err(err) = guarded(async { mw.stopped(self).await }).await {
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
        let this = std::ptr::from_ref(svc) as usize;
        let own = STARTING.try_with(|s| s.contains(&this)).unwrap_or(false);
        if !own {
            let timeout = svc
                .shutdown_timeout
                .unwrap_or(self.options().shutdown_timeout);
            if tokio::time::timeout(timeout, svc.starting.lock())
                .await
                .is_err()
            {
                tracing::error!(service = %svc.entry.name, ?timeout, "`started` is still running, stopping the service anyway");
            }
        }
        guarded(self.run_stopped_hooks(svc)).await
    }

    async fn run_stopped_hooks(&self, svc: &Prepared) -> Result<()> {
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
    /// A second signal while the broker is stopping makes `run` return without waiting for
    /// the stop, so that the process can exit when a `stopped` hook hangs.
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
        let skip = self.options().skip_process_event_registration;
        let signal = shutdown_signal(skip);
        tokio::pin!(signal);
        if !self.is_started() {
            let stops = *self.0.stops.borrow();
            // A signal while starting (e.g. the transporter does not connect) also stops.
            tokio::select! {
                result = self.start() => if let Err(err) = result {
                    // A `stop` overtook the start: `main` must not exit before it is done.
                    if *self.0.stops.borrow() != stops {
                        self.stop_unless_signalled(skip).await?;
                    }
                    // A broker that stopped itself while starting reports why.
                    return Err(self.fatal_error().unwrap_or(err));
                },
                () = &mut signal => return self.stop_unless_signalled(skip).await,
            }
        }
        tokio::select! {
            () = &mut signal => self.stop_unless_signalled(skip).await,
            _ = stopped.wait_for(|stopped| *stopped) => {
                self.fatal_error().map_or(Ok(()), Err)
            }
        }
    }

    /// [`stop`](Self::stop), given up when another signal comes.
    async fn stop_unless_signalled(&self, skip: bool) -> Result<()> {
        tokio::select! {
            result = self.stop() => result,
            () = shutdown_signal(skip) => {
                tracing::warn!("signalled again, not waiting for the broker to stop");
                Ok(())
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

fn start_interrupted() -> Error {
    Error::new(
        "The broker was stopped while starting.",
        500,
        "START_INTERRUPTED",
    )
}

/// Runs a hook; a panic in it becomes its error, so `stop` goes on.
async fn guarded<T>(hook: impl Future<Output = Result<T>>) -> Result<T> {
    CatchPanic(pin!(hook)).await.unwrap_or_else(|payload| {
        let text = payload.downcast_ref::<String>().map(String::as_str);
        let reason = text.or_else(|| payload.downcast_ref::<&str>().copied());
        let reason = reason.unwrap_or("unknown reason");
        Err(Error::new(format!("A hook panicked: {reason}"), 500, ""))
    })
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

// Ported from moleculerjs/moleculer src/service.js (_createAction, _createEvent),
// src/middlewares/debounce.js and src/middlewares/throttle.js

use std::{
    sync::{Arc, Mutex, atomic::AtomicU64},
    time::{Duration, Instant},
};

use serde_json::{Map, Value};
use tokio::{sync::watch, task::AbortHandle};

use crate::{
    ActionDef, ActionHandler, BrokerOptions, CacheOptions, Context, EventDef, EventHandler,
    FallbackHandler, Middleware, Service, Version, Visibility,
    action::{BulkheadOptions, CircuitBreakerOptions, RetryOptions},
    hooks,
    middleware::ServiceDef,
    registry::{ActionEndpoint, EventEndpoint, ServiceEntry},
    service::Hook,
    validator,
};

/// The options a handler declares, as they are published: the ones it sets.
fn declared<const N: usize>(options: [(&str, Option<Value>); N]) -> Map<String, Value> {
    let set = options.into_iter();
    set.filter_map(|(key, info)| Some((key.to_owned(), info?)))
        .collect()
}

/// A service ready to publish, with its lifecycle hooks.
pub(crate) struct Prepared {
    pub entry: ServiceEntry,
    /// The service as the service hooks of the middlewares see it.
    pub def: Arc<ServiceDef>,
    /// Private actions: not registered, so only [`ServiceBroker::call_local`] reaches them.
    ///
    /// [`ServiceBroker::call_local`]: crate::ServiceBroker::call_local
    pub private: Vec<Arc<ActionEndpoint>>,
    pub dependencies: Vec<String>,
    /// A `params` schema that does not compile: the service must not start.
    pub invalid: Option<crate::Error>,
    /// Set by `remove_service`, which ends a start still waiting.
    pub removed: watch::Sender<bool>,
    /// One more than the stop count of the start that started it; `0` before.
    pub up: AtomicU64,
    /// Held while the `started` hooks run, so the `stopped` hooks come after them.
    pub starting: tokio::sync::Mutex<()>,
    pub started: Vec<Hook>,
    pub stopped: Vec<Hook>,
    /// `$dependencyTimeout` setting; `None` (or zero) uses the broker's.
    pub dependency_timeout: Option<Duration>,
    /// `$dependencyInterval` setting; `None` (or zero) uses the broker's.
    pub dependency_interval: Option<Duration>,
    /// `$shutdownTimeout` setting; `None` (or zero) uses the broker's.
    pub shutdown_timeout: Option<Duration>,
}

/// Wraps the handlers of a service: user middlewares, then hooks and the validator, then the
/// built-in middlewares, as Moleculer orders them. Retry, circuit breaker and bulkhead
/// settings of actions and events are merged over the broker's `options`.
pub(crate) fn prepare_with(
    svc: Service,
    node_id: &Arc<str>,
    middlewares: &[Arc<dyn Middleware>],
    user: usize,
    options: &BrokerOptions,
) -> Prepared {
    let svc = svc.resolve();
    let name: Arc<str> = svc.full_name().into();
    let service_def = Arc::new(ServiceDef {
        name: svc.name.as_str().into(),
        full_name: name.clone(),
        version: svc.version.clone(),
        settings: svc.settings.clone(),
        metadata: svc.metadata.clone(),
    });
    for mw in middlewares {
        mw.service_creating(&service_def);
    }
    // `$noServiceNamePrefix`: actions keep their bare names, as in Moleculer.
    let prefix = match svc.setting("$noServiceNamePrefix") {
        true => String::new(),
        false => format!("{name}."),
    };
    let group: Arc<str> = svc.name.as_str().into();
    let (inner, outer) = middlewares.split_at(user.min(middlewares.len()));
    let service_hooks = svc.hooks;
    // `$cache`: default cache of the actions that set none.
    let default_cache = CacheOptions::from_info(svc.settings.get("$cache"));
    let millis = |key: &str| {
        let ms = svc.settings.get(key).and_then(Value::as_f64);
        ms.filter(|ms| *ms > 0.0)
            .and_then(|ms| Duration::try_from_secs_f64(ms / 1000.0).ok())
    };
    let dependency_timeout = millis("$dependencyTimeout");
    let dependency_interval = millis("$dependencyInterval");
    let shutdown_timeout = millis("$shutdownTimeout");
    let mut invalid = None;
    let endpoints = svc.actions.into_iter().map(|action| {
        let declared = declared([
            ("bulkhead", action.bulkhead.map(BulkheadOptions::to_info)),
            (
                "retryPolicy",
                action.retry_policy.map(RetryOptions::to_info),
            ),
            (
                "circuitBreaker",
                action.circuit_breaker.map(CircuitBreakerOptions::to_info),
            ),
        ]);
        let def = ActionDef {
            name: format!("{prefix}{}", action.name).into(),
            service: name.clone(),
            timeout: action.timeout,
            cache: action.cache.or_else(|| default_cache.clone()),
            params: action.params,
            visibility: action.visibility.unwrap_or_default(),
            bulkhead: action.bulkhead.map(|o| o.merged(options)),
            retry_policy: action.retry_policy.map(|o| o.merged(options)),
            circuit_breaker: action.circuit_breaker.map(|o| o.merged(options)),
            tracing: action.tracing,
            rest: action.rest,
            props: action.props,
            strategy: action.strategy,
            published: declared,
        };
        let handler = inner
            .iter()
            .fold(action.handler, |h, mw| mw.local_action(h, &def));
        let handler = hooks::wrap(handler, &action.name, &service_hooks, &action.hooks);
        let handler = match options.validator {
            true => validator::wrap(handler, &def, &mut invalid),
            false => handler,
        };
        let handler = wrap_outer(handler, outer, &def, action.fallback.as_ref());
        Arc::new(ActionEndpoint {
            fallback: action.fallback,
            ..ActionEndpoint::new(node_id.clone(), true, def, handler)
        })
    });
    // As in Moleculer, private actions are not registered: only the service itself calls them.
    let (private, actions): (Vec<_>, Vec<_>) =
        endpoints.partition(|ep| ep.def.visibility == Visibility::Private);
    let events = svc.events.into_iter().map(|event| {
        // Only a group that was set is published; the default is the service name.
        let declared = declared([
            ("group", event.group.clone().map(Value::from)),
            ("bulkhead", event.bulkhead.map(BulkheadOptions::to_info)),
        ]);
        let def = EventDef {
            name: event.name.into(),
            group: event.group.map_or_else(|| group.clone(), Into::into),
            service: name.clone(),
            params: event.params,
            bulkhead: event.bulkhead.map(|o| o.merged(options)),
            tracing: event.tracing,
            strategy: event.strategy,
            published: declared,
        };
        // The user's middlewares see the payload after the validator, as in Moleculer.
        let handler = inner
            .iter()
            .fold(event.handler, |h, mw| mw.local_event(h, &def));
        let handler = match options.validator {
            true => validator::wrap_event(handler, &def, &mut invalid),
            false => handler,
        };
        let mut handler = outer.iter().fold(handler, |h, mw| mw.local_event(h, &def));
        if let Some(wait) = event.debounce {
            handler = debounce(handler, wait, def.name.clone());
        }
        if let Some(wait) = event.throttle {
            handler = throttle(handler, wait);
        }
        Arc::new(EventEndpoint {
            node_id: node_id.clone(),
            def,
            handler: Some(handler),
        })
    });
    let entry = ServiceEntry {
        actions,
        events: events.collect(),
        name,
        raw_name: group,
        version: match svc.version {
            Some(Version::Number(v)) => v.into(),
            Some(Version::Name(v)) => v.into(),
            None => Value::Null,
        },
        node_id: node_id.clone(),
        local: true,
        settings: Value::Object(public_settings(svc.settings)),
        metadata: Value::Object(svc.metadata),
        dependencies: svc
            .dependencies
            .iter()
            .map(|d| Value::from(d.as_str()))
            .collect(),
    };
    // Moleculer's `createService` throws before these.
    if invalid.is_none() {
        for hook in &svc.created {
            hook(&service_def);
        }
        for mw in middlewares {
            mw.service_created(&service_def);
        }
    }
    Prepared {
        entry,
        def: service_def,
        private,
        dependencies: svc.dependencies,
        invalid,
        removed: watch::Sender::new(false),
        up: AtomicU64::new(0),
        starting: tokio::sync::Mutex::default(),
        started: svc.started,
        stopped: svc.stopped,
        dependency_timeout,
        dependency_interval,
        shutdown_timeout,
    }
}

/// Wraps with the built-in middlewares. The action `fallback` goes right after the timeout,
/// where Moleculer puts it: below the error handler, tracing and metrics.
fn wrap_outer(
    mut handler: ActionHandler,
    outer: &[Arc<dyn Middleware>],
    def: &ActionDef,
    fallback: Option<&FallbackHandler>,
) -> ActionHandler {
    let mut pending = fallback;
    for mw in outer {
        handler = mw.local_action(handler, def);
        if mw.is_timeout()
            && let Some(fallback) = pending.take()
        {
            handler = for_requests(handler, fallback.clone(), def);
        }
    }
    match pending {
        Some(fallback) => for_requests(handler, fallback.clone(), def),
        None => handler,
    }
}

/// The action fallback for requests of other nodes, which call the handler directly. A local
/// call applies the fallback itself, after its retries (see `call_full`).
fn for_requests(next: ActionHandler, fallback: FallbackHandler, def: &ActionDef) -> ActionHandler {
    let (service, name) = (def.service.clone(), def.name.clone());
    Arc::new(move |ctx: Context| {
        if *ctx.node_id == *ctx.broker.node_id() {
            return next(ctx);
        }
        let copy = ctx.clone();
        let (answer, fallback) = (next(ctx), fallback.clone());
        let (service, name) = (service.clone(), name.clone());
        Box::pin(async move {
            match answer.await {
                Err(err) => {
                    tracing::warn!(action = %name, %err, "request failed, running action fallback");
                    let labels = [("service", &*service), ("action", &*name)];
                    copy.broker.count_fault(|f| &f.fallback, &labels);
                    fallback(copy, err).await
                }
                answered => answered,
            }
        })
    })
}

/// Settings without `$secureSettings` and the paths it lists (`db.password` too), as
/// Moleculer's `_.omit`.
fn public_settings(mut settings: Map<String, Value>) -> Map<String, Value> {
    if let Some(Value::Array(secure)) = settings.remove("$secureSettings") {
        for path in secure.iter().filter_map(Value::as_str) {
            omit_path(&mut settings, path);
        }
    }
    settings
}

/// Removes a key, or a dotted path of nested objects; a literal key wins as in lodash.
fn omit_path(map: &mut Map<String, Value>, path: &str) {
    if map.remove(path).is_some() {
        return;
    }
    let Some((head, rest)) = path.split_once('.') else {
        return;
    };
    if let Some(Value::Object(inner)) = map.get_mut(head) {
        omit_path(inner, rest);
    }
}

/// Runs the handler once `wait` passes with no newer event; earlier ones are dropped.
fn debounce(handler: EventHandler, wait: Duration, name: Arc<str>) -> EventHandler {
    let timer: Arc<Mutex<Option<AbortHandle>>> = Arc::default();
    Arc::new(move |ctx| {
        let (handler, name, slot) = (handler.clone(), name.clone(), timer.clone());
        // Locked while spawning, so a quick timer sees its own handle in the slot.
        let mut current = timer.lock().unwrap_or_else(|e| e.into_inner());
        let task = tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            {
                // Fired: a newer event must not abort this run.
                let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
                if slot.as_ref().is_some_and(|t| t.id() == tokio::task::id()) {
                    *slot = None;
                }
            }
            if let Err(err) = handler(ctx).await {
                tracing::error!(event = %name, %err, "event handler failed");
            }
        });
        if let Some(previous) = current.replace(task.abort_handle()) {
            previous.abort();
        }
        drop(current);
        Box::pin(async { Ok(()) })
    })
}

/// Runs the handler at most once per `wait`; events in between are dropped.
fn throttle(handler: EventHandler, wait: Duration) -> EventHandler {
    let last: Arc<Mutex<Option<Instant>>> = Arc::default();
    Arc::new(move |ctx| {
        let now = Instant::now();
        {
            let mut last = last.lock().unwrap_or_else(|e| e.into_inner());
            if last.is_some_and(|at| now.duration_since(at) < wait) {
                return Box::pin(async { Ok(()) });
            }
            *last = Some(now);
        }
        handler(ctx)
    })
}

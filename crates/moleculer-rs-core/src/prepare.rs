// Ported from moleculerjs/moleculer src/service.js (_createAction, _createEvent),
// src/middlewares/debounce.js and src/middlewares/throttle.js

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde_json::{Map, Value};
use tokio::task::AbortHandle;

use crate::{
    ActionDef, CacheOptions, EventDef, EventHandler, Hook, Middleware, Service, Version,
    Visibility, hooks,
    registry::{ActionEndpoint, EventEndpoint, ServiceEntry},
    validator,
};

/// A service ready to publish, with its lifecycle hooks.
pub(crate) struct Prepared {
    pub entry: ServiceEntry,
    pub dependencies: Vec<String>,
    pub started: Vec<Hook>,
    pub stopped: Vec<Hook>,
    /// `$dependencyTimeout` setting; `None` (or zero) uses the broker's.
    pub dependency_timeout: Option<Duration>,
    /// `$shutdownTimeout` setting; `None` (or zero) uses the broker's.
    pub shutdown_timeout: Option<Duration>,
}

/// Wraps the handlers of a service: user middlewares, then hooks and the validator, then the
/// built-in middlewares, as Moleculer orders them.
pub(crate) fn prepare(
    svc: Service,
    node_id: &Arc<str>,
    middlewares: &[Arc<dyn Middleware>],
    user: usize,
) -> Prepared {
    let name: Arc<str> = svc.full_name().into();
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
    let dependency_timeout = svc
        .settings
        .get("$dependencyTimeout")
        .and_then(Value::as_f64)
        .filter(|ms| *ms > 0.0)
        .map(|ms| Duration::from_secs_f64(ms / 1000.0));
    let shutdown_timeout = svc
        .settings
        .get("$shutdownTimeout")
        .and_then(Value::as_f64)
        .filter(|ms| *ms > 0.0)
        .map(|ms| Duration::from_secs_f64(ms / 1000.0));
    // As in Moleculer, private actions are not registered.
    let public = svc.actions.into_iter();
    let actions = public
        .filter(|a| a.visibility != Some(Visibility::Private))
        .map(|action| {
            let def = ActionDef {
                name: format!("{prefix}{}", action.name).into(),
                service: name.clone(),
                timeout: action.timeout,
                cache: action.cache.or_else(|| default_cache.clone()),
                params: action.params,
                visibility: action.visibility.unwrap_or_default(),
                bulkhead: action.bulkhead,
                retry_policy: action.retry_policy,
                circuit_breaker: action.circuit_breaker,
                tracing: action.tracing,
                rest: action.rest,
                props: action.props,
            };
            let handler = inner
                .iter()
                .fold(action.handler, |h, mw| mw.local_action(h, &def));
            let handler = hooks::wrap(handler, &action.name, &service_hooks, &action.hooks);
            let handler = validator::wrap(handler, &def);
            let handler = outer.iter().fold(handler, |h, mw| mw.local_action(h, &def));
            Arc::new(ActionEndpoint {
                fallback: action.fallback,
                ..ActionEndpoint::new(node_id.clone(), true, def, handler)
            })
        });
    let events = svc.events.into_iter().map(|event| {
        let def = EventDef {
            name: event.name.into(),
            group: event.group.map_or_else(|| group.clone(), Into::into),
            service: name.clone(),
            params: event.params,
            bulkhead: event.bulkhead,
            tracing: event.tracing,
        };
        let handler = validator::wrap_event(event.handler, &def);
        let mut handler = middlewares
            .iter()
            .fold(handler, |h, mw| mw.local_event(h, &def));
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
        actions: actions.collect(),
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
    Prepared {
        entry,
        dependencies: svc.dependencies,
        started: svc.started,
        stopped: svc.stopped,
        dependency_timeout,
        shutdown_timeout,
    }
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

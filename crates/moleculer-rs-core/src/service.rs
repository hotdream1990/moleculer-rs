// Ported from moleculerjs/moleculer src/service.js

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use serde_json::Value;

use crate::{CacheOptions, Context, Error, Result, ServiceBroker};

/// Boxed `Send` future.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
/// Type-erased action handler.
pub type ActionHandler = Arc<dyn Fn(Context) -> BoxFuture<Result<Value>> + Send + Sync>;
/// Type-erased event handler.
pub type EventHandler = Arc<dyn Fn(Context) -> BoxFuture<Result<()>> + Send + Sync>;
/// Type-erased action fallback, called with the context and the error.
pub type FallbackHandler = Arc<dyn Fn(Context, Error) -> BoxFuture<Result<Value>> + Send + Sync>;
/// Lifecycle hook, called with the broker.
pub type Hook = Arc<dyn Fn(ServiceBroker) -> BoxFuture<Result<()>> + Send + Sync>;

/// Service version: `2` gives `v2.name`, `"staging"` gives `staging.name`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Version {
    /// Numeric version.
    Number(u32),
    /// Named version.
    Name(String),
}

impl From<u32> for Version {
    fn from(v: u32) -> Self {
        Self::Number(v)
    }
}

impl From<&str> for Version {
    fn from(v: &str) -> Self {
        Self::Name(v.into())
    }
}

impl From<String> for Version {
    fn from(v: String) -> Self {
        Self::Name(v)
    }
}

/// An action: a named request handler.
pub struct Action {
    pub(crate) name: String,
    pub(crate) handler: ActionHandler,
    pub(crate) timeout: Option<Duration>,
    pub(crate) fallback: Option<FallbackHandler>,
    pub(crate) cache: Option<CacheOptions>,
}

impl Action {
    /// Creates an action. The handler may return anything convertible into a JSON [`Value`].
    pub fn new<F, Fut, R>(name: impl Into<String>, handler: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        let handler: ActionHandler = Arc::new(move |ctx| {
            let fut = handler(ctx);
            Box::pin(async move { fut.await.map(Into::into) })
        });
        Self {
            name: name.into(),
            handler,
            timeout: None,
            fallback: None,
            cache: None,
        }
    }

    /// Overrides the broker request timeout for this action.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Caches results. Needs a broker cacher, see [`BrokerBuilder::cacher`](crate::BrokerBuilder::cacher).
    pub fn cache(mut self, cache: CacheOptions) -> Self {
        self.cache = Some(cache);
        self
    }

    /// Answers in place of the action when a call to it fails, after any retries.
    pub fn fallback<F, Fut, R>(mut self, fallback: F) -> Self
    where
        F: Fn(Context, Error) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        self.fallback = Some(Arc::new(move |ctx, err| {
            let fut = fallback(ctx, err);
            Box::pin(async move { fut.await.map(Into::into) })
        }));
        self
    }
}

/// An event subscription.
pub struct Event {
    pub(crate) name: String,
    pub(crate) group: Option<String>,
    pub(crate) handler: EventHandler,
}

impl Event {
    /// Subscribes to an event name. Supports `*` (one segment), `**` (any) and `?` wildcards.
    pub fn new<F, Fut>(name: impl Into<String>, handler: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let handler: EventHandler = Arc::new(move |ctx| Box::pin(handler(ctx)));
        Self {
            name: name.into(),
            group: None,
            handler,
        }
    }

    /// Sets the balancing group. Defaults to the service name.
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }
}

/// A service definition.
pub struct Service {
    pub(crate) name: String,
    pub(crate) version: Option<Version>,
    pub(crate) actions: Vec<Action>,
    pub(crate) events: Vec<Event>,
    pub(crate) started: Option<Hook>,
    pub(crate) stopped: Option<Hook>,
}

impl Service {
    /// Creates an empty service.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            version: None,
            actions: Vec::new(),
            events: Vec::new(),
            started: None,
            stopped: None,
        }
    }

    /// Sets the version.
    pub fn version(mut self, version: impl Into<Version>) -> Self {
        self.version = Some(version.into());
        self
    }

    /// Adds an action.
    pub fn action(mut self, action: Action) -> Self {
        self.actions.push(action);
        self
    }

    /// Adds an event subscription.
    pub fn event(mut self, event: Event) -> Self {
        self.events.push(event);
        self
    }

    /// Runs when the broker starts, before the service is published.
    pub fn on_started<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(ServiceBroker) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.started = Some(Arc::new(move |broker| Box::pin(hook(broker))));
        self
    }

    /// Runs when the broker stops, after the service is unpublished.
    pub fn on_stopped<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(ServiceBroker) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.stopped = Some(Arc::new(move |broker| Box::pin(hook(broker))));
        self
    }

    /// Name with the version prefix, e.g. `v2.math`.
    pub fn full_name(&self) -> String {
        match &self.version {
            Some(Version::Number(v)) => format!("v{v}.{}", self.name),
            Some(Version::Name(v)) => format!("{v}.{}", self.name),
            None => self.name.clone(),
        }
    }
}

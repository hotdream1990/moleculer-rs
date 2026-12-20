// Ported from moleculerjs/moleculer src/service.js

use std::{future::Future, sync::Arc};

use serde_json::{Map, Value};

use crate::{
    Action, BoxFuture, Context, Error, Event, EventHandler, Result, ServiceBroker, hooks::Hooks,
    middleware::ServiceDef,
};

/// Lifecycle hook, called with the broker.
pub(crate) type Hook = Arc<dyn Fn(ServiceBroker) -> BoxFuture<Result<()>> + Send + Sync>;
/// Called once the mixins are merged, with the merged service.
type MergedHook = Arc<dyn Fn(&mut Service) + Send + Sync>;
/// Called when the service is created, with the service as middlewares see it.
type CreatedHook = Arc<dyn Fn(&ServiceDef) + Send + Sync>;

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

/// A service definition.
pub struct Service {
    pub(crate) name: String,
    pub(crate) version: Option<Version>,
    pub(crate) settings: Map<String, Value>,
    pub(crate) metadata: Map<String, Value>,
    pub(crate) dependencies: Vec<String>,
    pub(crate) actions: Vec<Action>,
    /// Mixin actions this service removes (`actions: { name: false }` in Moleculer).
    pub(crate) dropped: Vec<String>,
    pub(crate) events: Vec<Event>,
    pub(crate) hooks: Hooks,
    pub(crate) started: Vec<Hook>,
    pub(crate) stopped: Vec<Hook>,
    pub(crate) merged: Vec<MergedHook>,
    pub(crate) created: Vec<CreatedHook>,
    /// Merged when the service is prepared, so own actions, events, settings, metadata and
    /// hooks win in any order of builder calls.
    mixins: Vec<Service>,
}

impl Service {
    /// Creates an empty service.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            version: None,
            settings: Map::new(),
            metadata: Map::new(),
            dependencies: Vec::new(),
            actions: Vec::new(),
            dropped: Vec::new(),
            events: Vec::new(),
            hooks: Hooks::default(),
            started: Vec::new(),
            stopped: Vec::new(),
            merged: Vec::new(),
            created: Vec::new(),
            mixins: Vec::new(),
        }
    }

    /// Sets the version.
    pub fn version(mut self, version: impl Into<Version>) -> Self {
        self.version = Some(version.into());
        self
    }

    /// Settings published to other nodes, except the keys listed in `$secureSettings`.
    pub fn settings(mut self, settings: Value) -> Self {
        if let Value::Object(map) = settings {
            self.settings = map;
        }
        self
    }

    /// Metadata published to other nodes.
    pub fn metadata(mut self, metadata: Value) -> Self {
        if let Value::Object(map) = metadata {
            self.metadata = map;
        }
        self
    }

    /// Services (full names) to wait for before `started` runs and this service is published.
    pub fn dependencies<I, S>(mut self, services: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.dependencies
            .extend(services.into_iter().map(Into::into));
        self
    }

    /// Adds an action.
    pub fn action(mut self, action: Action) -> Self {
        self.actions.push(action);
        self
    }

    /// Removes an action inherited from a mixin, as `actions: { name: false }` does in
    /// Moleculer. Works before or after [`mixin`](Self::mixin).
    pub fn remove_action(mut self, name: impl Into<String>) -> Self {
        let name = name.into();
        self.actions.retain(|a| a.name != name);
        self.dropped.push(name);
        self
    }

    /// Adds an event subscription.
    pub fn event(mut self, event: Event) -> Self {
        self.events.push(event);
        self
    }

    /// Runs before the actions matching `pattern`: `*`, a name, or names joined by `|`.
    pub fn before<F, Fut>(mut self, pattern: &str, hook: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Context>> + Send + 'static,
    {
        self.hooks.add_before(pattern, hook);
        self
    }

    /// Runs after the actions matching `pattern` succeed.
    pub fn after<F, Fut, R>(mut self, pattern: &str, hook: F) -> Self
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        self.hooks.add_after(pattern, hook);
        self
    }

    /// Runs when the actions matching `pattern` fail.
    pub fn error<F, Fut, R>(mut self, pattern: &str, hook: F) -> Self
    where
        F: Fn(Context, Error) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        self.hooks.add_error(pattern, hook);
        self
    }

    /// Runs when the broker starts, after dependencies, before the service is published.
    pub fn on_started<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(ServiceBroker) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.started
            .push(Arc::new(move |broker| Box::pin(hook(broker))));
        self
    }

    /// Runs when the broker stops, after the service is unpublished.
    pub fn on_stopped<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(ServiceBroker) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.stopped
            .push(Arc::new(move |broker| Box::pin(hook(broker))));
        self
    }

    /// Runs once the mixins are merged, with the merged service, as the `merged` hook of
    /// Moleculer; use [`apply`](Self::apply) to change it. Hooks of mixins run first.
    pub fn merged<F>(mut self, hook: F) -> Self
    where
        F: Fn(&mut Service) + Send + Sync + 'static,
    {
        self.merged.push(Arc::new(hook));
        self
    }

    /// Runs when the service is created, before it starts, as the `created` hook of
    /// Moleculer. Hooks of mixins run first.
    pub fn on_created<F>(mut self, hook: F) -> Self
    where
        F: Fn(&ServiceDef) + Send + Sync + 'static,
    {
        self.created.push(Arc::new(hook));
        self
    }

    /// Changes this service in place with the builder methods, e.g. inside a
    /// [`merged`](Self::merged) hook.
    pub fn apply(&mut self, change: impl FnOnce(Service) -> Service) {
        let own = std::mem::replace(self, Service::new(""));
        *self = change(own);
    }

    /// Merges a reusable service into this one, as Moleculer mixins do: this service's
    /// actions and settings win, events and lifecycle hooks of both run (mixin first). The
    /// merge happens when the service is added to a broker, so the order of the builder
    /// calls does not matter. With several mixins, earlier ones win over later ones.
    pub fn mixin(mut self, mixin: Service) -> Self {
        self.mixins.push(mixin);
        self
    }

    /// The service with its mixins merged and the `merged` hooks run.
    pub(crate) fn resolve(self) -> Self {
        let mut svc = self.flatten();
        for hook in std::mem::take(&mut svc.merged) {
            hook(&mut svc);
        }
        svc
    }

    /// Merges the mixins, nested ones first; the `merged` hooks are kept to run once.
    fn flatten(mut self) -> Self {
        for mixin in std::mem::take(&mut self.mixins) {
            self = self.merge(mixin.flatten());
        }
        self
    }

    fn merge(mut self, mixin: Service) -> Self {
        let mut settings = mixin.settings;
        let secure = merge_secure(&self.settings, &settings);
        defaults_deep(&mut self.settings, &mut settings);
        if let Some(secure) = secure {
            self.settings.insert("$secureSettings".into(), secure);
        }
        let mut metadata = mixin.metadata;
        defaults_deep(&mut self.metadata, &mut metadata);
        for dep in mixin.dependencies {
            if !self.dependencies.contains(&dep) {
                self.dependencies.push(dep);
            }
        }
        let mut inherited = Vec::new();
        for action in mixin.actions {
            if self.dropped.contains(&action.name) {
                continue;
            }
            match self.actions.iter_mut().find(|a| a.name == action.name) {
                Some(own) => own.inherit(action),
                None => inherited.push(action),
            }
        }
        self.actions.splice(0..0, inherited);
        let mut inherited = Vec::new();
        for event in mixin.events {
            match self.events.iter_mut().find(|e| e.name == event.name) {
                Some(own) => own.inherit(event),
                None => inherited.push(event),
            }
        }
        self.events.splice(0..0, inherited);
        self.hooks.merge(mixin.hooks);
        self.started.splice(0..0, mixin.started);
        self.stopped.splice(0..0, mixin.stopped);
        self.merged.splice(0..0, mixin.merged);
        self.created.splice(0..0, mixin.created);
        if self.version.is_none() {
            self.version = mixin.version;
        }
        self
    }

    /// Name with the version prefix, e.g. `v2.math`.
    /// Versioned name, `v2.users`; just the name with the `$noVersionPrefix` setting, as in
    /// Moleculer.
    pub fn full_name(&self) -> String {
        let version = self
            .merged_version()
            .filter(|_| !self.setting("$noVersionPrefix"));
        match version {
            Some(Version::Number(v)) => format!("v{v}.{}", self.name),
            Some(Version::Name(v)) => format!("{v}.{}", self.name),
            None => self.name.clone(),
        }
    }

    /// A flag setting, as the merged service would have it: this service's own value, else
    /// the first mixin's.
    pub(crate) fn setting(&self, flag: &str) -> bool {
        self.lookup(flag) == Some(&Value::Bool(true))
    }

    fn lookup(&self, key: &str) -> Option<&Value> {
        let own = self.settings.get(key);
        own.or_else(|| self.mixins.iter().find_map(|m| m.lookup(key)))
    }

    /// The version of the merged service.
    fn merged_version(&self) -> Option<&Version> {
        let own = self.version.as_ref();
        own.or_else(|| self.mixins.iter().find_map(Service::merged_version))
    }
}

/// One event handler running both, as Moleculer runs an array of handlers.
pub(crate) fn both(first: EventHandler, second: EventHandler) -> EventHandler {
    Arc::new(move |ctx: Context| {
        let (a, b) = (first(ctx.clone()), second(ctx));
        Box::pin(async move {
            let (a, b) = futures_util::future::join(a, b).await;
            a.and(b)
        })
    })
}

/// `_.defaultsDeep`: fills keys missing in `target` from `src`, recursing into objects and
/// merging arrays by index.
pub(crate) fn defaults_deep(target: &mut Map<String, Value>, src: &mut Map<String, Value>) {
    for (key, value) in std::mem::take(src) {
        match target.get_mut(&key) {
            Some(slot) => defaults_deep_value(slot, value),
            None => {
                target.insert(key, value);
            }
        }
    }
}

/// [`defaults_deep`] on any value: objects merge by key, arrays by index, the rest stays.
pub(crate) fn defaults_deep_value(target: &mut Value, src: Value) {
    match (target, src) {
        (Value::Object(t), Value::Object(mut s)) => defaults_deep(t, &mut s),
        (Value::Array(t), Value::Array(s)) => {
            for (i, v) in s.into_iter().enumerate() {
                match t.get_mut(i) {
                    Some(slot) => defaults_deep_value(slot, v),
                    None => t.push(v),
                }
            }
        }
        _ => {}
    }
}

/// Union of both `$secureSettings` lists, if either has one.
fn merge_secure(a: &Map<String, Value>, b: &Map<String, Value>) -> Option<Value> {
    let list = |m: &Map<String, Value>| m.get("$secureSettings").and_then(Value::as_array).cloned();
    let (a, b) = (list(a), list(b));
    if a.is_none() && b.is_none() {
        return None;
    }
    let mut all = b.unwrap_or_default();
    for item in a.unwrap_or_default() {
        if !all.contains(&item) {
            all.push(item);
        }
    }
    Some(Value::Array(all))
}

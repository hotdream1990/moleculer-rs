// Ported from moleculerjs/moleculer src/registry/*.js

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
};

use arc_swap::ArcSwap;
use serde_json::Value;

use crate::{
    ActionDef, ActionHandler, Error, EventDef, EventHandler, FallbackHandler, Result, Strategy,
    fault::Circuit,
    fxhash::NameMap,
    pattern::matches,
    strategy::{Hint, LatencyOptions, Watch},
};

/// Anything a strategy can balance between.
trait Endpoint {
    fn node_id(&self) -> &str;

    /// Whether the endpoint has a circuit breaker of its own, which may take it out of turn.
    fn has_breaker(&self) -> bool {
        false
    }
}

impl Endpoint for ActionEndpoint {
    fn node_id(&self) -> &str {
        &self.node_id
    }

    fn has_breaker(&self) -> bool {
        self.def
            .circuit_breaker
            .as_ref()
            .is_some_and(|cb| cb.enabled)
    }
}

impl Endpoint for EventEndpoint {
    fn node_id(&self) -> &str {
        &self.node_id
    }
}

pub(crate) struct ActionEndpoint {
    pub node_id: Arc<str>,
    pub local: bool,
    pub def: ActionDef,
    /// Local handler, or the remote request sender; both wrapped by middlewares.
    pub handler: ActionHandler,
    /// Fallback of a local action.
    pub fallback: Option<FallbackHandler>,
    /// Shared with the endpoint that replaces this one when its node updates its services.
    pub circuit: Arc<Circuit>,
    /// Timed first polls of the handler that ran long, in a row. Enough of them and requests
    /// for it get their own task (see `spawn_after_first_poll`).
    pub slow: AtomicU8,
}

impl ActionEndpoint {
    pub fn new(node_id: Arc<str>, local: bool, def: ActionDef, handler: ActionHandler) -> Self {
        Self {
            node_id,
            local,
            def,
            handler,
            fallback: None,
            circuit: Arc::new(Circuit::new()),
            slow: AtomicU8::new(0),
        }
    }
}

pub(crate) struct EventEndpoint {
    pub node_id: Arc<str>,
    pub def: EventDef,
    /// `None` on remote nodes: events go there as packets.
    pub handler: Option<EventHandler>,
}

/// A service published by a node.
#[derive(Clone)]
pub(crate) struct ServiceEntry {
    pub name: Arc<str>,
    pub raw_name: Arc<str>,
    pub version: Value,
    pub node_id: Arc<str>,
    pub local: bool,
    pub settings: Value,
    pub metadata: Value,
    pub dependencies: Value,
    pub actions: Vec<Arc<ActionEndpoint>>,
    pub events: Vec<Arc<EventEndpoint>>,
}

struct EndpointList<T> {
    all: Vec<Arc<T>>,
    local: Vec<Arc<T>>,
    counter: AtomicUsize,
    /// A `$` name (`$node.list`): always served locally when this node has it.
    internal: bool,
    /// Strategy of the action or event itself, in place of the broker's.
    strategy: Option<Strategy>,
    /// Some endpoint has a circuit breaker of its own: without one here or in the broker, every
    /// endpoint is usable and none needs a look.
    watched: bool,
    /// Makes requests read the shard key of `strategy`, while the list lives.
    _watch: Option<Watch>,
}

impl<T: Endpoint> EndpointList<T> {
    /// `local`: the list is made for an endpoint of this node.
    fn new(name: &str, strategy: Option<Strategy>, local: bool) -> Self {
        let watch = strategy.as_ref().and_then(|s| s.watch(local));
        Self {
            all: Vec::new(),
            local: Vec::new(),
            counter: AtomicUsize::new(0),
            internal: name.starts_with('$'),
            strategy,
            watched: false,
            _watch: watch,
        }
    }

    /// What a list has keeps over a change: its round-robin position and, as Moleculer, the
    /// strategy it was made with, whichever service now comes first.
    fn keep(&mut self, old: &Self) {
        if self.strategy != old.strategy {
            let local = !self.local.is_empty();
            self._watch = old.strategy.as_ref().and_then(|s| s.watch(local));
            self.strategy = old.strategy.clone();
        }
        self.counter
            .store(old.counter.load(Ordering::Relaxed), Ordering::Relaxed);
    }

    fn push(&mut self, ep: Arc<T>, local: bool) {
        self.watched |= ep.has_breaker();
        if local {
            self.local.push(ep.clone());
        }
        self.all.push(ep);
    }

    /// `global` is the broker's strategy, used unless the list has one of its own.
    fn pick<'a>(&self, list: &'a [Arc<T>], global: &Strategy, hint: &Hint) -> Option<&'a Arc<T>> {
        match list.len() {
            0 | 1 => list.first(),
            n => {
                let (strategy, own) = match &self.strategy {
                    Some(own) => (own, false),
                    None => (global, true),
                };
                let node = |i: usize| list[i].node_id();
                list.get(strategy.select(n, node, &self.counter, hint, own))
            }
        }
    }

    /// Next usable endpoint, local first when preferred (Moleculer's `EndpointList.next`).
    fn next(
        &self,
        strategy: &Strategy,
        prefer_local: bool,
        hint: &Hint,
        usable: impl Fn(&T) -> bool,
    ) -> Option<Arc<T>> {
        if self.internal && !self.local.is_empty() {
            return self.select(&self.local, strategy, hint, &usable);
        }
        if prefer_local && !self.local.is_empty() {
            let local = self.select(&self.local, strategy, hint, &usable);
            if local.is_some() {
                return local;
            }
        }
        self.select(&self.all, strategy, hint, &usable)
    }

    /// Balances between the usable endpoints of `list`; copies them only when some are not.
    fn select(
        &self,
        list: &[Arc<T>],
        strategy: &Strategy,
        hint: &Hint,
        usable: &impl Fn(&T) -> bool,
    ) -> Option<Arc<T>> {
        if list.iter().all(|ep| usable(ep)) {
            return self.pick(list, strategy, hint).cloned();
        }
        let rest: Vec<_> = list.iter().filter(|ep| usable(ep)).cloned().collect();
        self.pick(&rest, strategy, hint).cloned()
    }
}

struct EventList {
    name: Arc<str>,
    group: Arc<str>,
    endpoints: EndpointList<EventEndpoint>,
}

/// Immutable lookup tables, swapped as a whole on every change.
#[derive(Default)]
struct Catalog {
    /// Set when some list has a latency strategy of its own.
    latency: Option<LatencyOptions>,
    actions: NameMap<Arc<str>, EndpointList<ActionEndpoint>>,
    events: Vec<EventList>,
    /// Positions in `events` of the lists named without `*` or `?`, by name: such a name
    /// matches only itself.
    exact: NameMap<Arc<str>, Vec<usize>>,
    /// Positions in `events` of the lists named with a wildcard, each tested on its own.
    wild: Vec<usize>,
}

impl Catalog {
    /// The event lists that match `name`, in the order of `events`.
    fn matching<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a EventList> {
        let mut exact = self.exact.get(name).map_or(&[][..], Vec::as_slice).iter();
        let mut wild = self
            .wild
            .iter()
            .filter(move |&&at| matches(name, &self.events[at].name));
        let (mut next_exact, mut next_wild) = (exact.next(), wild.next());
        std::iter::from_fn(move || {
            let at = match (next_exact, next_wild) {
                (Some(e), Some(w)) if e < w => {
                    next_exact = exact.next();
                    e
                }
                (Some(e), None) => {
                    next_exact = exact.next();
                    e
                }
                (_, Some(w)) => {
                    next_wild = wild.next();
                    w
                }
                (None, None) => return None,
            };
            Some(&self.events[*at])
        })
    }
}

pub(crate) struct Registry {
    catalog: ArcSwap<Catalog>,
    services: Mutex<Vec<ServiceEntry>>,
    strategy: Strategy,
    prefer_local: bool,
}

impl Registry {
    pub fn new(strategy: Strategy, prefer_local: bool) -> Self {
        Self {
            catalog: ArcSwap::from_pointee(Catalog::default()),
            services: Mutex::new(Vec::new()),
            strategy,
            prefer_local,
        }
    }

    /// Ping settings when the broker, or an action or event of any node, balances by latency.
    pub fn latency(&self) -> Option<LatencyOptions> {
        match &self.strategy {
            Strategy::Latency(o) => Some(o.clone()),
            _ => self.catalog.load().latency.clone(),
        }
    }

    fn update(&self, change: impl FnOnce(&mut Vec<ServiceEntry>)) {
        let mut services = self.lock();
        change(&mut services);
        let mut catalog = build(&services);
        let old = self.catalog.load();
        // As Moleculer, an action keeps its (empty) list after its last endpoint leaves, so
        // calls fail with ServiceNotAvailableError rather than ServiceNotFoundError. Not more
        // than `MAX_EMPTY_LISTS` are kept, so names a peer announces and drops cannot pile up.
        let mut empty = 0;
        for (name, list) in &old.actions {
            match catalog.actions.get_mut(name) {
                Some(new) => new.keep(list),
                None if empty < MAX_EMPTY_LISTS => {
                    empty += 1;
                    let empty_list = EndpointList::new(name, list.strategy.clone(), false);
                    catalog.actions.insert(name.clone(), empty_list);
                }
                None => {}
            }
        }
        let old_lists: NameMap<_, _> = (old.events.iter())
            .map(|l| ((&*l.name, &*l.group), l))
            .collect();
        for new in &mut catalog.events {
            if let Some(old) = old_lists.get(&(&*new.name, &*new.group)) {
                new.endpoints.keep(&old.endpoints);
            }
        }
        catalog.latency = listed_latency(&catalog);
        self.catalog.store(Arc::new(catalog));
    }

    fn lock(&self) -> MutexGuard<'_, Vec<ServiceEntry>> {
        self.services.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn register(&self, entry: ServiceEntry) {
        self.update(|services| services.push(entry));
    }

    pub fn unregister(&self, node_id: &str, name: &str) {
        self.update(|s| s.retain(|s| !(&*s.node_id == node_id && &*s.name == name)));
    }

    /// Replaces every service of a remote node. Its actions keep their circuit breaker state,
    /// as Moleculer keeps it per endpoint name.
    pub fn replace_node(&self, node_id: &str, mut entries: Vec<ServiceEntry>) {
        self.update(|services| {
            let node = services.iter().filter(|s| &*s.node_id == node_id);
            let known: Vec<_> = node.flat_map(|s| &s.actions).cloned().collect();
            // The std map has a random seed: the names come from the node.
            let mut by_name = HashMap::new();
            for old in &known {
                by_name.entry(&*old.def.name).or_insert(old);
            }
            for ep in entries.iter_mut().flat_map(|s| &mut s.actions) {
                let old = by_name.get(&*ep.def.name);
                if let (Some(old), Some(new)) = (old, Arc::get_mut(ep)) {
                    new.circuit = old.circuit.clone();
                }
            }
            services.retain(|s| &*s.node_id != node_id);
            services.extend(entries);
        });
    }

    pub fn remove_node(&self, node_id: &str) {
        self.update(|services| services.retain(|s| &*s.node_id != node_id));
    }

    pub fn has_service(&self, name: &str) -> bool {
        self.lock().iter().any(|s| &*s.name == name)
    }

    /// Copy of the published services.
    pub fn services(&self) -> Vec<ServiceEntry> {
        self.lock().clone()
    }

    /// Next usable endpoint of an action, or the one on `node_id`. `breaker`: the broker has a
    /// circuit breaker, so any endpoint may be unusable; without one, only the endpoints that
    /// have a breaker of their own are looked at.
    pub fn action(
        &self,
        name: &str,
        node_id: Option<&str>,
        hint: &Hint,
        breaker: bool,
        usable: impl Fn(&ActionEndpoint) -> bool,
    ) -> Result<Arc<ActionEndpoint>> {
        let catalog = self.catalog.load();
        let list = catalog
            .actions
            .get(name)
            .ok_or_else(|| Error::service_not_found(name, node_id))?;
        let ep = match node_id {
            Some(node) => list
                .all
                .iter()
                .find(|ep| &*ep.node_id == node && usable(ep))
                .cloned(),
            None if breaker || list.watched => {
                list.next(&self.strategy, self.prefer_local, hint, usable)
            }
            None => list.next(&self.strategy, self.prefer_local, hint, |_| true),
        };
        ep.ok_or_else(|| match node_id {
            Some(node) => Error::service_not_found(name, Some(node)),
            None => Error::service_not_available(name, None),
        })
    }

    /// Runs `f` on the definition of an action, the local one first.
    pub fn with_action<R>(&self, name: &str, f: impl FnOnce(&ActionDef) -> R) -> Option<R> {
        let catalog = self.catalog.load();
        let list = catalog.actions.get(name)?;
        let ep = list.local.first().or_else(|| list.all.first())?;
        Some(f(&ep.def))
    }

    /// Next local endpoint of an action, for requests from other nodes.
    pub fn local_action(&self, name: &str, node_id: &str) -> Result<Arc<ActionEndpoint>> {
        let catalog = self.catalog.load();
        let list = catalog.actions.get(name);
        let ep = list.and_then(|l| l.pick(&l.local, &self.strategy, &Hint::none()));
        ep.cloned()
            .ok_or_else(|| Error::service_not_found(name, Some(node_id)))
    }

    /// Endpoints receiving an event: one per group, or all of them when broadcasting.
    pub fn events(
        &self,
        name: &str,
        groups: &[String],
        broadcast: bool,
        local_only: bool,
        hint: &Hint,
    ) -> EventTargets {
        let catalog = self.catalog.load();
        let mut out = EventTargets::None;
        let mut collect = |list: &EventList| {
            let eps = &list.endpoints;
            let all = if local_only { &eps.local } else { &eps.all };
            if broadcast {
                all.iter().for_each(|ep| out.push(ep.clone()));
            } else if let Some(ep) = if local_only {
                eps.pick(all, &self.strategy, hint).cloned()
            } else {
                eps.next(&self.strategy, self.prefer_local, hint, |_| true)
            } {
                out.push(ep);
            }
        };
        let wanted = |l: &EventList| groups.is_empty() || groups.iter().any(|g| **g == *l.group);
        if catalog.events.len() <= SCAN_LISTS {
            // A hash lookup costs more than testing a few names.
            let lists = catalog.events.iter();
            lists
                .filter(|l| matches(name, &l.name) && wanted(l))
                .for_each(&mut collect);
        } else {
            catalog
                .matching(name)
                .filter(|l| wanted(l))
                .for_each(collect);
        }
        out
    }
}

/// Up to this many event lists, an event is matched against each one's name.
const SCAN_LISTS: usize = 12;

/// Most actions kept with no endpoint left. Far above what a cluster that restarts nodes has.
const MAX_EMPTY_LISTS: usize = 10_000;

/// The endpoints an event goes to. The common case, one handler, needs no allocation.
pub(crate) enum EventTargets {
    None,
    One(Arc<EventEndpoint>),
    Many(Vec<Arc<EventEndpoint>>),
}

impl EventTargets {
    fn push(&mut self, ep: Arc<EventEndpoint>) {
        *self = match std::mem::replace(self, Self::None) {
            Self::None => Self::One(ep),
            Self::One(first) => Self::Many(vec![first, ep]),
            Self::Many(mut all) => {
                all.push(ep);
                Self::Many(all)
            }
        };
    }
}

impl std::ops::Deref for EventTargets {
    type Target = [Arc<EventEndpoint>];

    fn deref(&self) -> &Self::Target {
        match self {
            Self::None => &[],
            Self::One(ep) => std::slice::from_ref(ep),
            Self::Many(all) => all,
        }
    }
}

/// What pings need when an action or event has a latency strategy of its own: the shortest
/// interval and the most samples any of them asks for.
fn listed_latency(catalog: &Catalog) -> Option<LatencyOptions> {
    let actions = catalog.actions.values().map(|list| &list.strategy);
    let events = catalog.events.iter().map(|l| &l.endpoints.strategy);
    (actions.chain(events))
        .filter_map(|s| match s {
            Some(Strategy::Latency(o)) => Some(o.clone()),
            _ => None,
        })
        .reduce(|mut all, o| {
            all.ping_interval = all.ping_interval.min(o.ping_interval);
            all.collect_count = all.collect_count.max(o.collect_count);
            all
        })
}

fn build(services: &[ServiceEntry]) -> Catalog {
    let mut catalog = Catalog::default();
    // Where each event name and group went, so a rebuild does not search the lists per endpoint.
    let mut event_at: NameMap<(&str, &str), usize> = NameMap::default();
    for svc in services {
        for ep in &svc.actions {
            let list = match catalog.actions.get_mut(&*ep.def.name) {
                Some(list) => list,
                None => catalog
                    .actions
                    .entry(ep.def.name.clone())
                    .or_insert_with(|| {
                        EndpointList::new(&ep.def.name, ep.def.strategy.clone(), ep.local)
                    }),
            };
            list.push(ep.clone(), ep.local);
        }
        for ep in &svc.events {
            let local = ep.handler.is_some();
            let index = *event_at
                .entry((&ep.def.name, &ep.def.group))
                .or_insert_with(|| {
                    let at = catalog.events.len();
                    match ep.def.name.contains(['*', '?']) {
                        true => catalog.wild.push(at),
                        false => catalog
                            .exact
                            .entry(ep.def.name.clone())
                            .or_default()
                            .push(at),
                    }
                    catalog.events.push(EventList {
                        name: ep.def.name.clone(),
                        group: ep.def.group.clone(),
                        endpoints: EndpointList::new(&ep.def.name, ep.def.strategy.clone(), local),
                    });
                    at
                });
            catalog.events[index].endpoints.push(ep.clone(), local);
        }
    }
    catalog
}

// Ported from moleculerjs/moleculer src/registry/*.js

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, atomic::AtomicUsize},
};

use arc_swap::ArcSwap;
use serde_json::Value;

use crate::{
    ActionDef, ActionHandler, Error, EventDef, EventHandler, Result, Strategy, pattern::matches,
};

pub(crate) struct ActionEndpoint {
    pub node_id: Arc<str>,
    pub local: bool,
    pub def: ActionDef,
    /// Local handler, or the remote request sender; both wrapped by middlewares.
    pub handler: ActionHandler,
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
    pub actions: Vec<Arc<ActionEndpoint>>,
    pub events: Vec<Arc<EventEndpoint>>,
}

struct EndpointList<T> {
    all: Vec<Arc<T>>,
    local: Vec<Arc<T>>,
    counter: AtomicUsize,
}

impl<T> EndpointList<T> {
    fn new() -> Self {
        Self {
            all: Vec::new(),
            local: Vec::new(),
            counter: AtomicUsize::new(0),
        }
    }

    fn push(&mut self, ep: Arc<T>, local: bool) {
        if local {
            self.local.push(ep.clone());
        }
        self.all.push(ep);
    }

    fn pick<'a>(&self, list: &'a [Arc<T>], strategy: Strategy) -> Option<&'a Arc<T>> {
        match list.len() {
            0 | 1 => list.first(),
            n => list.get(strategy.select(n, &self.counter)),
        }
    }

    fn next(&self, strategy: Strategy, prefer_local: bool) -> Option<&Arc<T>> {
        let list = if prefer_local && !self.local.is_empty() {
            &self.local
        } else {
            &self.all
        };
        self.pick(list, strategy)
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
    actions: HashMap<Arc<str>, EndpointList<ActionEndpoint>>,
    events: Vec<EventList>,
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

    fn update(&self, change: impl FnOnce(&mut Vec<ServiceEntry>)) {
        let mut services = self.lock();
        change(&mut services);
        self.catalog.store(Arc::new(build(&services)));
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

    /// Replaces every service of a remote node.
    pub fn replace_node(&self, node_id: &str, entries: Vec<ServiceEntry>) {
        self.update(|services| {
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

    /// Next endpoint of an action, or the one on `node_id`.
    pub fn action(&self, name: &str, node_id: Option<&str>) -> Result<Arc<ActionEndpoint>> {
        let catalog = self.catalog.load();
        let list = catalog
            .actions
            .get(name)
            .ok_or_else(|| Error::service_not_found(name, node_id))?;
        let ep = match node_id {
            Some(node) => list.all.iter().find(|ep| &*ep.node_id == node),
            None => list.next(self.strategy, self.prefer_local),
        };
        ep.cloned().ok_or_else(|| match node_id {
            Some(node) => Error::service_not_found(name, Some(node)),
            None => Error::service_not_available(name, None),
        })
    }

    /// Next local endpoint of an action, for requests from other nodes.
    pub fn local_action(&self, name: &str, node_id: &str) -> Result<Arc<ActionEndpoint>> {
        let catalog = self.catalog.load();
        let list = catalog.actions.get(name);
        let ep = list.and_then(|l| l.pick(&l.local, self.strategy));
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
    ) -> Vec<Arc<EventEndpoint>> {
        let catalog = self.catalog.load();
        let mut out = Vec::new();
        let lists = catalog.events.iter().filter(|l| {
            matches(name, &l.name) && (groups.is_empty() || groups.iter().any(|g| **g == *l.group))
        });
        for list in lists {
            let eps = &list.endpoints;
            let all = if local_only { &eps.local } else { &eps.all };
            if broadcast {
                out.extend(all.iter().cloned());
            } else if let Some(ep) = if local_only {
                eps.pick(all, self.strategy)
            } else {
                eps.next(self.strategy, self.prefer_local)
            } {
                out.push(ep.clone());
            }
        }
        out
    }
}

fn build(services: &[ServiceEntry]) -> Catalog {
    let mut catalog = Catalog::default();
    for svc in services {
        for ep in &svc.actions {
            let list = catalog
                .actions
                .entry(ep.def.name.clone())
                .or_insert_with(EndpointList::new);
            list.push(ep.clone(), ep.local);
        }
        for ep in &svc.events {
            let pos = catalog
                .events
                .iter()
                .position(|l| l.name == ep.def.name && l.group == ep.def.group);
            let index = pos.unwrap_or_else(|| {
                catalog.events.push(EventList {
                    name: ep.def.name.clone(),
                    group: ep.def.group.clone(),
                    endpoints: EndpointList::new(),
                });
                catalog.events.len() - 1
            });
            catalog.events[index]
                .endpoints
                .push(ep.clone(), ep.handler.is_some());
        }
    }
    catalog
}

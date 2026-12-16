// Ported from moleculerjs/moleculer src/registry/*.js

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, atomic::AtomicUsize},
};

use arc_swap::ArcSwap;

use crate::{ActionDef, ActionHandler, Error, EventDef, EventHandler, Result, Strategy};

pub(crate) struct ActionEndpoint {
    pub node_id: Arc<str>,
    pub local: bool,
    pub def: ActionDef,
    pub handler: ActionHandler,
}

pub(crate) struct EventEndpoint {
    pub local: bool,
    pub def: EventDef,
    pub handler: EventHandler,
}

/// A service published by a node.
#[derive(Clone)]
pub(crate) struct ServiceEntry {
    pub name: Arc<str>,
    pub node_id: Arc<str>,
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

    fn next(&self, strategy: Strategy, prefer_local: bool) -> Option<&Arc<T>> {
        let list = if prefer_local && !self.local.is_empty() {
            &self.local
        } else {
            &self.all
        };
        match list.len() {
            0 | 1 => list.first(),
            n => list.get(strategy.select(n, &self.counter)),
        }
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

    pub fn register(&self, entry: ServiceEntry) {
        let mut services = self.services.lock().unwrap_or_else(|e| e.into_inner());
        services.push(entry);
        self.rebuild(&services);
    }

    pub fn unregister(&self, node_id: &str, name: &str) {
        let mut services = self.services.lock().unwrap_or_else(|e| e.into_inner());
        services.retain(|s| !(&*s.node_id == node_id && &*s.name == name));
        self.rebuild(&services);
    }

    fn rebuild(&self, services: &[ServiceEntry]) {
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
                let list = match pos {
                    Some(i) => &mut catalog.events[i],
                    None => {
                        catalog.events.push(EventList {
                            name: ep.def.name.clone(),
                            group: ep.def.group.clone(),
                            endpoints: EndpointList::new(),
                        });
                        catalog.events.last_mut().expect("just pushed")
                    }
                };
                list.endpoints.push(ep.clone(), ep.local);
            }
        }
        self.catalog.store(Arc::new(catalog));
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

    /// Endpoints receiving an event: one per group, or all of them when broadcasting.
    pub fn events(
        &self,
        name: &str,
        groups: &[String],
        broadcast: bool,
    ) -> Vec<Arc<EventEndpoint>> {
        let catalog = self.catalog.load();
        let mut out = Vec::new();
        let lists = catalog.events.iter().filter(|l| {
            matches(name, &l.name) && (groups.is_empty() || groups.iter().any(|g| **g == *l.group))
        });
        for list in lists {
            if broadcast {
                out.extend(list.endpoints.all.iter().cloned());
            } else if let Some(ep) = list.endpoints.next(self.strategy, self.prefer_local) {
                out.push(ep.clone());
            }
        }
        out
    }
}

/// Event name matching: `?` one char, `*` one segment, `**` anything.
fn matches(text: &str, pattern: &str) -> bool {
    if !pattern.contains(['*', '?']) {
        return text == pattern;
    }
    glob(text.as_bytes(), pattern.as_bytes())
}

fn glob(t: &[u8], p: &[u8]) -> bool {
    match p {
        [] => t.is_empty(),
        [b'*', b'*', rest @ ..] => (0..=t.len()).any(|i| glob(&t[i..], rest)),
        [b'*', rest @ ..] => {
            for i in 0..=t.len() {
                if glob(&t[i..], rest) {
                    return true;
                }
                if t.get(i) == Some(&b'.') {
                    break;
                }
            }
            false
        }
        [b'?', rest @ ..] => !t.is_empty() && glob(&t[1..], rest),
        [c, rest @ ..] => t.first() == Some(c) && glob(&t[1..], rest),
    }
}

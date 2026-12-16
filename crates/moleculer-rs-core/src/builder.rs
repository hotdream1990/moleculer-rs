// Ported from moleculerjs/moleculer src/service-broker.js (options and service creation)

use std::{sync::Arc, time::Duration};

use crate::{
    ActionDef, BrokerOptions, EventDef, Middleware, Service, ServiceBroker, Strategy,
    broker::{Inner, Prepared},
    middleware::Timeout,
    registry::{ActionEndpoint, EventEndpoint, Registry, ServiceEntry},
};

/// Builder of [`ServiceBroker`].
#[derive(Default)]
pub struct BrokerBuilder {
    options: BrokerOptions,
    services: Vec<Service>,
    middlewares: Vec<Arc<dyn Middleware>>,
}

impl BrokerBuilder {
    /// Sets the node ID.
    pub fn node_id(mut self, node_id: impl Into<String>) -> Self {
        self.options.node_id = node_id.into();
        self
    }

    /// Sets the namespace.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.options.namespace = namespace.into();
        self
    }

    /// Sets the default request timeout.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.options.request_timeout = Some(timeout);
        self
    }

    /// Limits the depth of nested calls.
    pub fn max_call_level(mut self, level: u32) -> Self {
        self.options.max_call_level = level;
        self
    }

    /// Whether to prefer endpoints on this node. Default: `true`.
    pub fn prefer_local(mut self, prefer: bool) -> Self {
        self.options.prefer_local = prefer;
        self
    }

    /// Sets the load balancing strategy.
    pub fn strategy(mut self, strategy: Strategy) -> Self {
        self.options.strategy = strategy;
        self
    }

    /// Adds a service, or a type made into one by `#[service]`.
    pub fn service(mut self, service: impl Into<Service>) -> Self {
        self.services.push(service.into());
        self
    }

    /// Adds a middleware.
    pub fn middleware(mut self, middleware: impl Middleware) -> Self {
        self.middlewares.push(Arc::new(middleware));
        self
    }

    /// Builds the broker. Middlewares wrap the handlers here, once.
    pub fn build(self) -> ServiceBroker {
        let mut middlewares = self.middlewares;
        middlewares.push(Arc::new(Timeout(self.options.request_timeout)));
        let node_id: Arc<str> = self.options.node_id.as_str().into();
        let services = self
            .services
            .into_iter()
            .map(|svc| prepare(svc, &node_id, &middlewares))
            .collect();
        let registry = Registry::new(self.options.strategy, self.options.prefer_local);
        ServiceBroker(Arc::new(Inner {
            options: self.options,
            node_id,
            registry,
            services,
        }))
    }
}

fn prepare(svc: Service, node_id: &Arc<str>, middlewares: &[Arc<dyn Middleware>]) -> Prepared {
    let name: Arc<str> = svc.full_name().into();
    let group: Arc<str> = svc.name.as_str().into();
    let actions = svc
        .actions
        .into_iter()
        .map(|action| {
            let def = ActionDef {
                name: format!("{name}.{}", action.name).into(),
                service: name.clone(),
                timeout: action.timeout,
            };
            let handler = middlewares
                .iter()
                .fold(action.handler, |h, mw| mw.local_action(h, &def));
            Arc::new(ActionEndpoint {
                node_id: node_id.clone(),
                local: true,
                def,
                handler,
            })
        })
        .collect();
    let events = svc
        .events
        .into_iter()
        .map(|event| {
            let def = EventDef {
                name: event.name.into(),
                group: event.group.map_or_else(|| group.clone(), Into::into),
                service: name.clone(),
            };
            let handler = middlewares
                .iter()
                .fold(event.handler, |h, mw| mw.local_event(h, &def));
            Arc::new(EventEndpoint {
                local: true,
                def,
                handler,
            })
        })
        .collect();
    Prepared {
        entry: ServiceEntry {
            name,
            node_id: node_id.clone(),
            actions,
            events,
        },
        started: svc.started,
        stopped: svc.stopped,
    }
}

// Ported from moleculerjs/moleculer src/service-broker.js

use std::{sync::Arc, time::Duration};

use futures_util::future::{join_all, try_join_all};

use crate::{
    BrokerBuilder, Hook, Result, Strategy,
    registry::{Registry, ServiceEntry},
};

/// Broker settings.
#[derive(Debug, Clone)]
pub struct BrokerOptions {
    /// Nodes only see nodes in the same namespace.
    pub namespace: String,
    /// Unique node ID. Defaults to `<hostname>-<pid>`.
    pub node_id: String,
    /// Default request timeout. `None` means no timeout.
    pub request_timeout: Option<Duration>,
    /// Max depth of nested calls. `0` means unlimited.
    pub max_call_level: u32,
    /// Prefer endpoints on this node.
    pub prefer_local: bool,
    /// Load balancing strategy.
    pub strategy: Strategy,
}

impl Default for BrokerOptions {
    fn default() -> Self {
        let host = gethostname::gethostname().to_string_lossy().to_lowercase();
        Self {
            namespace: String::new(),
            node_id: format!("{host}-{}", std::process::id()),
            request_timeout: None,
            max_call_level: 0,
            prefer_local: true,
            strategy: Strategy::default(),
        }
    }
}

/// A service ready to publish, with its lifecycle hooks.
pub(crate) struct Prepared {
    pub entry: ServiceEntry,
    pub started: Option<Hook>,
    pub stopped: Option<Hook>,
}

pub(crate) struct Inner {
    pub options: BrokerOptions,
    pub node_id: Arc<str>,
    pub registry: Registry,
    pub services: Vec<Prepared>,
}

/// Hosts services and routes calls and events. Cheap to clone.
#[derive(Clone)]
pub struct ServiceBroker(pub(crate) Arc<Inner>);

impl ServiceBroker {
    /// Starts building a broker.
    pub fn builder() -> BrokerBuilder {
        BrokerBuilder::default()
    }

    /// This node's ID.
    pub fn node_id(&self) -> &str {
        &self.0.node_id
    }

    /// Broker settings.
    pub fn options(&self) -> &BrokerOptions {
        &self.0.options
    }

    pub(crate) fn node_id_arc(&self) -> Arc<str> {
        self.0.node_id.clone()
    }

    pub(crate) fn registry(&self) -> &Registry {
        &self.0.registry
    }

    /// Runs the `started` hooks, then publishes the services.
    pub async fn start(&self) -> Result<()> {
        tracing::info!(node_id = self.node_id(), "starting broker");
        let hooks = self.0.services.iter().filter_map(|s| s.started.as_ref());
        try_join_all(hooks.map(|hook| hook(self.clone()))).await?;
        for svc in &self.0.services {
            self.0.registry.register(svc.entry.clone());
        }
        tracing::info!(services = self.0.services.len(), "broker started");
        Ok(())
    }

    /// Unpublishes the services, then runs the `stopped` hooks.
    pub async fn stop(&self) -> Result<()> {
        for svc in &self.0.services {
            self.0
                .registry
                .unregister(&svc.entry.node_id, &svc.entry.name);
        }
        let hooks = self.0.services.iter().filter_map(|s| s.stopped.as_ref());
        let results = join_all(hooks.map(|hook| hook(self.clone()))).await;
        tracing::info!("broker stopped");
        results.into_iter().collect()
    }

    /// Starts, waits for Ctrl+C or SIGTERM, then stops.
    pub async fn run(&self) -> Result<()> {
        self.start().await?;
        shutdown_signal().await;
        self.stop().await
    }
}

async fn shutdown_signal() {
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

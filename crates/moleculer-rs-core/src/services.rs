// Ported from moleculerjs/moleculer src/service-broker.js (createService, destroyService)

use std::sync::{Arc, MutexGuard};

use serde_json::json;

use crate::{Error, Result, Service, ServiceBroker, prepare::Prepared, prepare::prepare};

impl ServiceBroker {
    /// Adds a service at run time, as Moleculer's `createService`: it starts now if the
    /// broker runs, and other nodes learn about it from a new INFO.
    pub async fn add_service(&self, service: impl Into<Service>) -> Result<()> {
        let inner = &self.0;
        let user = inner.user_middlewares;
        let svc = Arc::new(prepare(
            service.into(),
            &inner.node_id,
            &inner.middlewares,
            user,
        ));
        self.services().push(svc.clone());
        if self.is_started() {
            self.start_service(&svc).await?;
            self.republish().await?;
        }
        Ok(())
    }

    /// Stops and removes a local service by its full name (e.g. `v2.math`), as Moleculer's
    /// `destroyService`: other nodes stop calling it, then its `stopped` hooks run.
    pub async fn remove_service(&self, name: &str) -> Result<()> {
        let svc = {
            let mut services = self.services();
            let at = services.iter().position(|s| &*s.entry.name == name);
            at.map(|at| services.remove(at))
        };
        let svc = svc.ok_or_else(|| Error::service_not_found(name, None))?;
        self.0
            .registry
            .unregister(&svc.entry.node_id, &svc.entry.name);
        if self.is_started() {
            self.republish().await?;
        }
        if let Err(err) = self.run_stopped(&svc).await {
            tracing::error!(service = %svc.entry.name, %err, "unable to stop the service");
            let payload = json!({
                "error": err.to_string(),
                "module": "broker",
                "type": "failedServiceDestruction",
            });
            self.emit_internal("$broker.error", payload).await;
        }
        let changed = json!({ "localService": true });
        self.emit_internal("$services.changed", changed).await;
        Ok(())
    }

    /// The local services, internal ones included.
    pub(crate) fn local_services(&self) -> Vec<Arc<Prepared>> {
        self.services().clone()
    }

    fn services(&self) -> MutexGuard<'_, Vec<Arc<Prepared>>> {
        self.0.services.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Sends the changed services to the other nodes, with the balanced queues they need.
    async fn republish(&self) -> Result<()> {
        let Some(transit) = self.transit() else {
            return Ok(());
        };
        if self.options().disable_balancer {
            transit
                .subscribe_balanced(&self.local_services_info())
                .await?;
        }
        transit.services_changed();
        self.send_info(None).await
    }
}

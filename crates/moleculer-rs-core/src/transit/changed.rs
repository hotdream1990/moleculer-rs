// Ported from moleculerjs/moleculer src/service-broker.js (servicesChanged, localServiceChanged)

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use super::Transit;
use crate::{Result, ServiceBroker};

impl ServiceBroker {
    /// Sends this node's services to the others now, after joining the balanced queues they
    /// need.
    pub(crate) async fn send_services(&self) -> Result<()> {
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

impl Transit {
    /// Sends the services once `wait` passes without another change, as Moleculer's debounced
    /// `localServiceChanged`: a burst of services makes one `INFO`.
    pub(crate) fn debounce_services(&self, broker: &ServiceBroker, wait: Duration) {
        let change = self.changes.fetch_add(1, Ordering::AcqRel) + 1;
        let weak = Arc::downgrade(&broker.0);
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let Some(inner) = weak.upgrade() else { return };
            let broker = ServiceBroker(inner);
            let latest = broker
                .transit()
                .is_some_and(|t| t.changes.load(Ordering::Acquire) == change);
            // A stopping node has sent its own, empty INFO.
            if latest
                && broker.is_started()
                && let Err(err) = broker.send_services().await
            {
                tracing::warn!(%err, "unable to send the changed services");
            }
        });
    }
}

// Ported from moleculerjs/moleculer src/transporters/base.js (balanced queues) and
// src/service-broker.js (emit without the balancer)

use std::collections::BTreeSet;

use super::{Transit, events::send_all};
use crate::{
    BalancedSubscription, Context, Result, ServiceBroker,
    packets::{PacketType, ServiceInfo},
};

impl Transit {
    /// `MOL.REQB.math.add`, or `MOL.EVENTB.<group>.<event>` for events.
    pub(super) fn balanced_topic(&self, kind: PacketType, name: &str) -> String {
        format!("{}.{}B.{name}", self.prefix, kind.as_str())
    }

    /// One queue per local action and per local event and group, as Moleculer's
    /// `makeBalancedSubscriptions`.
    pub(crate) async fn subscribe_balanced(&self, services: &[ServiceInfo]) -> Result<()> {
        let mut subscriptions = Vec::new();
        for service in services {
            for action in service.actions.keys() {
                subscriptions.push(BalancedSubscription {
                    topic: self.balanced_topic(PacketType::Request, action),
                    queue: action.clone(),
                    kind: PacketType::Request,
                });
            }
            for (event, info) in &service.events {
                let group = info["group"].as_str().unwrap_or(&service.name).to_owned();
                subscriptions.push(BalancedSubscription {
                    topic: self.balanced_topic(PacketType::Event, &format!("{group}.{event}")),
                    queue: group,
                    kind: PacketType::Event,
                });
            }
        }
        self.tx.subscribe_balanced(subscriptions).await
    }
}

impl ServiceBroker {
    /// Emits without the balancer: one packet per group to the group's queue. Local handlers
    /// get it through their own queues, as in Moleculer.
    pub(crate) async fn emit_balanced(
        &self,
        base: &Context,
        groups: BTreeSet<String>,
    ) -> Result<()> {
        let (Some(transit), Some(event)) = (self.transit(), &base.event) else {
            return Ok(());
        };
        let send = |group: String| {
            let topic =
                transit.balanced_topic(PacketType::Event, &format!("{group}.{}", event.name));
            let packet = self.event_packet(transit, base, Some(vec![group]), false);
            transit.send_on(topic, PacketType::Event, &packet)
        };
        send_all(groups.into_iter().map(send).collect()).await
    }
}

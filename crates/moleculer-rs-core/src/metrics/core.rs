// Ported from moleculerjs/moleculer src/middlewares/metrics.js (event, transit and transporter metrics)

use std::sync::Arc;

use super::{
    Metric, MetricKind, MetricOptions, MetricRegistry, Series, constants::*, handles::Cache,
};
use crate::{EventType, packets::PacketType};

/// Registers a metric; an empty `unit` means none.
pub(super) fn define(
    registry: &MetricRegistry,
    kind: MetricKind,
    name: &str,
    help: &str,
    unit: &str,
    labels: &[&str],
    rate: bool,
) -> Arc<Metric> {
    let mut opts = MetricOptions::new(name, kind)
        .description(help)
        .labels(labels);
    if !unit.is_empty() {
        opts = opts.unit(unit);
    }
    if kind == MetricKind::Histogram {
        opts = opts.default_buckets().default_quantiles();
    }
    registry.register(if rate { opts.rate() } else { opts })
}

const PACKET_TYPES: [PacketType; 9] = {
    use PacketType::*;
    [
        Event, Request, Response, Discover, Info, Disconnect, Heartbeat, Ping, Pong,
    ]
};

/// Handles of the metrics updated on hot paths, resolved once.
pub(crate) struct CoreMetrics {
    emitted: EventCount,
    broadcast: EventCount,
    broadcast_local: EventCount,
    pub transit: TransitMetrics,
    pub fault: crate::fault::FaultMetrics,
}

/// An event counter and the series of the event names seen so far.
struct EventCount {
    metric: Arc<Metric>,
    series: Cache<Arc<Series>>,
}

impl EventCount {
    fn new(metric: Arc<Metric>) -> Self {
        Self {
            metric,
            series: Cache::default(),
        }
    }

    fn count(&self, event: &str) {
        let find = || self.metric.series(&[("event", event)]);
        self.series.get(event, find, |series| series.add(1.0));
    }
}

pub(crate) struct TransitMetrics {
    published: Vec<Arc<Series>>,
    received: Vec<Arc<Series>>,
    pub requests_active: Arc<Series>,
    pub streams_active: Arc<Series>,
    pub ready: Arc<Series>,
    pub connected: Arc<Series>,
    pong_time: Arc<Metric>,
    pong_systime_diff: Arc<Metric>,
    orphan_responses: Arc<Series>,
    sent_packets: Arc<Series>,
    sent_bytes: Arc<Series>,
    received_packets: Arc<Series>,
    received_bytes: Arc<Series>,
}

impl CoreMetrics {
    pub fn new(r: &MetricRegistry) -> Self {
        use MetricKind::*;
        let event = |name, help| {
            let metric = define(r, Counter, name, help, "event", &["event", "groups"], true);
            EventCount::new(metric)
        };
        Self {
            emitted: event(EVENT_EMIT_TOTAL, "Number of emitted events"),
            broadcast: event(EVENT_BROADCAST_TOTAL, "Number of broadcast events"),
            broadcast_local: event(
                EVENT_BROADCASTLOCAL_TOTAL,
                "Number of local broadcast events",
            ),
            transit: TransitMetrics::new(r),
            fault: crate::fault::FaultMetrics::new(r),
        }
    }

    /// Counts an `emit`, `broadcast` or `broadcastLocal` call.
    pub fn count_event(&self, kind: EventType, event: &str) {
        match kind {
            EventType::Emit => &self.emitted,
            EventType::Broadcast => &self.broadcast,
            EventType::BroadcastLocal => &self.broadcast_local,
        }
        .count(event);
    }
}

impl TransitMetrics {
    fn new(r: &MetricRegistry) -> Self {
        use MetricKind::*;
        let packets = |name, help| {
            let metric = define(r, Counter, name, help, "packet", &["type"], true);
            let all = PACKET_TYPES.map(|t| metric.series(&[("type", t.as_str())]));
            all.to_vec()
        };
        let single =
            |kind, name, help, unit, rate| define(r, kind, name, help, unit, &[], rate).series(&[]);
        let ready = single(Gauge, TRANSIT_READY, "Transit is ready", "", false);
        let connected = single(Gauge, TRANSIT_CONNECTED, "Transit is connected", "", false);
        let target = |name, help| define(r, Gauge, name, help, "", &["targetNodeID"], false);
        Self {
            pong_time: target(TRANSIT_PONG_TIME, "Ping time"),
            pong_systime_diff: target(
                TRANSIT_PONG_SYSTIME_DIFF,
                "System time difference between nodes",
            ),
            orphan_responses: single(
                Counter,
                TRANSIT_ORPHAN_RESPONSE_TOTAL,
                "Number of orphan responses",
                "",
                false,
            ),
            published: packets(TRANSIT_PUBLISH_TOTAL, "Number of published packets"),
            received: packets(TRANSIT_RECEIVE_TOTAL, "Number of received packets"),
            requests_active: single(
                Gauge,
                TRANSIT_REQUESTS_ACTIVE,
                "Number of active requests",
                "request",
                false,
            ),
            streams_active: single(
                Gauge,
                TRANSIT_STREAMS_SEND_ACTIVE,
                "Number of active sent streams",
                "stream",
                false,
            ),
            ready,
            connected,
            sent_packets: single(
                Counter,
                TRANSPORTER_PACKETS_SENT_TOTAL,
                "Number of sent packets",
                "packet",
                true,
            ),
            sent_bytes: single(
                Counter,
                TRANSPORTER_PACKETS_SENT_BYTES,
                "Number of sent bytes",
                "byte",
                true,
            ),
            received_packets: single(
                Counter,
                TRANSPORTER_PACKETS_RECEIVED_TOTAL,
                "Number of received packets",
                "packet",
                true,
            ),
            received_bytes: single(
                Counter,
                TRANSPORTER_PACKETS_RECEIVED_BYTES,
                "Number of received bytes",
                "byte",
                true,
            ),
        }
    }

    /// A `PONG` of `node_id` arrived after `elapsed` ms, and its clock is `diff` ms off.
    pub fn pong(&self, node_id: &str, elapsed: f64, diff: f64) {
        let labels = [("targetNodeID", node_id)];
        self.pong_time.set(&labels, elapsed);
        self.pong_systime_diff.set(&labels, diff);
    }

    /// A response arrived that no request waited for.
    pub fn orphan_response(&self) {
        self.orphan_responses.add(1.0);
    }

    /// A packet of `bytes` leaves through the transporter.
    pub fn sent(&self, kind: PacketType, bytes: usize) {
        self.published[kind as usize].add(1.0);
        self.sent_packets.add(1.0);
        self.sent_bytes.add(bytes as f64);
    }

    /// A packet of `bytes` arrives from the transporter.
    pub fn received(&self, kind: PacketType, bytes: usize) {
        self.received[kind as usize].add(1.0);
        self.received_packets.add(1.0);
        self.received_bytes.add(bytes as f64);
    }
}

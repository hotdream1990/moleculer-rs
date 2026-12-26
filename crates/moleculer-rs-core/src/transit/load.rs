// Ported from moleculerjs/moleculer src/cpu-usage.js and src/strategies/latency.js

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::task::JoinHandle;

use super::{Transit, lock};
use crate::{
    ServiceBroker,
    packets::{PacketType, PingPacket},
};

const CPU_SAMPLE: Duration = Duration::from_millis(100);
/// How often to look for a latency strategy while nothing uses one.
const LATENCY_CHECK: Duration = Duration::from_secs(1);

/// CPU usage of this node and ping latency of other hosts.
#[derive(Default)]
pub(super) struct Load {
    /// Last CPU usage in percent, and its sequence.
    pub cpu: Mutex<(Option<f64>, u64)>,
    /// Recent latencies in ms, per host name.
    latency: Mutex<HashMap<String, VecDeque<f64>>>,
    /// Host name of this machine, shared with the other nodes on it.
    hostname: OnceLock<String>,
}

impl ServiceBroker {
    /// CPU usage of a node, or the latency of its host, for a balancing strategy. A strategy of
    /// one action or event asks too, so this does not depend on the broker's own strategy.
    pub(crate) fn node_load(&self, node_id: &str, latency: bool) -> Option<f64> {
        let transit = self.transit()?;
        if !latency {
            return match node_id == self.node_id() {
                true => lock(&transit.load.cpu).0,
                false => lock(&transit.nodes).get(node_id)?.cpu,
            };
        }
        let host = match node_id == self.node_id() {
            true => transit
                .load
                .hostname
                .get_or_init(|| gethostname::gethostname().to_string_lossy().into_owned())
                .clone(),
            false => lock(&transit.nodes).get(node_id)?.hostname.clone(),
        };
        let latency = lock(&transit.load.latency);
        let samples = latency.get(&host).filter(|s| !s.is_empty())?;
        Some(samples.iter().sum::<f64>() / samples.len() as f64)
    }

    /// Measures the CPU usage; a new value bumps its sequence.
    pub(super) async fn update_cpu(&self) {
        let Some(cpu) = cpu_usage().await else {
            return;
        };
        let Some(transit) = self.transit() else {
            return;
        };
        let mut local = lock(&transit.load.cpu);
        if local.0 != Some(cpu) {
            *local = (Some(cpu), local.1 + 1);
        }
    }

    /// Pings one random node of each host.
    async fn ping_hosts(&self) {
        let Some(transit) = self.transit() else {
            return;
        };
        let mut hosts: HashMap<String, Vec<Arc<str>>> = HashMap::new();
        for (id, node) in lock(&transit.nodes).iter().filter(|(_, n)| n.available) {
            hosts
                .entry(node.hostname.clone())
                .or_default()
                .push(id.clone());
        }
        for nodes in hosts.values() {
            let ping = PingPacket {
                ver: transit.ver.clone(),
                sender: self.node_id_arc(),
                id: self.uid(),
                time: now_ms(),
                arrived: None,
            };
            let node = &nodes[fastrand::usize(..nodes.len())];
            if let Err(err) = transit.publish(PacketType::Ping, Some(node), &ping).await {
                tracing::debug!(%err, "ping failed");
            }
        }
    }

    /// The first round of pings for the latency strategy. The timer's own first round runs
    /// at connect, before any node answered `DISCOVER`, so this one follows the wait.
    pub(super) async fn first_ping(&self) {
        if self.registry().latency().is_some() {
            self.ping_hosts().await;
        }
    }

    /// Records the round trip of a `PONG` for the latency strategy.
    pub(super) fn pong_received(&self, pong: &PingPacket) {
        let Some(opts) = self.registry().latency() else {
            return;
        };
        let Some(transit) = self.transit() else {
            return;
        };
        let Some(host) = lock(&transit.nodes)
            .get(&pong.sender)
            .map(|n| n.hostname.clone())
        else {
            return;
        };
        let mut latency = lock(&transit.load.latency);
        let samples = latency.entry(host).or_default();
        if samples.len() >= opts.collect_count.max(1) {
            samples.pop_front();
        }
        samples.push_back(now_ms().saturating_sub(pong.time) as f64);
    }
}

impl Transit {
    /// Drops the latency samples of a host with no available node left, as Moleculer, so a
    /// restarted one is measured anew.
    pub(super) fn forget_latency(&self, host: &str) {
        let in_use = lock(&self.nodes)
            .values()
            .any(|n| n.available && n.hostname == host);
        if !in_use {
            lock(&self.load.latency).remove(host);
        }
    }
}

/// CPU sampling when no heartbeat does it, and pings for the latency strategy.
pub(super) fn spawn_timers(broker: &ServiceBroker, sample_cpu: bool) -> Vec<JoinHandle<()>> {
    let mut tasks = Vec::new();
    let period = broker.options().heartbeat_interval;
    if sample_cpu && !period.is_zero() {
        tasks.push(every(
            broker,
            period,
            |b| async move { b.update_cpu().await },
        ));
    }
    tasks.push(spawn_pinger(broker));
    tasks
}

/// Pings the hosts while something balances by latency. An action or event with that strategy
/// can arrive at any time, from this node or from another.
fn spawn_pinger(broker: &ServiceBroker) -> JoinHandle<()> {
    let weak = Arc::downgrade(&broker.0);
    tokio::spawn(async move {
        while let Some(inner) = weak.upgrade() {
            let broker = ServiceBroker(inner);
            let wait = match broker.registry().latency() {
                Some(opts) => {
                    broker.ping_hosts().await;
                    opts.ping_interval.max(CPU_SAMPLE)
                }
                None => LATENCY_CHECK,
            };
            drop(broker);
            tokio::time::sleep(wait).await;
        }
    })
}

/// Runs `job` every `period` until the broker is dropped.
fn every<F, Fut>(broker: &ServiceBroker, period: Duration, job: F) -> JoinHandle<()>
where
    F: Fn(ServiceBroker) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let weak = Arc::downgrade(&broker.0);
    let mut timer = tokio::time::interval(period.max(CPU_SAMPLE));
    tokio::spawn(async move {
        loop {
            timer.tick().await;
            let Some(inner) = weak.upgrade() else { break };
            job(ServiceBroker(inner)).await;
        }
    })
}

pub(super) fn now_ms() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.unwrap_or_default().as_millis() as i64
}

/// Machine CPU usage in percent over a short sample, as Node's `os.cpus()` counts it.
async fn cpu_usage() -> Option<f64> {
    let (idle1, total1) = cpu_times()?;
    tokio::time::sleep(CPU_SAMPLE).await;
    let (idle2, total2) = cpu_times()?;
    let total = total2.saturating_sub(total1) as f64;
    let idle = idle2.saturating_sub(idle1) as f64;
    (total > 0.0).then(|| ((1.0 - idle / total) * 100.0).round())
}

/// Idle and total ticks: user + nice + system + idle + irq.
#[cfg(target_os = "linux")]
fn cpu_times() -> Option<(u64, u64)> {
    let stat = std::fs::read_to_string("/proc/stat").ok()?;
    let line = stat.lines().next()?.strip_prefix("cpu ")?;
    let ticks: Vec<u64> = line
        .split_whitespace()
        .filter_map(|t| t.parse().ok())
        .collect();
    let [user, nice, system, idle, _iowait, irq, ..] = ticks[..] else {
        return None;
    };
    Some((idle, user + nice + system + idle + irq))
}

/// Not measured on this platform; nodes then report no CPU usage.
#[cfg(not(target_os = "linux"))]
fn cpu_times() -> Option<(u64, u64)> {
    None
}

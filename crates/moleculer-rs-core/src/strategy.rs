// Ported from moleculerjs/moleculer src/strategies/*.js

use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use serde_json::Value;

use crate::{Meta, ServiceBroker};

/// Picks one endpoint when several can serve a request.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum Strategy {
    /// Takes endpoints in turn.
    #[default]
    RoundRobin,
    /// Takes a random endpoint.
    Random,
    /// Takes the node with the lowest CPU usage among a few random ones.
    CpuUsage(CpuUsageOptions),
    /// Takes the host with the lowest ping latency among a few random ones.
    Latency(LatencyOptions),
    /// Sends requests with the same key to the same node (consistent hashing).
    Shard(ShardOptions),
}

/// Settings of [`Strategy::CpuUsage`].
#[derive(Debug, Clone, PartialEq)]
pub struct CpuUsageOptions {
    /// Endpoints to compare. `0` compares all.
    pub sample_count: usize,
    /// A node below this CPU usage (percent) is taken at once.
    pub low_cpu_usage: f64,
}

impl Default for CpuUsageOptions {
    fn default() -> Self {
        Self {
            sample_count: 3,
            low_cpu_usage: 10.0,
        }
    }
}

/// Settings of [`Strategy::Latency`].
#[derive(Debug, Clone, PartialEq)]
pub struct LatencyOptions {
    /// Endpoints to compare. `0` compares all.
    pub sample_count: usize,
    /// A host below this latency is taken at once.
    pub low_latency: Duration,
    /// Pings averaged per host.
    pub collect_count: usize,
    /// How often to ping each host.
    pub ping_interval: Duration,
}

impl Default for LatencyOptions {
    fn default() -> Self {
        Self {
            sample_count: 5,
            low_latency: Duration::from_millis(10),
            collect_count: 5,
            ping_interval: Duration::from_secs(10),
        }
    }
}

/// Settings of [`Strategy::Shard`].
#[derive(Debug, Clone, PartialEq)]
pub struct ShardOptions {
    /// Param path of the key, e.g. `user.id`, or `#path` to read it from meta.
    pub key: String,
    /// Virtual nodes per node on the ring.
    pub vnodes: usize,
    /// Ring size. Default: 2^32.
    pub ring_size: Option<u64>,
}

impl Default for ShardOptions {
    fn default() -> Self {
        Self {
            key: String::new(),
            vnodes: 10,
            ring_size: None,
        }
    }
}

/// What a strategy may use besides the endpoints.
pub(crate) struct Hint<'a> {
    /// Shard key of the request.
    pub key: Option<String>,
    /// Source of node CPU usage and latency.
    pub broker: Option<&'a ServiceBroker>,
}

impl Hint<'_> {
    pub fn none() -> Hint<'static> {
        Hint {
            key: None,
            broker: None,
        }
    }

    /// CPU usage or latency of a node.
    fn load(&self, node_id: &str) -> Option<f64> {
        self.broker?.node_load(node_id)
    }
}

impl Strategy {
    /// Shard key of a request: the `key` path in params, or in meta with a `#` prefix.
    pub(crate) fn shard_key(&self, params: &Value, meta: &Meta) -> Option<String> {
        let Self::Shard(o) = self else {
            return None;
        };
        // No `shardKey`: Moleculer picks a random node.
        if o.key.is_empty() {
            return None;
        }
        let value = match o.key.strip_prefix('#') {
            Some(path) => {
                let (first, rest) = path.split_once('.').unwrap_or((path, ""));
                path_get(&meta.get(first)?, rest)?.clone()
            }
            None => path_get(params, &o.key)?.clone(),
        };
        // As JS `String(key)`.
        match value {
            Value::Null => None,
            Value::String(s) => Some(s),
            Value::Number(n) => Some(match n.as_f64() {
                Some(f) if !n.is_i64() && !n.is_u64() && f.fract() == 0.0 && f.abs() < 1e21 => {
                    format!("{f:.0}")
                }
                _ => n.to_string(),
            }),
            Value::Object(_) => Some("[object Object]".into()),
            other => Some(other.to_string()),
        }
    }

    /// Index of the endpoint to take among `len` (at least 2); `node` gives an endpoint's node ID.
    pub(crate) fn select<'a>(
        &self,
        len: usize,
        node: impl Fn(usize) -> &'a str,
        counter: &AtomicUsize,
        hint: &Hint,
    ) -> usize {
        match self {
            Self::RoundRobin => counter.fetch_add(1, Ordering::Relaxed) % len,
            Self::Random => fastrand::usize(..len),
            Self::CpuUsage(o) => lowest(len, &node, o.sample_count, o.low_cpu_usage, hint),
            Self::Latency(o) => {
                let low = o.low_latency.as_secs_f64() * 1000.0;
                lowest(len, &node, o.sample_count, low, hint)
            }
            Self::Shard(o) => hint
                .key
                .as_deref()
                .and_then(|key| o.pick(len, &node, key))
                .unwrap_or_else(|| fastrand::usize(..len)),
        }
    }
}

/// Value at a dotted path, like lodash `_.get`. An empty path is the value itself.
fn path_get<'v>(value: &'v Value, path: &str) -> Option<&'v Value> {
    path.split('.')
        .filter(|seg| !seg.is_empty())
        .try_fold(value, |v, seg| match v {
            Value::Array(items) => items.get(seg.parse::<usize>().ok()?),
            _ => v.get(seg),
        })
}

/// Samples endpoints and takes the first below `low`, else the lowest, else a random one.
fn lowest<'a>(
    len: usize,
    node: &impl Fn(usize) -> &'a str,
    sample_count: usize,
    low: f64,
    hint: &Hint,
) -> usize {
    let count = if sample_count == 0 || sample_count > len {
        len
    } else {
        sample_count
    };
    let mut best: Option<(usize, f64)> = None;
    for i in 0..count {
        let i = if count == len {
            i
        } else {
            fastrand::usize(..len)
        };
        let Some(value) = hint.load(node(i)) else {
            continue;
        };
        if value < low {
            return i;
        }
        if best.is_none_or(|(_, min)| value < min) {
            best = Some((i, value));
        }
    }
    best.map_or_else(|| fastrand::usize(..len), |(i, _)| i)
}

impl ShardOptions {
    /// Endpoint owning `key` on the hash ring of the sorted node IDs, as Moleculer builds it.
    fn pick<'a>(&self, len: usize, node: &impl Fn(usize) -> &'a str, key: &str) -> Option<usize> {
        let mut ids: Vec<&str> = (0..len).map(node).collect();
        ids.sort_unstable();
        let total = ids.len() * self.vnodes.max(1);
        let ring_size = self.ring_size.filter(|&size| size > 0);
        let digest = md5::compute(key);
        let hash = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]);
        let hash = ring_size.map_or(u64::from(hash), |size| u64::from(hash) % size) as f64;
        let size = ring_size.map_or(4_294_967_296.0, |size| size as f64);
        let slice = size / total as f64;
        // First ring slot whose upper bound reaches the hash; the last slot ends at the ring size.
        let (mut lo, mut hi) = (0, total - 1);
        while lo < hi {
            let mid = (lo + hi) / 2;
            if hash <= (slice * (mid + 1) as f64).floor() {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        let id = ids[lo % ids.len()];
        (0..len).find(|&i| node(i) == id)
    }
}

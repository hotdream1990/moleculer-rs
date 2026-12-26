// Ported from moleculerjs/moleculer src/strategies/*.js

use std::{
    collections::BTreeMap,
    fmt,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use serde_json::{Value, json};

use crate::{Meta, ServiceBroker};

/// Picks one endpoint when several can serve a request.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub enum Strategy {
    /// Takes endpoints in turn.
    #[default]
    RoundRobin,
    /// Takes a random endpoint.
    Random,
    /// Takes the node with the lowest CPU usage among a few random ones.
    ///
    /// A moleculer-rs node measures its CPU usage on Linux only. Elsewhere it reports none,
    /// so this strategy rarely picks it while other nodes report theirs.
    CpuUsage(CpuUsageOptions),
    /// Takes the host with the lowest ping latency among a few random ones.
    Latency(LatencyOptions),
    /// Sends requests with the same key to the same node (consistent hashing).
    Shard(ShardOptions),
    /// A strategy of your own, as one added with `Strategies.register` in Moleculer.
    Custom(CustomStrategy),
}

/// Settings of [`Strategy::Custom`]: a name, published with the actions that use it, and a
/// function that takes the node IDs of the endpoints and returns the index of the one to use.
#[derive(Clone)]
pub struct CustomStrategy {
    name: Arc<str>,
    select: Selector,
}

/// Picks an endpoint from the node IDs of the candidates.
type Selector = Arc<dyn Fn(&[&str]) -> usize + Send + Sync>;

impl fmt::Debug for CustomStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CustomStrategy")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl PartialEq for CustomStrategy {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && Arc::ptr_eq(&self.select, &other.select)
    }
}

/// Settings of [`Strategy::CpuUsage`].
///
/// `#[non_exhaustive]`: build it with `CpuUsageOptions::default()` and the setters, or assign a
/// public field on a value. A struct literal, or `..Default::default()`, does not compile
/// outside this crate.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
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

impl CpuUsageOptions {
    /// Sets the endpoints to compare; `0` compares all. Default: 3.
    pub fn sample_count(mut self, sample_count: usize) -> Self {
        self.sample_count = sample_count;
        self
    }

    /// Sets the CPU usage (percent) below which a node is taken at once. Default: 10.
    pub fn low_cpu_usage(mut self, low_cpu_usage: f64) -> Self {
        self.low_cpu_usage = low_cpu_usage;
        self
    }
}

/// Settings of [`Strategy::Latency`].
///
/// `#[non_exhaustive]`: build it with `LatencyOptions::default()` and the setters, or assign a
/// public field on a value. A struct literal, or `..Default::default()`, does not compile
/// outside this crate.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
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

impl LatencyOptions {
    /// Sets the endpoints to compare; `0` compares all. Default: 5.
    pub fn sample_count(mut self, sample_count: usize) -> Self {
        self.sample_count = sample_count;
        self
    }

    /// Sets the latency below which a host is taken at once. Default: 10 ms.
    pub fn low_latency(mut self, low_latency: Duration) -> Self {
        self.low_latency = low_latency;
        self
    }

    /// Sets the pings averaged per host. Default: 5.
    pub fn collect_count(mut self, collect_count: usize) -> Self {
        self.collect_count = collect_count;
        self
    }

    /// Sets how often to ping each host. Default: 10 s.
    pub fn ping_interval(mut self, ping_interval: Duration) -> Self {
        self.ping_interval = ping_interval;
        self
    }
}

/// Settings of [`Strategy::Shard`].
///
/// `#[non_exhaustive]`: build it with `ShardOptions::default()` and the setters, or assign a
/// public field on a value. A struct literal, or `..Default::default()`, does not compile
/// outside this crate.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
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

impl ShardOptions {
    /// Sets the param path of the key, e.g. `user.id`, or `#path` to read it from meta.
    /// Default: empty.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = key.into();
        self
    }

    /// Sets the virtual nodes per node on the ring. Default: 10.
    pub fn vnodes(mut self, vnodes: usize) -> Self {
        self.vnodes = vnodes;
        self
    }

    /// Sets the ring size. Default: 2^32.
    pub fn ring_size(mut self, ring_size: u64) -> Self {
        self.ring_size = Some(ring_size);
        self
    }
}

/// Key specs (`user.id`, `#path`) of the shard strategies set on single actions or events, with
/// the number of endpoint lists that use each. Every request reads these keys besides the
/// global strategy's, as it cannot know which action it will pick; with none registered, which
/// is the usual case, that is one flag check.
static LISTED_SPECS: Mutex<BTreeMap<Arc<str>, usize>> = Mutex::new(BTreeMap::new());
static LISTED_USED: AtomicBool = AtomicBool::new(false);
static SKIP_LOGGED: AtomicBool = AtomicBool::new(false);

/// Most specs that endpoints of other nodes may add, so a peer cannot make every request read
/// a key per action it announces. The specs of this node's own services are not held to it.
const MAX_REMOTE_SPECS: usize = 256;
/// Longest spec taken.
const MAX_SPEC_LEN: usize = 512;

fn lock_specs() -> MutexGuard<'static, BTreeMap<Arc<str>, usize>> {
    LISTED_SPECS.lock().unwrap_or_else(|e| e.into_inner())
}

/// Keeps a key spec registered while the endpoint list that uses it lives.
pub(crate) struct Watch(Arc<str>);

impl Drop for Watch {
    fn drop(&mut self) {
        let mut specs = lock_specs();
        if let Some(count) = specs.get_mut(&self.0) {
            *count -= 1;
            if *count == 0 {
                specs.remove(&self.0);
            }
        }
        LISTED_USED.store(!specs.is_empty(), Ordering::Relaxed);
    }
}

/// Shard keys of one request: the global strategy's, and those of the per-list strategies.
#[derive(Default)]
pub(crate) struct Keys {
    global: Option<String>,
    listed: Vec<(Arc<str>, String)>,
}

impl Keys {
    /// The key a list reads: the global one for lists on the global strategy.
    fn get(&self, spec: &str, global: bool) -> Option<&str> {
        match global {
            true => self.global.as_deref(),
            false => {
                let found = self.listed.iter().find(|(s, _)| **s == *spec);
                found.map(|(_, key)| key.as_str())
            }
        }
    }
}

/// What a strategy may use besides the endpoints.
pub(crate) struct Hint<'a> {
    /// Shard keys of the request.
    pub key: Keys,
    /// Source of node CPU usage and latency.
    pub broker: Option<&'a ServiceBroker>,
}

impl Hint<'_> {
    pub fn none() -> Hint<'static> {
        Hint {
            key: Keys::default(),
            broker: None,
        }
    }

    /// CPU usage, or the latency of the node's host when `latency`.
    fn load(&self, node_id: &str, latency: bool) -> Option<f64> {
        self.broker?.node_load(node_id, latency)
    }
}

impl Strategy {
    /// Shard keys of a request: the global strategy's `key` path in params (or in meta with a
    /// `#` prefix), and those of the strategies set on single actions and events.
    #[inline]
    pub(crate) fn shard_key(&self, params: &Value, meta: &Meta) -> Keys {
        let global = match self {
            Self::Shard(o) => key_at(&o.key, params, meta),
            _ => None,
        };
        let listed = match LISTED_USED.load(Ordering::Relaxed) {
            true => listed_keys(params, meta),
            false => Vec::new(),
        };
        Keys { global, listed }
    }

    /// Makes requests read the shard key of a strategy that serves one action or event only,
    /// until the returned guard drops. `local`: the list belongs to this node, whose specs are
    /// not held to the cap.
    pub(crate) fn watch(&self, local: bool) -> Option<Watch> {
        let Self::Shard(o) = self else {
            return None;
        };
        if o.key.is_empty() {
            return None;
        }
        let spec: Arc<str> = o.key.as_str().into();
        let mut specs = lock_specs();
        if let Some(count) = specs.get_mut(&spec) {
            *count += 1;
        } else if spec.len() > MAX_SPEC_LEN || (!local && specs.len() >= MAX_REMOTE_SPECS) {
            drop(specs);
            if !SKIP_LOGGED.swap(true, Ordering::Relaxed) {
                tracing::warn!("a shard key is too long or there are too many: requests ignore it");
            }
            return None;
        } else {
            specs.insert(spec.clone(), 1);
        }
        LISTED_USED.store(true, Ordering::Relaxed);
        Some(Watch(spec))
    }

    /// Name as Moleculer knows it, e.g. `Shard`.
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::RoundRobin => "RoundRobin",
            Self::Random => "Random",
            Self::CpuUsage(_) => "CpuUsage",
            Self::Latency(_) => "Latency",
            Self::Shard(_) => "Shard",
            Self::Custom(c) => &c.name,
        }
    }

    /// `strategyOptions` as Moleculer names them.
    pub(crate) fn options_info(&self) -> Option<Value> {
        match self {
            Self::CpuUsage(o) => Some(json!({
                "sampleCount": o.sample_count,
                "lowCpuUsage": o.low_cpu_usage,
            })),
            Self::Latency(o) => Some(json!({
                "sampleCount": o.sample_count,
                "lowLatency": o.low_latency.as_secs_f64() * 1000.0,
                "collectCount": o.collect_count,
                "pingInterval": o.ping_interval.as_secs_f64(),
            })),
            Self::Shard(o) => Some(json!({
                "shardKey": (!o.key.is_empty()).then_some(&o.key),
                "vnodes": o.vnodes,
                "ringSize": o.ring_size,
            })),
            _ => None,
        }
    }

    /// The strategy a remote action or event names (`strategy`, `strategyOptions`); `None`
    /// for a missing or unknown name, so the list keeps the global strategy.
    pub(crate) fn from_info(name: Option<&Value>, options: Option<&Value>) -> Option<Self> {
        let name = name?.as_str()?.to_lowercase();
        let opts = options.and_then(Value::as_object);
        let count = |key: &str, default: usize| {
            let n = opts.and_then(|o| o.get(key)).and_then(Value::as_u64);
            n.map_or(default, |n| n as usize)
        };
        let number = |key: &str| opts.and_then(|o| o.get(key)).and_then(Value::as_f64);
        let seconds = |ms: f64| Duration::try_from_secs_f64(ms).ok();
        Some(match name.as_str() {
            "roundrobin" => Self::RoundRobin,
            "random" => Self::Random,
            "cpuusage" => {
                let d = CpuUsageOptions::default();
                Self::CpuUsage(CpuUsageOptions {
                    sample_count: count("sampleCount", d.sample_count),
                    low_cpu_usage: number("lowCpuUsage").unwrap_or(d.low_cpu_usage),
                })
            }
            "latency" => {
                let d = LatencyOptions::default();
                Self::Latency(LatencyOptions {
                    sample_count: count("sampleCount", d.sample_count),
                    low_latency: number("lowLatency")
                        .and_then(|ms| seconds(ms / 1000.0))
                        .unwrap_or(d.low_latency),
                    collect_count: count("collectCount", d.collect_count),
                    ping_interval: number("pingInterval")
                        .and_then(seconds)
                        .unwrap_or(d.ping_interval),
                })
            }
            "shard" => {
                let d = ShardOptions::default();
                let key = opts.and_then(|o| o.get("shardKey")).and_then(Value::as_str);
                Self::Shard(ShardOptions {
                    key: key.unwrap_or_default().to_owned(),
                    vnodes: count("vnodes", d.vnodes),
                    ring_size: opts.and_then(|o| o.get("ringSize")).and_then(Value::as_u64),
                })
            }
            _ => return None,
        })
    }

    /// A strategy of your own. `name` is published with the actions that use it; `select` gets
    /// the node IDs of the endpoints to choose from (at least two) and returns an index.
    pub fn custom(
        name: impl Into<String>,
        select: impl Fn(&[&str]) -> usize + Send + Sync + 'static,
    ) -> Self {
        Self::Custom(CustomStrategy {
            name: name.into().into(),
            select: Arc::new(select),
        })
    }

    /// Index of the endpoint to take among `len` (at least 2); `node` gives an endpoint's node ID.
    /// `global`: the list uses the broker's strategy, not one of its own.
    pub(crate) fn select<'a>(
        &self,
        len: usize,
        node: impl Fn(usize) -> &'a str,
        counter: &AtomicUsize,
        hint: &Hint,
        global: bool,
    ) -> usize {
        match self {
            Self::RoundRobin => counter.fetch_add(1, Ordering::Relaxed) % len,
            Self::Random => fastrand::usize(..len),
            Self::CpuUsage(o) => lowest(len, &node, o.sample_count, o.low_cpu_usage, hint, false),
            Self::Latency(o) => {
                let low = o.low_latency.as_secs_f64() * 1000.0;
                lowest(len, &node, o.sample_count, low, hint, true)
            }
            Self::Shard(o) => hint
                .key
                .get(&o.key, global)
                .and_then(|key| o.pick(len, &node, key))
                .unwrap_or_else(|| fastrand::usize(..len)),
            Self::Custom(c) => {
                let ids: Vec<&str> = (0..len).map(&node).collect();
                (c.select)(&ids).min(len - 1)
            }
        }
    }
}

/// Keys of the requests for the shard strategies of single actions and events.
#[cold]
fn listed_keys(params: &Value, meta: &Meta) -> Vec<(Arc<str>, String)> {
    let key = |spec: &Arc<str>| Some((spec.clone(), key_at(spec, params, meta)?));
    lock_specs().keys().filter_map(key).collect()
}

/// Value at the key spec of a request, as JS `String(key)`; none for an empty spec.
fn key_at(spec: &str, params: &Value, meta: &Meta) -> Option<String> {
    // No `shardKey`: Moleculer picks a random node.
    if spec.is_empty() {
        return None;
    }
    let value = match spec.strip_prefix('#') {
        Some(path) => {
            let (first, rest) = path.split_at(path.find(['.', '[']).unwrap_or(path.len()));
            path_get(&meta.get(first)?, rest)?.clone()
        }
        None => path_get(params, spec)?.clone(),
    };
    (!value.is_null()).then(|| js_string(&value))
}

/// `String(value)` of JS: an array joins its items with commas, and `null` items are empty.
fn js_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        Value::Number(n) => match n.as_f64() {
            Some(f) if !n.is_i64() && !n.is_u64() && f.fract() == 0.0 && f.abs() < 1e21 => {
                format!("{f:.0}")
            }
            _ => n.to_string(),
        },
        Value::Object(_) => "[object Object]".into(),
        Value::Array(items) => items.iter().map(js_string).collect::<Vec<_>>().join(","),
        other => other.to_string(),
    }
}

/// Value at a path (`a.b`, `a[0].b`), like lodash `_.get`. An empty path is the value itself.
fn path_get<'v>(value: &'v Value, path: &str) -> Option<&'v Value> {
    path.split(['.', '[', ']'])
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
    latency: bool,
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
        let Some(value) = hint.load(node(i), latency) else {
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
        let total = ids.len().saturating_mul(self.vnodes.max(1));
        let ring_size = self.ring_size.filter(|&size| size > 0);
        let digest = md5::compute(key);
        let hash = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]);
        let hash = ring_size.map_or(u64::from(hash), |size| u64::from(hash) % size) as f64;
        let size = ring_size.map_or(4_294_967_296.0, |size| size as f64);
        let slice = size / total as f64;
        // First ring slot whose upper bound reaches the hash; the last slot ends at the ring size.
        let (mut lo, mut hi) = (0, total - 1);
        while lo < hi {
            // `vnodes` comes from the peer: `lo + hi` could overflow.
            let mid = lo + (hi - lo) / 2;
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

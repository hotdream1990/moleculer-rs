//! Broker options from environment variables, as moleculer-runner reads them.

use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    time::Duration,
};

use moleculer_rs_core::{
    BrokerBuilder, Bulkhead, CircuitBreaker, CpuUsageOptions, Error, LatencyOptions, MemoryCacher,
    MemoryLruCacher, Result, RetryPolicy, Serializer, ShardOptions, Strategy, Tracing,
};

use crate::transporter_from_url;

/// Reads broker options from the environment, as moleculer-runner does.
///
/// Every option has the name of its Moleculer option in upper case, nested names joined by
/// `_`: `NODEID`, `NAMESPACE`, `TRANSPORTER` (a URL or a type name, see
/// [`transporter_from_url`]), `SERIALIZER`, `REQUESTTIMEOUT`, `MAXCALLLEVEL`,
/// `HEARTBEATINTERVAL`, `CIRCUITBREAKER_ENABLED`, `RETRYPOLICY_ENABLED`, `BULKHEAD_ENABLED`,
/// `METRICS_ENABLED`, `TRACING_ENABLED`, `TRANSIT_MAXQUEUESIZE`, `REGISTRY_STRATEGY` and so
/// on; `STRATEGY`, `METRICS` and `TRACING` work too. Only options that moleculer-rs has are
/// read.
///
/// `SERVICES` is a comma separated list of patterns (`users,orders`, `api*`, `!reports`):
/// only the services added to the builder that match start, all of them when it is not set.
/// See [`BrokerBuilder::only_services`].
///
/// The `MOL_` form reaches any of them by its camel case path:
/// `MOL_CIRCUIT_BREAKER__HALF_OPEN_TIME` is `circuitBreaker.halfOpenTime`, and the case does
/// not matter. It wins over the plain name, and a `MOL_` variable that matches no option is
/// logged and ignored.
///
/// Empty variables are ignored. Booleans are `true`, `false`, `1` or `0`. Times are in the
/// units of Moleculer: milliseconds, except `heartbeatInterval`, `heartbeatTimeout`,
/// `circuitBreaker.windowTime`, `registry.strategyOptions.pingInterval` and
/// `registry.discoverer.cleanOfflineNodesTimeout`, which are seconds.
pub trait BrokerBuilderEnv: Sized {
    /// A builder with the options of the environment variables. A value that does not fit
    /// its option is an error that names the variable.
    fn from_env() -> Result<Self>;

    /// Applies the environment variables over the options already set, as the runner lets
    /// them overwrite its config file.
    fn with_env(self) -> Result<Self>;
}

impl BrokerBuilderEnv for BrokerBuilder {
    fn from_env() -> Result<Self> {
        Self::default().with_env()
    }

    fn with_env(self) -> Result<Self> {
        // `vars()` panics on a variable that is not UTF-8; such a variable is ignored here.
        let vars = std::env::vars_os().filter_map(|(name, value)| {
            Some((name.into_string().ok()?, value.into_string().ok()?))
        });
        apply(self, &mut Env::new(vars))
    }
}

/// Shorter names of options, plain or as `MOL_`: `METRICS=true` for `metrics.enabled`.
const ALIASES: [(&str, &str); 3] = [
    ("registry.strategy", "strategy"),
    ("metrics.enabled", "metrics"),
    ("tracing.enabled", "tracing"),
];

struct Env {
    vars: HashMap<String, String>,
    /// `MOL_` variables by lower case option path: (variable, value).
    mol: HashMap<String, (String, String)>,
    used: HashSet<String>,
}

impl Env {
    fn new(vars: impl IntoIterator<Item = (String, String)>) -> Self {
        let vars: HashMap<_, _> = vars.into_iter().filter(|(_, v)| !v.is_empty()).collect();
        let mol = vars
            .iter()
            .filter_map(|(name, value)| {
                let path = mol_path(name.strip_prefix("MOL_")?).to_lowercase();
                Some((path, (name.clone(), value.clone())))
            })
            .collect();
        Self {
            vars,
            mol,
            used: HashSet::new(),
        }
    }

    /// The variable of an option and its value.
    fn find(&mut self, path: &str) -> Option<(String, String)> {
        let alias = ALIASES.iter().find(|(p, _)| *p == path).map(|(_, a)| *a);
        let paths = [Some(path), alias];
        // `MOL_` paths are compared in lower case, so `MOL_NODEID` works as `MOL_NODE_ID`.
        for path in paths.into_iter().flatten().map(str::to_lowercase) {
            if let Some(hit) = self.mol.get(&path) {
                self.used.insert(path);
                return Some(hit.clone());
            }
        }
        for path in paths.into_iter().flatten() {
            let name = path.replace('.', "_").to_uppercase();
            if let Some(value) = self.vars.get(&name) {
                return Some((name, value.clone()));
            }
        }
        None
    }

    fn parse<T>(
        &mut self,
        path: &str,
        expected: &str,
        convert: impl FnOnce(&str) -> Option<T>,
    ) -> Result<Option<T>> {
        let Some((var, value)) = self.find(path) else {
            return Ok(None);
        };
        match convert(&value) {
            Some(parsed) => Ok(Some(parsed)),
            None => Err(invalid(&var, &value, expected)),
        }
    }

    fn text(&mut self, path: &str) -> Option<String> {
        self.find(path).map(|(_, value)| value)
    }

    fn flag(&mut self, path: &str) -> Result<Option<bool>> {
        self.parse(path, "true or false", |v| {
            match v.to_ascii_lowercase().as_str() {
                "true" | "1" => Some(true),
                "false" | "0" => Some(false),
                _ => None,
            }
        })
    }

    fn number<T: FromStr>(&mut self, path: &str) -> Result<Option<T>> {
        self.parse(path, "a number", |v| v.parse().ok())
    }

    fn ratio(&mut self, path: &str) -> Result<Option<f64>> {
        self.parse(path, "a number", |v| {
            v.parse().ok().filter(|n: &f64| n.is_finite())
        })
    }

    fn millis(&mut self, path: &str) -> Result<Option<Duration>> {
        self.parse(path, "a number of milliseconds", |v| duration(v, 0.001))
    }

    fn seconds(&mut self, path: &str) -> Result<Option<Duration>> {
        self.parse(path, "a number of seconds", |v| duration(v, 1.0))
    }

    /// Warns about `MOL_` variables that no option read.
    fn warn_unused(&self) {
        for (path, (var, _)) in &self.mol {
            if !self.used.contains(path) {
                tracing::warn!(variable = %var, option = %path, "unknown or unsupported option, ignored");
            }
        }
    }
}

/// `CIRCUIT_BREAKER__HALF_OPEN_TIME` is `circuitBreaker.halfOpenTime`.
fn mol_path(name: &str) -> String {
    let level = |level: &str| {
        let words = level.to_lowercase();
        let mut words = words.split('_');
        let mut out = words.next().unwrap_or_default().to_owned();
        for word in words.filter(|w| !w.is_empty()) {
            out.extend(word.chars().take(1).flat_map(char::to_uppercase));
            out.extend(word.chars().skip(1));
        }
        out
    };
    name.split("__").map(level).collect::<Vec<_>>().join(".")
}

fn duration(value: &str, unit: f64) -> Option<Duration> {
    let number: f64 = value.parse().ok()?;
    (number.is_finite() && number >= 0.0).then(|| Duration::from_secs_f64(number * unit))
}

fn invalid(var: &str, value: &str, expected: &str) -> Error {
    let message = format!("Invalid value '{value}' of {var}: expected {expected}.");
    Error::new(message, 500, "INVALID_CONFIG")
}

fn apply(builder: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    let builder = general(builder, env)?;
    let builder = timing(builder, env)?;
    let builder = fault_tolerance(builder, env)?;
    let builder = registry(builder, env)?;
    env.warn_unused();
    Ok(builder)
}

fn general(mut b: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    if let Some(id) = env.text("nodeID") {
        b = b.node_id(id);
    }
    if let Some(namespace) = env.text("namespace") {
        b = b.namespace(namespace);
    }
    if let Some(url) = env.text("transporter") {
        b = b.transporter(transporter_from_url(&url)?);
    }
    if let Some((var, name)) = env.find("serializer") {
        b = b.serializer(serializer(&var, &name)?);
    }
    if let Some((var, name)) = env.find("cacher") {
        b = match name.to_ascii_lowercase().as_str() {
            "memory" => b.cacher(MemoryCacher::new()),
            "memorylru" => b.cacher(MemoryLruCacher::default()),
            _ => return Err(invalid(&var, &name, "Memory or MemoryLRU")),
        };
    }
    if let Some(list) = env.text("services") {
        b = b.only_services(list.split(','));
    }
    if let Some(level) = env.number("maxCallLevel")? {
        b = b.max_call_level(level);
    }
    if let Some(on) = env.flag("disableBalancer")? {
        b = b.disable_balancer(on);
    }
    if let Some(on) = env.flag("internalServices")? {
        b = b.internal_services(on);
    }
    if let Some(on) = env.flag("skipProcessEventRegistration")? {
        b = b.skip_process_event_registration(on);
    }
    if let Some(on) = env.flag("validator")? {
        b = b.validator(on);
    }
    if let Some(on) = env.flag("metrics.enabled")? {
        b = b.metrics(on);
    }
    if env.flag("tracing.enabled")? == Some(true) {
        b = b.tracing(Tracing::default());
    }
    Ok(b)
}

fn serializer(var: &str, name: &str) -> Result<Serializer> {
    let normalized = name.to_ascii_lowercase();
    Ok(match normalized.as_str() {
        "json" => Serializer::Json,
        "jsonext" => Serializer::JsonExt,
        "msgpack" | "notepack" => msgpack(var)?,
        "cbor" => cbor(var)?,
        _ => {
            return Err(invalid(
                var,
                name,
                "JSON, JSONExt, MsgPack, Notepack or CBOR",
            ));
        }
    })
}

#[cfg(not(all(feature = "msgpack", feature = "cbor")))]
fn feature_off(var: &str, feature: &str) -> Error {
    let message = format!("The serializer of {var} needs the `{feature}` feature of moleculer-rs.");
    Error::new(message, 500, "INVALID_CONFIG")
}

#[cfg(feature = "msgpack")]
fn msgpack(_: &str) -> Result<Serializer> {
    Ok(Serializer::MsgPack)
}

#[cfg(not(feature = "msgpack"))]
fn msgpack(var: &str) -> Result<Serializer> {
    Err(feature_off(var, "msgpack"))
}

#[cfg(feature = "cbor")]
fn cbor(_: &str) -> Result<Serializer> {
    Ok(Serializer::Cbor)
}

#[cfg(not(feature = "cbor"))]
fn cbor(var: &str) -> Result<Serializer> {
    Err(feature_off(var, "cbor"))
}

fn timing(mut b: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    if let Some(time) = env.millis("requestTimeout")? {
        b = b.request_timeout(time);
    }
    if let Some(time) = env.seconds("heartbeatInterval")? {
        b = b.heartbeat_interval(time);
    }
    if let Some(time) = env.seconds("heartbeatTimeout")? {
        b = b.heartbeat_timeout(time);
    }
    if let Some(time) = env.millis("dependencyInterval")? {
        b = b.dependency_interval(time);
    }
    if let Some(time) = env.millis("dependencyTimeout")? {
        b = b.dependency_timeout(time);
    }
    if let Some(on) = env.flag("transit.disableReconnect")? {
        b = b.disable_reconnect(on);
    }
    if let Some(on) = env.flag("transit.disableVersionCheck")? {
        b = b.disable_version_check(on);
    }
    if let Some(size) = env.number("transit.maxQueueSize")? {
        b = b.max_queue_size(size);
    }
    if let Some(size) = env.number("transit.maxChunkSize")? {
        b = b.max_chunk_size(size);
    }
    Ok(b)
}

fn fault_tolerance(mut b: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    // Off unless enabled, as in Moleculer's defaults.
    let mut retry = RetryPolicy {
        enabled: false,
        ..RetryPolicy::default()
    };
    let mut set = false;
    if let Some(on) = env.flag("retryPolicy.enabled")? {
        (retry.enabled, set) = (on, true);
    }
    if let Some(retries) = env.number("retryPolicy.retries")? {
        (retry.retries, set) = (retries, true);
    }
    if let Some(delay) = env.millis("retryPolicy.delay")? {
        (retry.delay, set) = (delay, true);
    }
    if let Some(delay) = env.millis("retryPolicy.maxDelay")? {
        (retry.max_delay, set) = (delay, true);
    }
    if let Some(factor) = env.ratio("retryPolicy.factor")? {
        (retry.factor, set) = (factor, true);
    }
    if set {
        b = b.retry_policy(retry);
    }

    let mut breaker = CircuitBreaker {
        enabled: false,
        ..CircuitBreaker::default()
    };
    let mut set = false;
    if let Some(on) = env.flag("circuitBreaker.enabled")? {
        (breaker.enabled, set) = (on, true);
    }
    if let Some(threshold) = env.ratio("circuitBreaker.threshold")? {
        (breaker.threshold, set) = (threshold, true);
    }
    if let Some(time) = env.seconds("circuitBreaker.windowTime")? {
        (breaker.window_time, set) = (time, true);
    }
    if let Some(count) = env.number("circuitBreaker.minRequestCount")? {
        (breaker.min_request_count, set) = (count, true);
    }
    if let Some(time) = env.millis("circuitBreaker.halfOpenTime")? {
        (breaker.half_open_time, set) = (time, true);
    }
    if set {
        b = b.circuit_breaker(breaker);
    }

    let mut bulkhead = Bulkhead {
        enabled: false,
        ..Bulkhead::default()
    };
    let mut set = false;
    if let Some(on) = env.flag("bulkhead.enabled")? {
        (bulkhead.enabled, set) = (on, true);
    }
    if let Some(count) = env.number("bulkhead.concurrency")? {
        (bulkhead.concurrency, set) = (count, true);
    }
    if let Some(size) = env.number("bulkhead.maxQueueSize")? {
        (bulkhead.max_queue_size, set) = (size, true);
    }
    if set {
        b = b.bulkhead(bulkhead);
    }

    let shutdown = env.millis("tracking.shutdownTimeout")?;
    if env.flag("tracking.enabled")? == Some(true) {
        b = b.tracking(shutdown.unwrap_or(Duration::from_secs(5)));
    }
    Ok(b)
}

fn registry(mut b: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    if let Some(strategy) = strategy(env)? {
        b = b.strategy(strategy);
    }
    if let Some(on) = env.flag("registry.preferLocal")? {
        b = b.prefer_local(on);
    }
    if let Some(time) = env.millis("registry.stopDelay")? {
        b = b.stop_delay(time);
    }
    if let Some(on) = env.flag("registry.discoverer.disableHeartbeatChecks")? {
        b = b.disable_heartbeat_checks(on);
    }
    if let Some(on) = env.flag("registry.discoverer.disableOfflineNodeRemoving")? {
        b = b.disable_offline_node_removing(on);
    }
    if let Some(time) = env.seconds("registry.discoverer.cleanOfflineNodesTimeout")? {
        b = b.clean_offline_nodes_timeout(time);
    }
    Ok(b)
}

/// `registry.strategy` with its `registry.strategyOptions`.
fn strategy(env: &mut Env) -> Result<Option<Strategy>> {
    let sample_count = env.number("registry.strategyOptions.sampleCount")?;
    let low_cpu = env.ratio("registry.strategyOptions.lowCpuUsage")?;
    let low_latency = env.millis("registry.strategyOptions.lowLatency")?;
    let collect_count = env.number("registry.strategyOptions.collectCount")?;
    let ping_interval = env.seconds("registry.strategyOptions.pingInterval")?;
    let shard_key = env.text("registry.strategyOptions.shardKey");
    let vnodes = env.number("registry.strategyOptions.vnodes")?;
    let ring_size = env.number("registry.strategyOptions.ringSize")?;
    let Some((var, name)) = env.find("registry.strategy") else {
        return Ok(None);
    };
    let normalized = name.to_ascii_lowercase();
    Ok(Some(match normalized.as_str() {
        "roundrobin" => Strategy::RoundRobin,
        "random" => Strategy::Random,
        "cpuusage" => {
            let o = CpuUsageOptions::default();
            Strategy::CpuUsage(CpuUsageOptions {
                sample_count: sample_count.unwrap_or(o.sample_count),
                low_cpu_usage: low_cpu.unwrap_or(o.low_cpu_usage),
            })
        }
        "latency" => {
            let o = LatencyOptions::default();
            Strategy::Latency(LatencyOptions {
                sample_count: sample_count.unwrap_or(o.sample_count),
                low_latency: low_latency.unwrap_or(o.low_latency),
                collect_count: collect_count.unwrap_or(o.collect_count),
                ping_interval: ping_interval.unwrap_or(o.ping_interval),
            })
        }
        "shard" => {
            let o = ShardOptions::default();
            Strategy::Shard(ShardOptions {
                key: shard_key.unwrap_or(o.key),
                vnodes: vnodes.unwrap_or(o.vnodes),
                ring_size: ring_size.or(o.ring_size),
            })
        }
        _ => {
            return Err(invalid(
                &var,
                &name,
                "RoundRobin, Random, CpuUsage, Latency or Shard",
            ));
        }
    }))
}

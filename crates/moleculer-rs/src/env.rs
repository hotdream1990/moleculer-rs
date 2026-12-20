//! Broker options from environment variables, as moleculer-runner reads them.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    str::FromStr,
    time::{Duration, Instant},
};

use moleculer_rs_core::{
    BrokerBuilder, Bulkhead, CircuitBreaker, CpuUsageOptions, Error, LatencyOptions, MemoryCacher,
    MemoryLruCacher, ProtocolVersion, Result, RetryPolicy, Serializer, ShardOptions, Strategy,
    Tracing,
    serde_json::{self, Value},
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
/// The cacher is `CACHER=Memory`, `MemoryLRU`, `Redis` or a URL such as `redis://host:6379`
/// (`Redis` needs the `redis-cacher` feature), with `CACHER_OPTIONS_TTL` (seconds),
/// `CACHER_OPTIONS_MAXPARAMSLENGTH`, `CACHER_OPTIONS_MAX` (entries of `MemoryLRU`),
/// `CACHER_OPTIONS_PREFIX` and `CACHER_OPTIONS_PINGINTERVAL` (Redis).
///
/// `MOLECULER_CONFIG` names a JSON file with the same options, as `moleculer.config.json` of
/// the runner: `{ "nodeID": "api-1", "transporter": "nats://nats:4222", "circuitBreaker":
/// { "enabled": true } }`. The names are the Moleculer ones; `transporter` and `cacher` may be
/// the object form too (`{ "type": "Redis", "options": { "redis": "redis://host:6379" } }`).
/// Environment variables win over the file. Keys that moleculer-rs has no option for are
/// logged and ignored.
///
/// Empty variables are ignored. Booleans are `true`, `false`, `1` or `0`. Times are in the
/// units of Moleculer: milliseconds, except `heartbeatInterval`, `heartbeatTimeout`,
/// `circuitBreaker.windowTime`, `registry.strategyOptions.pingInterval`,
/// `registry.discoverer.cleanOfflineNodesTimeout` and `cacher.options.ttl`, which are seconds.
///
/// The trait is sealed: only [`BrokerBuilder`] implements it, so methods may be added.
pub trait BrokerBuilderEnv: Sized + sealed::Sealed {
    /// A builder with the options of the environment variables, and of the file that
    /// `MOLECULER_CONFIG` names. A value that does not fit its option is an error that names
    /// the variable or the key; the message masks the credentials of a URL and the value of a
    /// password, token or key.
    fn from_env() -> Result<Self>;

    /// Applies the environment variables over the options already set, as the runner lets
    /// them overwrite its config file.
    fn with_env(self) -> Result<Self>;

    /// Applies the JSON file at `path`, then the environment variables over it, over the
    /// options already set. `MOLECULER_CONFIG` is not read.
    fn with_config_file(self, path: impl AsRef<Path>) -> Result<Self>;
}

mod sealed {
    pub trait Sealed {}

    impl Sealed for super::BrokerBuilder {}
}

impl BrokerBuilderEnv for BrokerBuilder {
    fn from_env() -> Result<Self> {
        Self::default().with_env()
    }

    fn with_env(self) -> Result<Self> {
        let mut env = Env::from_process();
        if let Some(path) = env.vars.get(CONFIG_VAR).cloned() {
            env.read_file(Path::new(&path))?;
        }
        apply(self, &mut env)
    }

    fn with_config_file(self, path: impl AsRef<Path>) -> Result<Self> {
        let mut env = Env::from_process();
        env.read_file(path.as_ref())?;
        apply(self, &mut env)
    }
}

const CONFIG_VAR: &str = "MOLECULER_CONFIG";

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
    /// Entries of the config file by lower case option path: (name in the file, value).
    file: HashMap<String, (String, String)>,
    /// Lower case paths that an option has read, from `MOL_` variables or the file.
    used: HashSet<String>,
}

impl Env {
    fn from_process() -> Self {
        // `vars()` panics on a variable that is not UTF-8; such a variable is ignored here.
        Self::new(std::env::vars_os().filter_map(|(name, value)| {
            Some((name.into_string().ok()?, value.into_string().ok()?))
        }))
    }

    /// Takes the options of a JSON file; the variables still win over them.
    fn read_file(&mut self, path: &Path) -> Result<()> {
        let shown = path.display();
        let fail = |what: &dyn std::fmt::Display| {
            let message = format!("Config file {shown}: {what}");
            Error::new(message, 500, "INVALID_CONFIG")
        };
        let text = std::fs::read_to_string(path).map_err(|e| fail(&e))?;
        let json: Value = serde_json::from_str(&text).map_err(|e| fail(&e))?;
        if !json.is_object() {
            return Err(fail(&"expected a JSON object"));
        }
        flatten(&json, "", &shown.to_string(), &mut self.file);
        Ok(())
    }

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
            file: HashMap::new(),
            used: HashSet::new(),
        }
    }

    /// The variable or file key of an option and its value: a `MOL_` variable, else the plain
    /// variable, else the file.
    fn find(&mut self, path: &str) -> Option<(String, String)> {
        let alias = ALIASES.iter().find(|(p, _)| *p == path).map(|(_, a)| *a);
        let paths = [Some(path), alias];
        // `MOL_` and file paths are compared in lower case, so `MOL_NODEID` works as
        // `MOL_NODE_ID`.
        let lower: Vec<String> = paths.into_iter().flatten().map(str::to_lowercase).collect();
        // The file entry counts as read even when a variable wins over it.
        let in_file = lower.iter().find(|p| self.file.contains_key(*p)).cloned();
        self.used.extend(in_file.clone());
        for path in &lower {
            if let Some(hit) = self.mol.get(path) {
                self.used.insert(path.clone());
                return Some(hit.clone());
            }
        }
        for path in paths.into_iter().flatten() {
            let name = path.replace('.', "_").to_uppercase();
            if let Some(value) = self.vars.get(&name) {
                return Some((name, value.clone()));
            }
        }
        in_file.and_then(|path| self.file.get(&path).cloned())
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

    /// Warns about `MOL_` variables and file keys that no option read.
    fn warn_unused(&self) {
        for (path, (var, _)) in &self.mol {
            if !self.used.contains(path) {
                tracing::warn!(variable = %var, option = %path, "unknown or unsupported option, ignored");
            }
        }
        for (path, (key, _)) in &self.file {
            if !self.used.contains(path) {
                tracing::warn!(key = %key, "unknown or unsupported option, ignored");
            }
        }
    }
}

/// Puts every scalar of `json` in `out` under its lower case dotted path, with its value as
/// text and its name in the file (`circuitBreaker.enabled in moleculer.config.json`) for
/// messages. A list of scalars becomes one comma separated text; `null` is skipped.
fn flatten(json: &Value, path: &str, file: &str, out: &mut HashMap<String, (String, String)>) {
    let text = match json {
        Value::Object(map) => {
            for (key, value) in map {
                let path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                flatten(value, &path, file, out);
            }
            return;
        }
        Value::Array(items) => {
            let texts: Vec<_> = items.iter().filter_map(scalar_text).collect();
            texts.join(",")
        }
        scalar => scalar_text(scalar).unwrap_or_default(),
    };
    if !text.is_empty() {
        out.insert(path.to_lowercase(), (format!("{path} in {file}"), text));
    }
}

fn scalar_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Bool(_) | Value::Number(_) => Some(value.to_string()),
        _ => None,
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
    // Negative, NaN and out of range numbers fail here, and so does a time that the clock
    // cannot add to now, which would panic wherever a deadline is computed.
    let duration = Duration::try_from_secs_f64(number * unit).ok()?;
    Instant::now().checked_add(duration).map(|_| duration)
}

fn invalid(var: &str, value: &str, expected: &str) -> Error {
    let value = match secret_name(var) {
        true => MASK.to_owned(),
        false => redact(value),
    };
    let message = format!("Invalid value '{value}' of {var}: expected {expected}.");
    Error::new(message, 500, "INVALID_CONFIG")
}

const MASK: &str = "***";

/// Whether the value of a variable or key is a secret, by its name.
fn secret_name(name: &str) -> bool {
    let name = name.to_ascii_uppercase();
    ["PASS", "SECRET", "TOKEN", "KEY", "CREDENTIAL"]
        .iter()
        .any(|word| name.contains(word))
}

/// `text` with the user and password of every `scheme://user:pass@host` masked, so that a
/// message never carries a credential.
pub(crate) fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("://") {
        let (head, tail) = rest.split_at(at + 3);
        out.push_str(head);
        let end =
            tail.find(|c: char| c.is_whitespace() || matches!(c, '/' | '?' | '#' | '\'' | '"'));
        let (authority, after) = tail.split_at(end.unwrap_or(tail.len()));
        match authority.rfind('@') {
            Some(i) => {
                out.push_str(MASK);
                out.push_str(&authority[i..]);
            }
            None => out.push_str(authority),
        }
        rest = after;
    }
    out.push_str(rest);
    out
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
    // A URL or a type name, or the object form of Moleculer: `{ type, options: { url } }`.
    let (url, options_url, kind) = (
        env.text("transporter"),
        env.text("transporter.options.url"),
        env.text("transporter.type"),
    );
    if let Some(url) = url.or(options_url).or(kind) {
        let transporter = transporter_from_url(&url).map_err(|mut e| {
            e.message = redact(&e.message);
            e
        })?;
        b = b.transporter(transporter);
    }
    if let Some((var, name)) = env.find("serializer") {
        b = b.serializer(serializer(&var, &name)?);
    }
    b = cacher(b, env)?;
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

/// Cacher options, `cacher.options.*`; the prefix and the ping are for Redis only.
#[cfg_attr(not(feature = "redis-cacher"), allow(dead_code))]
struct CacherOptions {
    ttl: Option<Duration>,
    max_params_length: Option<usize>,
    max: Option<usize>,
    prefix: Option<String>,
    redis: Option<String>,
    ping_interval: Option<Duration>,
}

const REDIS_URL: &str = "redis://127.0.0.1:6379";
const CACHER_TYPES: &str = "Memory, MemoryLRU, Redis or a redis:// URL";

fn cacher(b: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    let (plain, kind) = (env.find("cacher"), env.find("cacher.type"));
    let options = CacherOptions {
        ttl: env.seconds("cacher.options.ttl")?.filter(|t| !t.is_zero()),
        max_params_length: env.number("cacher.options.maxParamsLength")?,
        max: env.number("cacher.options.max")?,
        prefix: env.text("cacher.options.prefix"),
        redis: env.text("cacher.options.redis"),
        ping_interval: env.millis("cacher.options.pingInterval")?,
    };
    let Some((var, name)) = plain.or(kind) else {
        return Ok(b);
    };
    // Memory cachers take the same two options.
    macro_rules! memory {
        ($cacher:expr) => {{
            let mut cacher = $cacher;
            if let Some(ttl) = options.ttl {
                cacher = cacher.ttl(ttl);
            }
            if let Some(len) = options.max_params_length {
                cacher = cacher.max_params_length(len);
            }
            b.cacher(cacher)
        }};
    }
    Ok(match name.to_ascii_lowercase().as_str() {
        "memory" => memory!(MemoryCacher::new()),
        "memorylru" => memory!(MemoryLruCacher::new(options.max.unwrap_or(1000))),
        "redis" => redis_cacher(
            b,
            &var,
            options.redis.as_deref().unwrap_or(REDIS_URL),
            &options,
        )?,
        url if url.starts_with("redis://") || url.starts_with("rediss://") => {
            redis_cacher(b, &var, &name, &options)?
        }
        _ => return Err(invalid(&var, &name, CACHER_TYPES)),
    })
}

#[cfg(feature = "redis-cacher")]
fn redis_cacher(
    b: BrokerBuilder,
    _: &str,
    url: &str,
    options: &CacherOptions,
) -> Result<BrokerBuilder> {
    let mut cacher = crate::redis_cacher::RedisCacher::lazy(url)?;
    if let Some(ttl) = options.ttl {
        cacher = cacher.ttl(ttl);
    }
    if let Some(len) = options.max_params_length {
        cacher = cacher.max_params_length(len);
    }
    if let Some(prefix) = &options.prefix {
        cacher = cacher.prefix(prefix);
    }
    if let Some(interval) = options.ping_interval {
        cacher = cacher.ping_interval(interval);
    }
    Ok(b.cacher(cacher))
}

#[cfg(not(feature = "redis-cacher"))]
fn redis_cacher(_: BrokerBuilder, var: &str, _: &str, _: &CacherOptions) -> Result<BrokerBuilder> {
    let message =
        format!("The Redis cacher of {var} needs the `redis-cacher` feature of moleculer-rs.");
    Err(Error::new(message, 500, "INVALID_CONFIG"))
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
    let version = env.parse("transit.protocolVersion", "4 or 5", |v| match v.trim() {
        "4" => Some(ProtocolVersion::V4),
        "5" => Some(ProtocolVersion::V5),
        _ => None,
    })?;
    if let Some(version) = version {
        b = b.protocol_version(version);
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
    let mut retry = RetryPolicy::default().enabled(false);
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

    let mut breaker = CircuitBreaker::default().enabled(false);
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

    let mut bulkhead = Bulkhead::default().enabled(false);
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
            Strategy::CpuUsage(
                CpuUsageOptions::default()
                    .sample_count(sample_count.unwrap_or(o.sample_count))
                    .low_cpu_usage(low_cpu.unwrap_or(o.low_cpu_usage)),
            )
        }
        "latency" => {
            let o = LatencyOptions::default();
            Strategy::Latency(
                LatencyOptions::default()
                    .sample_count(sample_count.unwrap_or(o.sample_count))
                    .low_latency(low_latency.unwrap_or(o.low_latency))
                    .collect_count(collect_count.unwrap_or(o.collect_count))
                    .ping_interval(ping_interval.unwrap_or(o.ping_interval)),
            )
        }
        "shard" => {
            let o = ShardOptions::default();
            let mut shard = ShardOptions::default()
                .key(shard_key.unwrap_or(o.key))
                .vnodes(vnodes.unwrap_or(o.vnodes));
            shard.ring_size = ring_size.or(o.ring_size);
            Strategy::Shard(shard)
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

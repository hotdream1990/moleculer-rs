//! Broker options from environment variables, as moleculer-runner reads them.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
    str::FromStr,
    time::{Duration, Instant},
};

use moleculer_rs_core::{
    BrokerBuilder, Bulkhead, CircuitBreaker, CpuUsageOptions, Error, LatencyOptions,
    ProtocolVersion, Result, RetryPolicy, Serializer, ShardOptions, Strategy,
    serde_json::{self, Value},
};

use crate::transporter_from_url;

mod cacher;
mod discoverer;
mod metrics;
mod traces;

/// Reads broker options from the environment, as moleculer-runner does.
///
/// Every variable and the cargo feature it needs:
/// [environment-variables.md](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/environment-variables.md).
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
/// The cacher is `CACHER=true`, `Memory`, `MemoryLRU`, `Redis` or a URL such as
/// `redis://host:6379`, with `CACHER_OPTIONS_TTL` (seconds), `CACHER_OPTIONS_MAXPARAMSLENGTH`,
/// `CACHER_OPTIONS_MAX` (entries of `MemoryLRU`) and, for Redis, `CACHER_OPTIONS_REDIS` (URL),
/// `CACHER_OPTIONS_PREFIX` and `CACHER_OPTIONS_PINGINTERVAL` (milliseconds).
///
/// `REGISTRY_DISCOVERER=Redis`, `Etcd3` or a `redis://` or `etcd3://` URL wraps the
/// transporter of `TRANSPORTER` in that discoverer.
///
/// With `METRICS_ENABLED=true`, `METRICS_REPORTER` names the reporters (`Console`, `CSV`,
/// `StatsD`, `Datadog`, `Prometheus`), with `METRICS_REPORTER_OPTIONS_*`, e.g. `_PORT`.
/// With `TRACING_ENABLED=true`, `TRACING_EXPORTER` names the exporters (`Console`, `Event`,
/// `Zipkin`, `Datadog`, `NewRelic`), with `TRACING_EXPORTER_OPTIONS_*`, e.g. `_BASEURL`, and
/// `TRACING_SAMPLING_RATE`, `TRACING_EVENTS` and so on. A list is comma separated.
///
/// Some of these need a cargo feature of this crate: `redis-cacher` (the Redis cacher),
/// `redis` (the Redis discoverer; `rediss://` needs `redis-tls`), `etcd`, `mqtt`, `amqp`,
/// `amqp10`, `kafka` (and `mqtt-tls` and so on), `metrics-reporters`, `prometheus` and
/// `tracing-exporters`. Without the feature the value is an error that names it.
///
/// `MOLECULER_CONFIG` names a JSON file with the same options, as `moleculer.config.json` of
/// the runner: `{ "nodeID": "api-1", "transporter": "nats://nats:4222", "circuitBreaker":
/// { "enabled": true } }`. The names are the Moleculer ones; `transporter` and `cacher` may be
/// the object form too .
/// Environment variables win over the file. Keys that moleculer-rs has no option for are
/// logged and ignored.
///
/// In the file, `metrics.reporter` and `tracing.exporter` may also list one `{ type, options }`
/// object, or several names and objects without `options`.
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
    /// them overwrite its config file. A variable of the retry policy, circuit breaker,
    /// bulkhead, tracking, tracing or strategy changes only its own field; only an `_ENABLED`
    /// variable turns one of these on or off. Strategy options without `REGISTRY_STRATEGY`
    /// change the strategy already set, and are warned about when it does not take them.
    /// `CACHER_OPTIONS_*` without `CACHER` change nothing, not even a cacher set in code, and
    /// are warned about. So is a plain variable spelt as after `MOL_`, such as
    /// `REQUEST_TIMEOUT` for `REQUESTTIMEOUT`; it is not read.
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
    /// Plain variables spelt as after `MOL_` (`REQUEST_TIMEOUT`), with the name that is read.
    misspelt: BTreeMap<String, String>,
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
        flatten(&json, "", &shown.to_string(), &mut self.file).map_err(|e| fail(&e))?;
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
            misspelt: BTreeMap::new(),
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
        for name in mol_spellings(path) {
            if self.vars.contains_key(&name) {
                let read = path.replace('.', "_").to_uppercase();
                self.misspelt.insert(name, read);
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
        for (var, read) in &self.misspelt {
            tracing::warn!(variable = %var, "ignored, did you mean {read}?");
        }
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
/// messages. A list of scalars becomes one comma separated text; `null` is skipped. A list
/// with objects is read by [`flatten_plugins`].
fn flatten(
    json: &Value,
    path: &str,
    file: &str,
    out: &mut HashMap<String, (String, String)>,
) -> std::result::Result<(), String> {
    let text = match json {
        Value::Object(map) => {
            for (key, value) in map {
                let path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                flatten(value, &path, file, out)?;
            }
            return Ok(());
        }
        Value::Array(items) => {
            if items.iter().any(|i| i.is_object() || i.is_array()) {
                return flatten_plugins(items, path, file, out);
            }
            let texts: Vec<_> = items.iter().filter_map(scalar_text).collect();
            texts.join(",")
        }
        scalar => scalar_text(scalar).unwrap_or_default(),
    };
    if !text.is_empty() {
        out.insert(path.to_lowercase(), (format!("{path} in {file}"), text));
    }
    Ok(())
}

/// `metrics.reporter` and `tracing.exporter` as a list of `{ type, options }`. One entry reads
/// as the object form; several share their options here, so they may only have names.
fn flatten_plugins(
    items: &[Value],
    path: &str,
    file: &str,
    out: &mut HashMap<String, (String, String)>,
) -> std::result::Result<(), String> {
    let plugins = ["metrics.reporter", "tracing.exporter"];
    if !plugins.iter().any(|p| p.eq_ignore_ascii_case(path)) {
        tracing::warn!(key = %path, "a list of objects is not supported here, ignored");
        return Ok(());
    }
    if let [item @ Value::Object(map)] = items
        && map.get("type").is_some_and(Value::is_string)
    {
        return flatten(item, path, file, out);
    }
    let name = |item: &Value| match item {
        Value::String(name) => Some(name.clone()),
        Value::Object(map) if map.keys().all(|k| k == "type") => {
            map.get("type").and_then(Value::as_str).map(str::to_owned)
        }
        _ => None,
    };
    let Some(names) = items.iter().map(name).collect::<Option<Vec<_>>>() else {
        return Err(format!(
            "{path}: expected one {{ type, options }} object, or a list of names"
        ));
    };
    out.insert(
        path.to_lowercase(),
        (format!("{path} in {file}"), names.join(",")),
    );
    Ok(())
}

fn scalar_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Bool(_) | Value::Number(_) => Some(value.to_string()),
        _ => None,
    }
}

/// The names that a path such as `circuitBreaker.halfOpenTime` has after `MOL_`, with `_` or
/// `__` between the levels, when they differ from its plain name.
fn mol_spellings(path: &str) -> impl Iterator<Item = String> {
    let mut words = String::new();
    let mut lower = false;
    for c in path.chars() {
        if c.is_uppercase() && lower {
            words.push('_');
        }
        lower = c.is_lowercase();
        words.extend(c.to_uppercase());
    }
    let plain = path.replace('.', "_").to_uppercase();
    let names = [words.replace('.', "_"), words.replace('.', "__")];
    let second = (names[0] != names[1]).then(|| names[1].clone());
    let [first, _] = names;
    [Some(first), second]
        .into_iter()
        .flatten()
        .filter(move |name| *name != plain)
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

/// A comma separated value as a list.
fn list(value: &str) -> Vec<String> {
    let items = value.split(',').map(str::trim);
    items.filter(|i| !i.is_empty()).map(str::to_owned).collect()
}

/// A value that names a plugin whose cargo feature is off.
#[cfg_attr(
    all(
        feature = "msgpack",
        feature = "cbor",
        feature = "redis-cacher",
        feature = "redis",
        feature = "etcd",
        feature = "metrics-reporters",
        feature = "prometheus",
        feature = "tracing-exporters"
    ),
    allow(dead_code)
)]
fn feature_off(var: &str, what: &str, feature: &str) -> Error {
    let message = format!("The {what} of {var} needs the `{feature}` feature of moleculer-rs.");
    Error::new(message, 500, "INVALID_CONFIG")
}

/// `text` with the user and password before every `@` of a URL masked, with or without a
/// scheme and in comma separated lists, so that a message never carries a credential.
pub(crate) fn redact(text: &str) -> String {
    let mask = |piece: &str| match piece.rfind('@') {
        Some(i) => format!("{MASK}{}", &piece[i..]),
        None => piece.to_owned(),
    };
    text.split_inclusive(|c: char| c.is_whitespace() || matches!(c, '\'' | '"'))
        .map(|word| {
            let pieces: Vec<_> = word.split("://").map(mask).collect();
            pieces.join("://")
        })
        .collect()
}

fn apply(builder: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    moleculer_rs_core::set_package_version(crate::VERSION);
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
    let transporter = match url.or(options_url).or(kind) {
        Some(url) => Some(transporter_from_url(&url).map_err(|mut e| {
            e.message = redact(&e.message);
            e
        })?),
        None => None,
    };
    if let Some(transporter) = discoverer::apply(transporter, env)? {
        b = b.transporter(transporter);
    }
    if let Some((var, name)) = env.find("serializer") {
        b = b.serializer(serializer(&var, &name)?);
    }
    b = cacher::apply(b, env)?;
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
    // As in Moleculer, reporters and exporters work only when metrics and tracing are enabled.
    let enabled = env.flag("metrics.enabled")?;
    if let Some(on) = enabled {
        b = b.metrics(on);
    }
    if enabled == Some(true) {
        b = metrics::apply(b, env)?;
    }
    traces::apply(b, env)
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

#[cfg(feature = "msgpack")]
fn msgpack(_: &str) -> Result<Serializer> {
    Ok(Serializer::MsgPack)
}

#[cfg(not(feature = "msgpack"))]
fn msgpack(var: &str) -> Result<Serializer> {
    Err(feature_off(var, "serializer", "msgpack"))
}

#[cfg(feature = "cbor")]
fn cbor(_: &str) -> Result<Serializer> {
    Ok(Serializer::Cbor)
}

#[cfg(not(feature = "cbor"))]
fn cbor(var: &str) -> Result<Serializer> {
    Err(feature_off(var, "serializer", "cbor"))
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
    // Each variable changes its own field. Without options in the builder, they are off unless
    // enabled, as in Moleculer's defaults.
    let options = b.options_mut();
    let mut retry = options
        .retry_policy
        .unwrap_or_else(|| RetryPolicy::default().enabled(false));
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
        options.retry_policy = Some(retry);
    }

    let mut breaker = options
        .circuit_breaker
        .unwrap_or_else(|| CircuitBreaker::default().enabled(false));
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
        options.circuit_breaker = Some(breaker);
    }

    let mut bulkhead = options
        .bulkhead
        .unwrap_or_else(|| Bulkhead::default().enabled(false));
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
        options.bulkhead = Some(bulkhead);
    }

    if let Some(timeout) = env.millis("tracking.shutdownTimeout")? {
        options.shutdown_timeout = timeout;
    }
    if let Some(on) = env.flag("tracking.enabled")? {
        options.tracking = on;
    }
    Ok(b)
}

fn registry(mut b: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    if let Some(strategy) = strategy(env, &b.options_mut().strategy)? {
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

/// `registry.strategy` with its `registry.strategyOptions`. The options of `current` stay when
/// it is the same strategy.
fn strategy(env: &mut Env, current: &Strategy) -> Result<Option<Strategy>> {
    let sample_count = env.number("registry.strategyOptions.sampleCount")?;
    let low_cpu = env.ratio("registry.strategyOptions.lowCpuUsage")?;
    let low_latency = env.millis("registry.strategyOptions.lowLatency")?;
    let collect_count = env.number("registry.strategyOptions.collectCount")?;
    let ping_interval = env.seconds("registry.strategyOptions.pingInterval")?;
    let shard_key = env.text("registry.strategyOptions.shardKey");
    let vnodes = env.number("registry.strategyOptions.vnodes")?;
    let ring_size = env.number("registry.strategyOptions.ringSize")?;
    let Some((var, name)) = env.find("registry.strategy") else {
        // Without `registry.strategy` the options go to the strategy the builder has.
        return Ok(match current.clone() {
            Strategy::CpuUsage(mut o) if sample_count.is_some() || low_cpu.is_some() => {
                o.sample_count = sample_count.unwrap_or(o.sample_count);
                o.low_cpu_usage = low_cpu.unwrap_or(o.low_cpu_usage);
                Some(Strategy::CpuUsage(o))
            }
            Strategy::Latency(mut o)
                if sample_count.is_some()
                    || low_latency.is_some()
                    || collect_count.is_some()
                    || ping_interval.is_some() =>
            {
                o.sample_count = sample_count.unwrap_or(o.sample_count);
                o.low_latency = low_latency.unwrap_or(o.low_latency);
                o.collect_count = collect_count.unwrap_or(o.collect_count);
                o.ping_interval = ping_interval.unwrap_or(o.ping_interval);
                Some(Strategy::Latency(o))
            }
            Strategy::Shard(mut o)
                if shard_key.is_some() || vnodes.is_some() || ring_size.is_some() =>
            {
                o.key = shard_key.unwrap_or(o.key);
                o.vnodes = vnodes.unwrap_or(o.vnodes);
                o.ring_size = ring_size.or(o.ring_size);
                Some(Strategy::Shard(o))
            }
            _ => {
                let set = [
                    sample_count.map(|_: usize| "sampleCount"),
                    low_cpu.map(|_: f64| "lowCpuUsage"),
                    low_latency.map(|_| "lowLatency"),
                    collect_count.map(|_: usize| "collectCount"),
                    ping_interval.map(|_| "pingInterval"),
                    shard_key.map(|_| "shardKey"),
                    vnodes.map(|_: usize| "vnodes"),
                    ring_size.map(|_| "ringSize"),
                ];
                for option in set.into_iter().flatten() {
                    tracing::warn!(
                        option = %format!("registry.strategyOptions.{option}"),
                        "has no effect with the current strategy, set REGISTRY_STRATEGY"
                    );
                }
                None
            }
        });
    };
    let normalized = name.to_ascii_lowercase();
    Ok(Some(match normalized.as_str() {
        "roundrobin" => Strategy::RoundRobin,
        "random" => Strategy::Random,
        "cpuusage" => {
            let mut o = match current {
                Strategy::CpuUsage(o) => o.clone(),
                _ => CpuUsageOptions::default(),
            };
            o.sample_count = sample_count.unwrap_or(o.sample_count);
            o.low_cpu_usage = low_cpu.unwrap_or(o.low_cpu_usage);
            Strategy::CpuUsage(o)
        }
        "latency" => {
            let mut o = match current {
                Strategy::Latency(o) => o.clone(),
                _ => LatencyOptions::default(),
            };
            o.sample_count = sample_count.unwrap_or(o.sample_count);
            o.low_latency = low_latency.unwrap_or(o.low_latency);
            o.collect_count = collect_count.unwrap_or(o.collect_count);
            o.ping_interval = ping_interval.unwrap_or(o.ping_interval);
            Strategy::Latency(o)
        }
        "shard" => {
            let mut o = match current {
                Strategy::Shard(o) => o.clone(),
                _ => ShardOptions::default(),
            };
            o.key = shard_key.unwrap_or(o.key);
            o.vnodes = vnodes.unwrap_or(o.vnodes);
            o.ring_size = ring_size.or(o.ring_size);
            Strategy::Shard(o)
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

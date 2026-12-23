//! `metrics.reporter` and its `metrics.reporter.options`.

use moleculer_rs_core::{BrokerBuilder, Result};

use super::{Env, invalid, list};

const TYPES: &str = "Console, CSV, StatsD, Datadog or Prometheus";

/// Adds the reporters of `metrics.reporter`, a name or a comma separated list. The options are
/// shared by the reporters of the list.
pub(super) fn apply(mut b: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    let (plain, kind) = (
        env.find("metrics.reporter"),
        env.find("metrics.reporter.type"),
    );
    let Some((var, names)) = plain.or(kind) else {
        return Ok(b);
    };
    for name in list(&names) {
        b = match name.to_ascii_lowercase().as_str() {
            "console" => console(b, &var, env)?,
            "csv" => csv(b, &var, env)?,
            "statsd" => statsd(b, &var, env)?,
            "datadog" => datadog(b, &var, env)?,
            "prometheus" => prometheus(b, &var, env)?,
            _ => return Err(invalid(&var, &name, TYPES)),
        };
    }
    Ok(b)
}

/// Sets each option that a variable names, through the setter of the same name.
#[cfg(any(feature = "metrics-reporters", feature = "prometheus"))]
macro_rules! set {
    ($target:ident: $($setter:ident = $value:expr),+ $(,)?) => {
        $(if let Some(value) = $value {
            $target = $target.$setter(value);
        })+
    };
}

#[cfg(feature = "metrics-reporters")]
use reporters::{console, csv, datadog, statsd};

#[cfg(feature = "metrics-reporters")]
mod reporters {
    use moleculer_rs_core::{BrokerBuilder, Result, metrics::MetricFilter};
    use moleculer_rs_metrics_reporters as reporters;

    use super::{Env, list};

    const OPTIONS: &str = "metrics.reporter.options";

    fn filter(env: &mut Env) -> Option<MetricFilter> {
        let mut read = |name: &str| env.text(&format!("{OPTIONS}.{name}")).map(|v| list(&v));
        let (types, includes, excludes) = (read("types"), read("includes"), read("excludes"));
        if types.is_none() && includes.is_none() && excludes.is_none() {
            return None;
        }
        let mut filter = MetricFilter::default();
        filter.types = types.unwrap_or_default();
        filter.includes = includes.unwrap_or_default();
        filter.excludes = excludes.unwrap_or_default();
        Some(filter)
    }

    pub(super) fn console(b: BrokerBuilder, _: &str, env: &mut Env) -> Result<BrokerBuilder> {
        let mut r = reporters::ConsoleReporter::new();
        set!(r:
            interval = env.seconds("metrics.reporter.options.interval")?,
            colors = env.flag("metrics.reporter.options.colors")?,
            only_changes = env.flag("metrics.reporter.options.onlyChanges")?,
            filter = filter(env),
        );
        Ok(b.metrics_reporter(r))
    }

    pub(super) fn csv(b: BrokerBuilder, _: &str, env: &mut Env) -> Result<BrokerBuilder> {
        let mut r = reporters::CsvReporter::new();
        let mode = env.parse(
            "metrics.reporter.options.mode",
            "metric or label",
            |v| match v.to_ascii_lowercase().as_str() {
                "metric" => Some(reporters::CsvMode::Metric),
                "label" => Some(reporters::CsvMode::Label),
                _ => None,
            },
        )?;
        set!(r:
            folder = env.text("metrics.reporter.options.folder"),
            delimiter = env.text("metrics.reporter.options.delimiter"),
            row_delimiter = env.text("metrics.reporter.options.rowDelimiter"),
            mode = mode,
            interval = env.seconds("metrics.reporter.options.interval")?,
            filter = filter(env),
        );
        Ok(b.metrics_reporter(r))
    }

    pub(super) fn statsd(b: BrokerBuilder, _: &str, env: &mut Env) -> Result<BrokerBuilder> {
        let mut r = reporters::StatsDReporter::new();
        set!(r:
            host = env.text("metrics.reporter.options.host"),
            port = env.number("metrics.reporter.options.port")?,
            max_payload_size = env.number("metrics.reporter.options.maxPayloadSize")?,
            interval = env.seconds("metrics.reporter.options.interval")?,
            filter = filter(env),
        );
        Ok(b.metrics_reporter(r))
    }

    pub(super) fn datadog(b: BrokerBuilder, _: &str, env: &mut Env) -> Result<BrokerBuilder> {
        let mut r = reporters::DatadogReporter::new();
        set!(r:
            host = env.text("metrics.reporter.options.host"),
            base_url = env.text("metrics.reporter.options.baseUrl"),
            api_version = env.text("metrics.reporter.options.apiVersion"),
            path = env.text("metrics.reporter.options.path"),
            api_key = env.text("metrics.reporter.options.apiKey"),
            interval = env.seconds("metrics.reporter.options.interval")?,
            filter = filter(env),
        );
        Ok(b.metrics_reporter(r))
    }
}

#[cfg(not(feature = "metrics-reporters"))]
use without_reporters::{console, csv, datadog, statsd};

#[cfg(not(feature = "metrics-reporters"))]
mod without_reporters {
    use moleculer_rs_core::{BrokerBuilder, Result};

    use super::Env;

    fn off(var: &str) -> Result<BrokerBuilder> {
        Err(super::super::feature_off(
            var,
            "reporter",
            "metrics-reporters",
        ))
    }

    pub(super) fn console(_: BrokerBuilder, var: &str, _: &mut Env) -> Result<BrokerBuilder> {
        off(var)
    }

    pub(super) use self::{console as csv, console as statsd, console as datadog};
}

#[cfg(feature = "prometheus")]
fn prometheus(b: BrokerBuilder, _: &str, env: &mut Env) -> Result<BrokerBuilder> {
    let mut r = moleculer_rs_metrics_prometheus::Prometheus::new();
    set!(r:
        host = env.text("metrics.reporter.options.host"),
        port = env.number("metrics.reporter.options.port")?,
        path = env.text("metrics.reporter.options.path"),
        bearer_token = env.text("metrics.reporter.options.bearerToken"),
        metric_name_prefix = env.text("metrics.reporter.options.metricNamePrefix"),
        metric_name_suffix = env.text("metrics.reporter.options.metricNameSuffix"),
    );
    Ok(b.metrics_reporter(r))
}

#[cfg(not(feature = "prometheus"))]
fn prometheus(_: BrokerBuilder, var: &str, _: &mut Env) -> Result<BrokerBuilder> {
    Err(super::feature_off(var, "reporter", "prometheus"))
}

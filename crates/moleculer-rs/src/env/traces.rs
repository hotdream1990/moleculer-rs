//! `tracing`: sampling, what is traced and the exporters.

use moleculer_rs_core::{
    BrokerBuilder, ConsoleExporter, EventExporter, EventExporterOptions, Result, Tracing,
};

use super::{Env, invalid, list};

const TYPES: &str = "Console, Event, Zipkin, Datadog or NewRelic";
const OPTIONS: &str = "tracing.exporter.options";

/// `tracing.enabled` turns tracing on or off; the other variables change the tracing that the
/// builder has or gets. The exporters of `tracing.exporter`, a name or a comma separated list
/// whose options they share, replace the ones of the builder.
pub(super) fn apply(mut b: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    let enabled = env.flag("tracing.enabled")?;
    if enabled == Some(false) {
        *b.tracing_mut() = None;
        return Ok(b);
    }
    if enabled.is_none() && b.tracing_mut().is_none() {
        return Ok(b);
    }
    let mut tracing = b.tracing_mut().take().unwrap_or_default();
    if let Some(rate) = env.ratio("tracing.sampling.rate")? {
        tracing.sampling.rate = rate;
    }
    if let Some(limit) = env.ratio("tracing.sampling.tracesPerSecond")? {
        tracing.sampling.traces_per_second = Some(limit);
    }
    if let Some(priority) = env.number("tracing.sampling.minPriority")? {
        tracing.sampling.min_priority = Some(priority);
    }
    if let Some(on) = env.flag("tracing.actions")? {
        tracing.actions = on;
    }
    if let Some(on) = env.flag("tracing.events")? {
        tracing.events = on;
    }
    if let Some(on) = env.flag("tracing.stackTrace")? {
        tracing.stack_trace = on;
    }
    let (plain, kind) = (
        env.find("tracing.exporter"),
        env.find("tracing.exporter.type"),
    );
    if let Some((var, names)) = plain.or(kind) {
        tracing.exporters.clear();
        for name in list(&names) {
            tracing = match name.to_ascii_lowercase().as_str() {
                "console" => tracing.exporter(console(env)?),
                "event" => tracing.exporter(event(env)?),
                "zipkin" => zipkin(tracing, &var, env)?,
                "datadog" | "datadogsimple" => datadog(tracing, &var, env)?,
                "newrelic" => newrelic(tracing, &var, env)?,
                _ => return Err(invalid(&var, &name, TYPES)),
            };
        }
    }
    Ok(b.tracing(tracing))
}

fn console(env: &mut Env) -> Result<ConsoleExporter> {
    let mut exporter = ConsoleExporter::default();
    if let Some(width) = env.number(&format!("{OPTIONS}.width"))? {
        exporter = exporter.width(width);
    }
    if let Some(width) = env.number(&format!("{OPTIONS}.gaugeWidth"))? {
        exporter = exporter.gauge_width(width);
    }
    if let Some(on) = env.flag(&format!("{OPTIONS}.colors"))? {
        exporter = exporter.colors(on);
    }
    Ok(exporter)
}

fn event(env: &mut Env) -> Result<EventExporter> {
    let mut options = EventExporterOptions::default();
    if let Some(name) = env.text(&format!("{OPTIONS}.eventName")) {
        options.event_name = name;
    }
    if let Some(on) = env.flag(&format!("{OPTIONS}.sendStartSpan"))? {
        options.send_start_span = on;
    }
    if let Some(on) = env.flag(&format!("{OPTIONS}.sendFinishSpan"))? {
        options.send_finish_span = on;
    }
    if let Some(on) = env.flag(&format!("{OPTIONS}.broadcast"))? {
        options.broadcast = on;
    }
    if let Some(groups) = env.text(&format!("{OPTIONS}.groups")) {
        options.groups = list(&groups);
    }
    if let Some(interval) = env.seconds(&format!("{OPTIONS}.interval"))? {
        options.interval = interval;
    }
    Ok(EventExporter::new(options))
}

/// An exporter of `moleculer-rs-tracing-exporters`, with the text options its setters take.
macro_rules! exporter {
    ($name:ident, $type:ident, $($setter:ident($value:ident) = $option:literal),+) => {
        #[cfg(feature = "tracing-exporters")]
        fn $name(tracing: Tracing, _: &str, env: &mut Env) -> Result<Tracing> {
            let mut exporter = moleculer_rs_tracing_exporters::$type::new();
            $(if let Some($value) = env.text(&format!("{OPTIONS}.{}", $option)) {
                exporter = exporter.$setter(&$value);
            })+
            if let Some(interval) = env.seconds(&format!("{OPTIONS}.interval"))? {
                exporter = exporter.interval(interval);
            }
            Ok(tracing.exporter(exporter))
        }

        #[cfg(not(feature = "tracing-exporters"))]
        fn $name(_: Tracing, var: &str, _: &mut Env) -> Result<Tracing> {
            Err(super::feature_off(var, "exporter", "tracing-exporters"))
        }
    };
}

exporter!(zipkin, ZipkinExporter, base_url(url) = "baseURL");
exporter!(datadog, DatadogSimpleExporter, agent_url(url) = "agentUrl");
exporter!(
    newrelic,
    NewRelicExporter,
    base_url(url) = "baseURL",
    insert_key(key) = "insertKey"
);

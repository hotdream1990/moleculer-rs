//! Log output for a Moleculer binary, set up from the environment as moleculer-runner does.

use std::io::IsTerminal;

use moleculer_rs_core::{Error, Result};
use tracing_subscriber::{Layer, Registry, filter::LevelFilter, filter::Targets, fmt, prelude::*};

/// Prints the broker's logs to the console with `tracing_subscriber`'s `fmt`.
///
/// - `LOGLEVEL`: `trace`, `debug`, `info`, `warn`, `error` or `fatal` (printed as `error`),
///   as Moleculer's `logLevel`.
/// - `RUST_LOG`: filter directives, e.g. `moleculer_rs_core=debug,warn`; used when `LOGLEVEL`
///   is not set.
/// - `LOGGER=false`: no output.
/// - `LOGFORMAT`: `full` (the default, one text line per event) or `json` (one JSON object per
///   line, for a log collector; the same names as the `formatter` of Moleculer's console
///   logger, which has more of them). JSON output has no colors.
/// - `LOGCOLORS`: `true`, `false` or `auto` (colors only when stdout is a terminal), for the
///   `full` format; as the `colors` option of Moleculer's console logger. Without it the logs
///   are colored, unless `NO_COLOR` is set to a non-empty value (<https://no-color.org>). In
///   a container, `LOGCOLORS=auto` keeps escape codes out of `docker logs`.
///
/// Moleculer's per-module `logLevel` (`TRANSIT`, `BROKER`...) has no counterpart: the modules
/// are Rust module paths, e.g. `RUST_LOG=moleculer_rs_core::transit=debug,info`.
///
/// Without any of them the level is `info`, the format `full` and the logs are colored. A
/// subscriber set before is kept: the call then does nothing. An invalid value is an error
/// that names the variable.
pub fn init_logging() -> Result<()> {
    moleculer_rs_core::set_package_version(crate::VERSION);
    let filter = filter(
        var("LOGLEVEL").as_deref(),
        var("RUST_LOG").as_deref(),
        var("LOGGER").as_deref(),
    )?;
    let format = format(var("LOGFORMAT").as_deref())?;
    let colors = colors(
        var("LOGCOLORS").as_deref(),
        var("NO_COLOR").is_some(),
        std::io::stdout().is_terminal(),
    )?;
    let fmt: Box<dyn Layer<Registry> + Send + Sync> = match format {
        Format::Full => Box::new(fmt::layer().with_ansi(colors)),
        Format::Json => Box::new(fmt::layer().json().with_ansi(false)),
    };
    // An existing subscriber is somebody's choice, not an error.
    let _ = tracing_subscriber::registry()
        .with(fmt)
        .with(filter)
        .try_init();
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    Full,
    Json,
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn filter(level: Option<&str>, directives: Option<&str>, logger: Option<&str>) -> Result<Targets> {
    if logger.is_some_and(|l| l.eq_ignore_ascii_case("false")) {
        return Ok(Targets::new().with_default(LevelFilter::OFF));
    }
    if let Some(level) = level {
        let parsed = match level.trim().to_ascii_lowercase().as_str() {
            "trace" => LevelFilter::TRACE,
            "debug" => LevelFilter::DEBUG,
            "info" => LevelFilter::INFO,
            "warn" => LevelFilter::WARN,
            "error" | "fatal" => LevelFilter::ERROR,
            _ => {
                let message = format!(
                    "Invalid value '{level}' of LOGLEVEL: expected trace, debug, info, warn, error or fatal."
                );
                return Err(invalid(message));
            }
        };
        return Ok(Targets::new().with_default(parsed));
    }
    match directives {
        Some(directives) => directives.parse().map_err(|err| {
            let message = format!("Invalid value '{directives}' of RUST_LOG: {err}.");
            invalid(message)
        }),
        None => Ok(Targets::new().with_default(LevelFilter::INFO)),
    }
}

fn format(value: Option<&str>) -> Result<Format> {
    match value.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
        None | Some("full") => Ok(Format::Full),
        Some("json") => Ok(Format::Json),
        Some(_) => Err(invalid(format!(
            "Invalid value '{}' of LOGFORMAT: expected full or json.",
            value.unwrap_or_default()
        ))),
    }
}

/// Whether the `full` format is colored: what `LOGCOLORS` says, and without it unless `NO_COLOR`.
fn colors(value: Option<&str>, no_color: bool, terminal: bool) -> Result<bool> {
    match value.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
        None => Ok(!no_color),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        Some("auto") => Ok(terminal && !no_color),
        Some(_) => Err(invalid(format!(
            "Invalid value '{}' of LOGCOLORS: expected true, false or auto.",
            value.unwrap_or_default()
        ))),
    }
}

fn invalid(message: String) -> Error {
    Error::new(message, 500, "INVALID_CONFIG")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kind(e: Error) -> (String, String) {
        (e.kind.clone(), e.message.clone())
    }

    #[test]
    fn the_format_is_full_unless_json_is_asked_for() {
        assert_eq!(format(None).unwrap(), Format::Full);
        assert_eq!(format(Some("full")).unwrap(), Format::Full);
        assert_eq!(format(Some(" JSON ")).unwrap(), Format::Json);
        let (kind, message) = kind(format(Some("pretty")).unwrap_err());
        assert_eq!(kind, "INVALID_CONFIG");
        assert!(
            message.contains("LOGFORMAT") && message.contains("'pretty'"),
            "{message}"
        );
    }

    #[test]
    fn colors_are_on_as_before_unless_the_variables_say_otherwise() {
        // Nothing set: on, as before, but `NO_COLOR` turns them off.
        assert!(colors(None, false, false).unwrap());
        assert!(!colors(None, true, true).unwrap());
        // LOGCOLORS decides, `NO_COLOR` does not override an explicit true.
        assert!(!colors(Some("false"), false, true).unwrap());
        assert!(colors(Some("TRUE"), true, false).unwrap());
        // Auto: only on a terminal that has not asked for none.
        assert!(colors(Some("auto"), false, true).unwrap());
        assert!(!colors(Some("auto"), false, false).unwrap());
        assert!(!colors(Some("auto"), true, true).unwrap());
        let (kind, message) = kind(colors(Some("yes"), false, false).unwrap_err());
        assert_eq!(kind, "INVALID_CONFIG");
        assert!(
            message.contains("LOGCOLORS") && message.contains("'yes'"),
            "{message}"
        );
    }

    #[test]
    fn the_filter_keeps_its_errors_and_defaults() {
        assert!(filter(Some("loud"), None, None).is_err());
        assert!(filter(None, None, Some("false")).is_ok());
        assert!(filter(None, None, None).is_ok());
    }
}

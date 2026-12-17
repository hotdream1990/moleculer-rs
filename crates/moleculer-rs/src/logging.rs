//! Log output for a Moleculer binary, set up from the environment as moleculer-runner does.

use moleculer_rs_core::{Error, Result};
use tracing_subscriber::{filter::LevelFilter, filter::Targets, prelude::*};

/// Prints the broker's logs to the console with `tracing_subscriber`'s `fmt`.
///
/// - `LOGLEVEL`: `trace`, `debug`, `info`, `warn`, `error` or `fatal` (printed as `error`),
///   as Moleculer's `logLevel`.
/// - `RUST_LOG`: filter directives, e.g. `moleculer_rs_core=debug,warn`; used when `LOGLEVEL`
///   is not set.
/// - `LOGGER=false`: no output.
///
/// Moleculer's per-module `logLevel` (`TRANSIT`, `BROKER`...) has no counterpart: the modules
/// are Rust module paths, e.g. `RUST_LOG=moleculer_rs_core::transit=debug,info`.
///
/// Without any of them the level is `info`. A subscriber set before is kept: the call then
/// does nothing. An invalid value is an error that names the variable.
pub fn init_logging() -> Result<()> {
    let filter = filter(
        var("LOGLEVEL").as_deref(),
        var("RUST_LOG").as_deref(),
        var("LOGGER").as_deref(),
    )?;
    let fmt = tracing_subscriber::fmt::layer();
    // An existing subscriber is somebody's choice, not an error.
    let _ = tracing_subscriber::registry()
        .with(fmt)
        .with(filter)
        .try_init();
    Ok(())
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
                return Err(Error::new(message, 500, "INVALID_CONFIG"));
            }
        };
        return Ok(Targets::new().with_default(parsed));
    }
    match directives {
        Some(directives) => directives.parse().map_err(|err| {
            let message = format!("Invalid value '{directives}' of RUST_LOG: {err}.");
            Error::new(message, 500, "INVALID_CONFIG")
        }),
        None => Ok(Targets::new().with_default(LevelFilter::INFO)),
    }
}

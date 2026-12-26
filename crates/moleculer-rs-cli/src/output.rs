//! Where `mol` writes: stdout for the results, stderr for the warnings of the broker.

use std::{
    fmt::Arguments,
    io::{ErrorKind, Write},
};

use tracing_subscriber::{filter::LevelFilter, filter::Targets, fmt, prelude::*};

use crate::sanitize::redact;

/// `println!` and `print!` of the standard library panic when the reader of stdout is gone,
/// as in `mol services | head`; these end quietly.
macro_rules! println {
    () => {
        $crate::output::write(format_args!("\n"))
    };
    ($($arg:tt)*) => {
        $crate::output::write(format_args!("{}\n", format_args!($($arg)*)))
    };
}

macro_rules! print {
    ($($arg:tt)*) => {
        $crate::output::write(format_args!($($arg)*))
    };
}

pub fn write(args: Arguments) {
    if let Err(e) = std::io::stdout().lock().write_fmt(args) {
        std::process::exit(i32::from(e.kind() != ErrorKind::BrokenPipe));
    }
}

/// Warnings of the broker, such as a lost connection, with the credentials of URLs masked.
struct Warnings;

impl Write for Warnings {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let text = String::from_utf8_lossy(buf);
        std::io::stderr().write_all(redact(&text).as_bytes())?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        std::io::stderr().flush()
    }
}

pub fn init_logging() {
    let filter = Targets::new()
        .with_default(LevelFilter::WARN)
        // A failed call is printed by the command itself.
        .with_target("moleculer_rs_core::call", LevelFilter::ERROR);
    let layer = fmt::layer()
        .with_writer(|| Warnings)
        .with_ansi(false)
        .without_time();
    tracing_subscriber::registry()
        .with(layer)
        .with(filter)
        .init();
}

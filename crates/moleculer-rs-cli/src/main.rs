//! `mol`: a REPL and one-shot commands for a Moleculer cluster, and `mol init`.

// First, so that its macros reach the other modules.
#[macro_use]
mod output;

mod bench;
mod calls;
mod commands;
mod connect;
mod flags;
mod info;
mod init;
mod listener;
mod lists;
mod metrics;
mod repl;
mod sanitize;
mod tables;
mod words;

use clap::Parser;
use commands::Command;
use connect::ConnectOpts;

/// Command line for Moleculer clusters (Node.js and Rust nodes alike).
#[derive(Parser)]
#[command(name = "mol", version)]
struct Cli {
    #[command(flatten)]
    connect: ConnectOpts,
    #[command(subcommand)]
    command: Option<Command>,
}

#[tokio::main]
async fn main() {
    let args = match utf8_args() {
        Ok(args) => args,
        Err(message) => {
            eprintln!("error: {message}");
            std::process::exit(2);
        }
    };
    let cli = Cli::parse_from(connect::hoist_options(args));
    output::init_logging();
    if let Err(message) = run(cli).await {
        if !message.is_empty() {
            eprintln!("error: {}", sanitize::printable(&message));
        }
        std::process::exit(1);
    }
}

/// The arguments as text; `std::env::args` would panic on one that is not UTF-8.
fn utf8_args() -> Result<Vec<String>, String> {
    let args = std::env::args_os().enumerate();
    args.map(|(n, arg)| {
        arg.into_string()
            .map_err(|_| format!("argument {n} is not valid UTF-8"))
    })
    .collect()
}

async fn run(cli: Cli) -> Result<(), String> {
    if let Some(Command::Init { dir, name }) = &cli.command {
        return init::run(dir, name.as_deref());
    }
    let broker = connect::connect(&cli.connect).await?;
    let result = match cli.command {
        None | Some(Command::Repl) => repl::run(&broker, &cli.connect).await,
        Some(cmd) => commands::run(&broker, cmd, &cli.connect).await,
    };
    // Stopping is best effort: the result of the command is what matters.
    let _ = broker.stop().await;
    result
}

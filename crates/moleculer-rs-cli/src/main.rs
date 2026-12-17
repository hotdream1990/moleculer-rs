//! `mol`: a REPL and one-shot commands for a Moleculer cluster, and `mol init`.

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
    let cli = Cli::parse_from(connect::hoist_options(std::env::args()));
    if let Err(message) = run(cli).await {
        if !message.is_empty() {
            eprintln!("error: {message}");
        }
        std::process::exit(1);
    }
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

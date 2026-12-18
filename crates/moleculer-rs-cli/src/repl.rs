//! The interactive prompt.

use std::io::Write;

use clap::{CommandFactory, Parser, Subcommand};
use moleculer_rs::ServiceBroker;
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::{
    commands::{self, Command},
    connect::ConnectOpts,
    listener::{ListenerCmd, Listeners},
    sanitize::{env_value, printable},
    words::split,
};

/// What the prompt shows; listeners print it again after an event.
pub const PROMPT: &str = "mol $ ";

/// One REPL line: the commands of the command line, and the ones that need the session.
#[derive(Parser)]
#[command(name = "", no_binary_name = true, disable_help_subcommand = true)]
struct Line {
    #[command(subcommand)]
    command: ReplCommand,
}

#[derive(Subcommand)]
enum ReplCommand {
    /// Print the events this node receives: `listener add|remove|list`.
    Listener {
        #[command(subcommand)]
        action: ListenerCmd,
    },
    #[command(flatten)]
    Shared(Command),
}

fn help(command: Option<&String>) {
    let Some(name) = command else {
        let _ = Line::command().print_help();
        println!("\n  cls         clear the screen");
        println!("  env         list the environment variables, secrets masked");
        println!("  exit, quit, q  leave the REPL");
        return;
    };
    if let Err(e) = Line::try_parse_from([name.as_str(), "--help"]) {
        let _ = e.print();
    }
}

fn env() {
    // `std::env::vars` would panic on a variable that is not UTF-8.
    let mut vars: Vec<(String, String)> = std::env::vars_os()
        .map(|(name, value)| {
            let text = |s: std::ffi::OsString| s.to_string_lossy().into_owned();
            (text(name), text(value))
        })
        .collect();
    vars.sort();
    for (name, value) in vars {
        println!("{name}={}", env_value(&name, &value));
    }
}

/// Reads lines until `exit`, `quit`, `q` or the end of input.
pub async fn run(broker: &ServiceBroker, opts: &ConnectOpts) -> Result<(), String> {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut listeners = Listeners::default();
    println!(
        "Connected as {}. Type `help` for the commands.",
        broker.node_id()
    );
    loop {
        print!("{PROMPT}");
        let _ = std::io::stdout().flush();
        let Some(line) = lines.next_line().await.map_err(|e| e.to_string())? else {
            println!();
            return Ok(());
        };
        let words = match split(&line) {
            Ok(w) if w.is_empty() => continue,
            Ok(w) => w,
            Err(e) => {
                eprintln!("error: {e}");
                continue;
            }
        };
        let result = match words[0].as_str() {
            "exit" | "quit" | "q" => return Ok(()),
            "help" => {
                help(words.get(1));
                continue;
            }
            "cls" => {
                print!("\x1b[2J\x1b[H");
                continue;
            }
            "env" => {
                env();
                continue;
            }
            _ => match Line::try_parse_from(&words) {
                Ok(Line {
                    command: ReplCommand::Listener { action },
                }) => listeners.run(broker, action).await,
                Ok(Line {
                    command: ReplCommand::Shared(command),
                }) => commands::run(broker, command, opts).await,
                Err(e) => {
                    let _ = e.print();
                    continue;
                }
            },
        };
        if let Err(e) = result
            && !e.is_empty()
        {
            eprintln!("error: {}", printable(&e));
        }
    }
}

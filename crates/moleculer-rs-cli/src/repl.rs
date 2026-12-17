//! The interactive prompt.

use std::io::Write;

use clap::{CommandFactory, Parser};
use moleculer_rs::ServiceBroker;
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::{
    commands::{self, Command},
    connect::ConnectOpts,
};

/// One REPL line: the same commands as the command line.
#[derive(Parser)]
#[command(name = "", no_binary_name = true, disable_help_subcommand = true)]
struct Line {
    #[command(subcommand)]
    command: Command,
}

/// Splits a line like a shell: whitespace separates, quotes group, `\` escapes.
pub fn split(line: &str) -> Result<Vec<String>, String> {
    let (mut words, mut word, mut quote) = (Vec::new(), String::new(), None);
    let mut started = false;
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        match (c, quote) {
            // A word starting with `{` or `[` is JSON: taken as is, quotes included.
            ('{' | '[', None) if !started => {
                word.push_str(&json_word(c, &mut chars)?);
                started = true;
            }
            ('\'' | '"', None) => (quote, started) = (Some(c), true),
            (q, Some(open)) if q == open => quote = None,
            ('\\', Some('"') | None) => {
                word.push(chars.next().ok_or("dangling backslash")?);
                started = true;
            }
            (c, None) if c.is_whitespace() => {
                if started {
                    words.push(std::mem::take(&mut word));
                    started = false;
                }
            }
            (c, _) => {
                word.push(c);
                started = true;
            }
        }
    }
    if quote.is_some() {
        return Err("unclosed quote".into());
    }
    if started {
        words.push(word);
    }
    Ok(words)
}

/// The rest of a JSON object or array opened by `open`, up to its closing bracket.
fn json_word(open: char, chars: &mut std::str::Chars) -> Result<String, String> {
    let (mut out, mut depth, mut in_str, mut escaped) = (String::from(open), 1, false, false);
    for c in chars.by_ref() {
        out.push(c);
        match c {
            _ if escaped => escaped = false,
            '\\' if in_str => escaped = true,
            '"' => in_str = !in_str,
            '{' | '[' if !in_str => depth += 1,
            '}' | ']' if !in_str => {
                depth -= 1;
                if depth == 0 {
                    return Ok(out);
                }
            }
            _ => {}
        }
    }
    Err("unclosed JSON".into())
}

fn help() {
    let mut cmd = Line::command();
    let _ = cmd.print_help();
    println!("\n  exit, quit  leave the REPL");
}

/// Reads lines until `exit`, `quit` or the end of input.
pub async fn run(broker: &ServiceBroker, opts: &ConnectOpts) -> Result<(), String> {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    println!(
        "Connected as {}. Type `help` for the commands.",
        broker.node_id()
    );
    loop {
        print!("mol $ ");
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
        match words[0].as_str() {
            "exit" | "quit" => return Ok(()),
            "help" => help(),
            _ => match Line::try_parse_from(&words) {
                Ok(Line { command }) => {
                    if let Err(e) = commands::run(broker, command, opts).await
                        && !e.is_empty()
                    {
                        eprintln!("error: {e}");
                    }
                }
                Err(e) => {
                    let _ = e.print();
                }
            },
        }
    }
}

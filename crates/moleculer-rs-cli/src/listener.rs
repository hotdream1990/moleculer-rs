//! `listener add|remove|list`: print the events this node receives.

use std::{collections::BTreeMap, io::Write};

use clap::Subcommand;
use moleculer_rs::{Context, Event, Service, ServiceBroker};

use crate::{
    repl::PROMPT,
    sanitize::clean,
    tables::{pretty, table},
};

/// What `listener` does.
#[derive(Subcommand)]
pub enum ListenerCmd {
    /// Print the events with this name; `*` and `**` work.
    Add {
        event: String,
        /// Listen as this balancing group, to see what is sent to it.
        #[arg(long)]
        group: Option<String>,
    },
    /// Stop printing an event.
    Remove { event: String },
    /// List the events being printed.
    List,
}

/// The events being printed, each served by a small `$` service of this node.
#[derive(Default)]
pub struct Listeners {
    /// Event name to the service and group that listen to it.
    active: BTreeMap<String, (String, Option<String>)>,
    next: u32,
}

impl Listeners {
    pub async fn run(&mut self, broker: &ServiceBroker, cmd: ListenerCmd) -> Result<(), String> {
        match cmd {
            ListenerCmd::Add { event, group } => {
                if self.active.contains_key(&event) {
                    return Err(format!("already listening to `{event}`"));
                }
                self.next += 1;
                let name = format!("$repl-listener-{}", self.next);
                let mut on = Event::new(event.clone(), print_event);
                if let Some(group) = &group {
                    on = on.group(group);
                }
                let service = Service::new(&name).event(on);
                broker
                    .add_service(service)
                    .await
                    .map_err(|e| e.to_string())?;
                self.active.insert(event, (name, group));
            }
            ListenerCmd::Remove { event } => {
                let (service, _) =
                    (self.active.remove(&event)).ok_or(format!("not listening to `{event}`"))?;
                broker
                    .remove_service(&service)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            ListenerCmd::List if self.active.is_empty() => println!("Not listening to any event."),
            ListenerCmd::List => {
                let rows: Vec<Vec<String>> = (self.active.iter())
                    .map(|(event, (_, group))| {
                        vec![event.clone(), group.clone().unwrap_or_default()]
                    })
                    .collect();
                println!("{}", table(&["Event", "Group"], &rows));
            }
        }
        Ok(())
    }
}

/// Prints one received event, then the prompt again.
async fn print_event(ctx: Context) -> moleculer_rs::Result<()> {
    let name = ctx.event.as_ref().map_or("", |e| &*e.name);
    println!(
        "\n>> Event '{}' received from '{}':\n{}",
        clean(name),
        clean(&ctx.node_id),
        pretty(&ctx.params)
    );
    print!("{PROMPT}");
    let _ = std::io::stdout().flush();
    Ok(())
}

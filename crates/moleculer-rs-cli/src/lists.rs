//! `nodes`, `services`, `actions` and `events`: tables built from the `$node` actions.

use clap::Args;
use moleculer_rs::{ServiceBroker, Value, json};

use crate::tables::{pretty, table};

/// Options of the listing commands.
#[derive(Args)]
pub struct ListArgs {
    /// Print the raw JSON.
    #[arg(long)]
    json: bool,
    /// Include internal `$` services, actions and events.
    #[arg(long)]
    all: bool,
}

#[derive(Clone, Copy)]
pub enum Kind {
    Nodes,
    Services,
    Actions,
    Events,
}

fn text(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn ids(v: &Value) -> String {
    let list = v.as_array().into_iter().flatten();
    list.map(text).collect::<Vec<_>>().join(", ")
}

fn state(v: &Value) -> String {
    match v["available"].as_bool().unwrap_or(false) {
        true => "ONLINE".into(),
        false => "OFFLINE".into(),
    }
}

fn count(v: &Value) -> String {
    v.as_object().map_or(0, |o| o.len()).to_string()
}

/// Fetches and prints one listing.
pub async fn run(broker: &ServiceBroker, kind: Kind, args: &ListArgs) -> Result<(), String> {
    let skip = !args.all;
    let (action, params) = match kind {
        Kind::Nodes => ("$node.list", json!({ "withServices": true })),
        Kind::Services => (
            "$node.services",
            json!({ "skipInternal": skip, "withActions": true, "withEvents": true }),
        ),
        Kind::Actions => (
            "$node.actions",
            json!({ "skipInternal": skip, "withEndpoints": true }),
        ),
        Kind::Events => (
            "$node.events",
            json!({ "skipInternal": skip, "withEndpoints": true }),
        ),
    };
    let data = broker
        .call(action, params)
        .await
        .map_err(|e| e.to_string())?;
    if args.json {
        println!("{}", pretty(&data));
        return Ok(());
    }
    let items: &[Value] = data.as_array().map_or(&[], Vec::as_slice);
    let (headers, rows) = match kind {
        Kind::Nodes => nodes(items),
        Kind::Services => services(items),
        Kind::Actions => endpoints(items, "Action"),
        Kind::Events => endpoints(items, "Event"),
    };
    println!("{}", table(&headers, &rows));
    Ok(())
}

fn nodes(items: &[Value]) -> (Vec<&'static str>, Vec<Vec<String>>) {
    let rows = items
        .iter()
        .map(|n| {
            let services = n["services"].as_array().map_or(0, Vec::len);
            let cpu = n["cpu"].as_f64().map_or("-".into(), |c| format!("{c:.0}%"));
            let client = format!(
                "{} {}",
                text(&n["client"]["type"]),
                text(&n["client"]["version"])
            );
            vec![
                text(&n["id"]),
                client.trim().to_owned(),
                text(&n["hostname"]),
                services.to_string(),
                cpu,
                state(n),
            ]
        })
        .collect();
    (
        vec!["Node ID", "Client", "Hostname", "Services", "CPU", "State"],
        rows,
    )
}

fn services(items: &[Value]) -> (Vec<&'static str>, Vec<Vec<String>>) {
    let rows = items
        .iter()
        .map(|s| {
            vec![
                text(&s["fullName"]),
                text(&s["version"]),
                state(s),
                count(&s["actions"]),
                count(&s["events"]),
                ids(&s["nodes"]),
            ]
        })
        .collect();
    (
        vec!["Service", "Version", "State", "Actions", "Events", "Nodes"],
        rows,
    )
}

fn endpoints(items: &[Value], title: &'static str) -> (Vec<&'static str>, Vec<Vec<String>>) {
    let rows = items
        .iter()
        .map(|a| {
            let nodes: Vec<String> = a["endpoints"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|e| text(&e["nodeID"]))
                .collect();
            vec![text(&a["name"]), state(a), nodes.join(", ")]
        })
        .collect();
    (vec![title, "State", "Nodes"], rows)
}

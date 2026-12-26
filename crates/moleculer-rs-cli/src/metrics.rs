//! `metrics`: what the nodes report in `$node.metrics`.

use clap::Args;
use moleculer_rs::{CallOptions, ServiceBroker, Value, json};

use crate::{
    sanitize::clean,
    tables::{pretty, table},
};

/// Options of `metrics`.
#[derive(Args)]
pub struct MetricsArgs {
    /// Only metrics matching a pattern, e.g. `moleculer.request.**`.
    #[arg(short, long)]
    filter: Option<String>,
    /// Ask this node only [default: every other online node].
    #[arg(long)]
    node: Option<String>,
    /// Print the raw JSON.
    #[arg(long)]
    json: bool,
}

/// Prints the metrics of each node asked, one table per node.
pub async fn run(broker: &ServiceBroker, args: &MetricsArgs) -> Result<(), String> {
    let nodes = match &args.node {
        Some(id) => vec![id.clone()],
        None => remote_nodes(broker).await?,
    };
    if nodes.is_empty() {
        return Err("no other node is online".into());
    }
    let includes: Vec<&String> = args.filter.iter().collect();
    let mut answered = false;
    for id in nodes {
        let opts = CallOptions::default().node_id(id.clone());
        let reply = broker
            .call_with("$node.metrics", json!({ "includes": includes }), opts)
            .await;
        answered |= reply.is_ok();
        match reply {
            Ok(list) if args.json => {
                println!("{}", pretty(&json!({ "node": id, "metrics": list })))
            }
            Ok(list) => println!("Node {}\n{}\n", clean(&id), metrics(&list)),
            Err(e) => eprintln!("Node {}: {}", clean(&id), clean(&e.message)),
        }
    }
    match answered {
        true => Ok(()),
        false => Err(String::new()),
    }
}

async fn remote_nodes(broker: &ServiceBroker) -> Result<Vec<String>, String> {
    let list = broker
        .call("$node.list", json!({ "onlyAvailable": true }))
        .await;
    let list = list.map_err(|e| e.to_string())?;
    let remote = list
        .as_array()
        .into_iter()
        .flatten()
        .filter(|n| n["local"] != true);
    Ok(remote
        .filter_map(|n| n["id"].as_str().map(str::to_owned))
        .collect())
}

/// One row per series of each metric.
fn metrics(list: &Value) -> String {
    let mut rows = Vec::new();
    for metric in list.as_array().into_iter().flatten() {
        let name = metric["name"].as_str().unwrap_or_default().to_owned();
        let kind = metric["type"].as_str().unwrap_or_default().to_owned();
        let values = metric["values"].as_array().map_or(&[][..], Vec::as_slice);
        for v in values {
            rows.push(vec![
                name.clone(),
                kind.clone(),
                labels(&v["labels"]),
                value(v),
            ]);
        }
    }
    table(&["Metric", "Type", "Labels", "Value"], &rows)
}

fn labels(v: &Value) -> String {
    let pairs = v.as_object().into_iter().flatten();
    let text = |v: &Value| v.as_str().map_or_else(|| v.to_string(), str::to_owned);
    let list: Vec<String> = pairs.map(|(k, v)| format!("{k}={}", text(v))).collect();
    list.join(", ")
}

/// A counter or gauge value; a histogram gives its count, sum and mean.
fn value(v: &Value) -> String {
    let show = |v: &Value| v.as_str().map_or_else(|| v.to_string(), str::to_owned);
    if !v["value"].is_null() {
        return show(&v["value"]);
    }
    let parts = ["count", "sum", "mean"]
        .into_iter()
        .filter(|key| !v[*key].is_null());
    let parts: Vec<String> = parts
        .map(|key| format!("{key}={}", show(&v[key])))
        .collect();
    parts.join(" ")
}

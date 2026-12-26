//! `info` and `ping`.

use std::{collections::BTreeSet, time::Duration};

use moleculer_rs::{CallOptions, ServiceBroker, Value, json};

use crate::{
    connect::ConnectOpts,
    sanitize::{clean, redact},
};

const PING_TIMEOUT: Duration = Duration::from_secs(3);

/// Calls an internal action on this node, so a remote `$node` never answers instead.
async fn local(broker: &ServiceBroker, action: &str, params: Value) -> Value {
    let opts = CallOptions::default().node_id(broker.node_id());
    broker
        .call_with(action, params, opts)
        .await
        .unwrap_or(Value::Null)
}

fn secs(v: &Value) -> String {
    format!("{} s", (v.as_f64().unwrap_or(0.0) * 10.0).round() / 10.0)
}

fn show(label: &str, value: impl std::fmt::Display) {
    println!("{label:<14}{}", clean(&value.to_string()));
}

/// What this node is, how it is set up, and how big the cluster is.
pub async fn info(broker: &ServiceBroker, opts: &ConnectOpts) -> Result<(), String> {
    let options = local(broker, "$node.options", json!({})).await;
    let health = local(broker, "$node.health", json!({})).await;
    let nodes = broker
        .call("$node.list", json!({ "withServices": true }))
        .await
        .map_err(|e| e.to_string())?;
    let nodes = nodes.as_array().map_or(&[][..], Vec::as_slice);
    let me = nodes
        .iter()
        .find(|n| n["local"] == true)
        .unwrap_or(&Value::Null);
    let namespace = &broker.options().namespace;
    show("Node ID:", broker.node_id());
    show(
        "Namespace:",
        if namespace.is_empty() {
            "(default)"
        } else {
            namespace
        },
    );
    show("Transporter:", redact(&opts.transporter_url()));
    show("Serializer:", opts.serializer_name());
    show(
        "Strategy:",
        options["registry"]["strategy"].as_str().unwrap_or("-"),
    );
    show("Prefer local:", &options["registry"]["preferLocal"]);
    let timeout = options["requestTimeout"].as_u64().unwrap_or(0);
    show(
        "Req. timeout:",
        if timeout == 0 {
            "none".to_owned()
        } else {
            format!("{timeout} ms")
        },
    );
    let heartbeat = &options["heartbeatInterval"];
    show(
        "Heartbeat:",
        format!(
            "every {}, timeout {}",
            secs(heartbeat),
            secs(&options["heartbeatTimeout"])
        ),
    );
    show(
        "Client:",
        format!(
            "{} {}",
            me["client"]["type"].as_str().unwrap_or("-"),
            me["client"]["version"].as_str().unwrap_or("")
        ),
    );
    show("Rust:", me["client"]["langVersion"].as_str().unwrap_or("-"));
    show("Hostname:", me["hostname"].as_str().unwrap_or("-"));
    show("Process ID:", &health["process"]["pid"]);
    show("Uptime:", secs(&health["process"]["uptime"]));
    let online = nodes.iter().filter(|n| n["available"] == true).count();
    let services: BTreeSet<&str> = (nodes.iter().filter_map(|n| n["services"].as_array()))
        .flatten()
        .filter_map(|s| s["fullName"].as_str())
        .collect();
    show("Nodes:", format!("{online} online, {} known", nodes.len()));
    show("Services:", services.len());
    Ok(())
}

pub async fn ping(broker: &ServiceBroker, node: Option<String>) -> Result<(), String> {
    let results: Vec<(String, Value)> = match node {
        Some(id) => {
            let pong = broker.ping(&id, PING_TIMEOUT).await.unwrap_or(Value::Null);
            vec![(id, pong)]
        }
        None => broker.ping_all(PING_TIMEOUT).await.into_iter().collect(),
    };
    let mut lost = false;
    for (id, pong) in results {
        match pong["elapsedTime"].as_f64() {
            Some(ms) => println!(
                "{}: {ms} ms (time diff {} ms)",
                clean(&id),
                clean(&pong["timeDiff"].to_string())
            ),
            None => {
                lost = true;
                println!("{}: timeout", clean(&id));
            }
        }
    }
    // The exit code tells a health check that a node did not answer.
    match lost {
        true => Err(String::new()),
        false => Ok(()),
    }
}

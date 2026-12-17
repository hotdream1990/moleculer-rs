//! The commands, shared by the command line and the REPL.

use std::time::{Duration, Instant};

use clap::Subcommand;
use moleculer_rs::{CallOptions, EventOptions, ServiceBroker, Value};

use crate::{
    connect::ConnectOpts,
    lists::{self, Kind, ListArgs},
    tables::{parse_json, parse_object, pretty, print_error},
};

const DEFAULT_CALL_WAIT: Duration = Duration::from_secs(5);
const PING_TIMEOUT: Duration = Duration::from_secs(3);
const BENCH_DEFAULT_CALLS: u64 = 1000;

/// What `mol` can do.
#[derive(Subcommand)]
pub enum Command {
    /// Call an action and print the response.
    Call {
        action: String,
        /// Params as JSON.
        params: Option<String>,
        /// Meta as a JSON object.
        #[arg(long)]
        meta: Option<String>,
        /// Call this node only.
        #[arg(long)]
        node: Option<String>,
        /// Request timeout in milliseconds.
        #[arg(long)]
        timeout: Option<u64>,
    },
    /// Call an action on a given node.
    Dcall {
        node: String,
        action: String,
        params: Option<String>,
    },
    /// Emit a balanced event.
    Emit {
        event: String,
        /// Data as JSON.
        data: Option<String>,
        /// Target group; repeat for several.
        #[arg(long, short)]
        group: Vec<String>,
    },
    /// Broadcast an event to every node.
    Broadcast { event: String, data: Option<String> },
    /// List the nodes.
    Nodes(ListArgs),
    /// List the services.
    Services(ListArgs),
    /// List the actions.
    Actions(ListArgs),
    /// List the events.
    Events(ListArgs),
    /// Show this node and the cluster size.
    Info,
    /// Ping one node, or all of them.
    Ping { node: Option<String> },
    /// Call an action repeatedly and measure it.
    Bench {
        action: String,
        params: Option<String>,
        /// Number of calls [default: 1000].
        #[arg(long, conflicts_with = "time")]
        num: Option<u64>,
        /// Run for this many seconds.
        #[arg(long)]
        time: Option<f64>,
    },
    /// Open the interactive prompt (the default).
    Repl,
    /// Create a new project with a sample service.
    Init {
        dir: std::path::PathBuf,
        /// Service and package name [default: the directory name].
        #[arg(long)]
        name: Option<String>,
    },
}

/// Runs one command against the cluster.
pub async fn run(broker: &ServiceBroker, cmd: Command, opts: &ConnectOpts) -> Result<(), String> {
    match cmd {
        Command::Call {
            action,
            params,
            meta,
            node,
            timeout,
        } => {
            let call = CallOptions {
                meta: parse_object(meta.as_deref())?,
                node_id: node,
                timeout: timeout.map(Duration::from_millis),
                ..CallOptions::default()
            };
            call_and_print(broker, &action, parse_json(params.as_deref())?, call).await
        }
        Command::Dcall {
            node,
            action,
            params,
        } => {
            let call = CallOptions {
                node_id: Some(node),
                ..CallOptions::default()
            };
            call_and_print(broker, &action, parse_json(params.as_deref())?, call).await
        }
        Command::Emit { event, data, group } => {
            let o = EventOptions {
                groups: group,
                ..EventOptions::default()
            };
            let data = parse_json(data.as_deref())?;
            broker
                .emit_with(&event, data, o)
                .await
                .map_err(|e| e.to_string())
        }
        Command::Broadcast { event, data } => {
            let data = parse_json(data.as_deref())?;
            broker
                .broadcast(&event, data)
                .await
                .map_err(|e| e.to_string())
        }
        Command::Nodes(a) => lists::run(broker, Kind::Nodes, &a).await,
        Command::Services(a) => lists::run(broker, Kind::Services, &a).await,
        Command::Actions(a) => lists::run(broker, Kind::Actions, &a).await,
        Command::Events(a) => lists::run(broker, Kind::Events, &a).await,
        Command::Info => info(broker, opts).await,
        Command::Ping { node } => ping(broker, node).await,
        Command::Bench {
            action,
            params,
            num,
            time,
        } => bench(broker, &action, parse_json(params.as_deref())?, num, time).await,
        Command::Init { dir, name } => crate::init::run(&dir, name.as_deref()),
        Command::Repl => Err("already in the REPL".into()),
    }
}

/// Waits until the action's service is known, so a call right after start does not miss it.
async fn wait_for_action(broker: &ServiceBroker, action: &str, timeout: Duration) {
    if let Some((service, _)) = action.rsplit_once('.') {
        // A missing service is reported by the call itself.
        let _ = broker.wait_for_services(&[service], timeout).await;
    }
}

async fn call_and_print(
    broker: &ServiceBroker,
    action: &str,
    params: Value,
    call: CallOptions,
) -> Result<(), String> {
    wait_for_action(broker, action, call.timeout.unwrap_or(DEFAULT_CALL_WAIT)).await;
    match broker.call_with(action, params, call).await {
        Ok(res) => {
            println!("{}", pretty(&res));
            Ok(())
        }
        Err(err) => {
            print_error(&err);
            Err(String::new())
        }
    }
}

async fn info(broker: &ServiceBroker, opts: &ConnectOpts) -> Result<(), String> {
    let nodes = broker.call("$node.list", moleculer_rs::json!({})).await;
    let count = nodes
        .map_err(|e| e.to_string())?
        .as_array()
        .map_or(0, Vec::len);
    let namespace = &broker.options().namespace;
    println!("Node ID:     {}", broker.node_id());
    println!(
        "Namespace:   {}",
        if namespace.is_empty() {
            "(default)"
        } else {
            namespace
        }
    );
    println!("Transporter: {}", opts.transporter);
    let serializer = opts.serializer_name();
    println!("Serializer:  {serializer}");
    println!("Nodes:       {count}");
    Ok(())
}

async fn ping(broker: &ServiceBroker, node: Option<String>) -> Result<(), String> {
    let results: Vec<(String, Value)> = match node {
        Some(id) => {
            let pong = broker.ping(&id, PING_TIMEOUT).await.unwrap_or(Value::Null);
            vec![(id, pong)]
        }
        None => broker.ping_all(PING_TIMEOUT).await.into_iter().collect(),
    };
    for (id, pong) in results {
        match pong["elapsedTime"].as_f64() {
            Some(ms) => println!("{id}: {ms} ms (time diff {} ms)", pong["timeDiff"]),
            None => println!("{id}: timeout"),
        }
    }
    Ok(())
}

async fn bench(
    broker: &ServiceBroker,
    action: &str,
    params: Value,
    num: Option<u64>,
    time: Option<f64>,
) -> Result<(), String> {
    wait_for_action(broker, action, DEFAULT_CALL_WAIT).await;
    let limit = time.map(Duration::from_secs_f64);
    let max = num.unwrap_or(if limit.is_some() {
        u64::MAX
    } else {
        BENCH_DEFAULT_CALLS
    });
    let (mut done, mut errors) = (0u64, 0u64);
    let (mut total, mut min, mut worst) = (Duration::ZERO, Duration::MAX, Duration::ZERO);
    let start = Instant::now();
    while done < max && limit.is_none_or(|l| start.elapsed() < l) {
        let t = Instant::now();
        if broker.call(action, params.clone()).await.is_err() {
            errors += 1;
        }
        let took = t.elapsed();
        (total, min, worst) = (total + took, min.min(took), worst.max(took));
        done += 1;
    }
    let secs = start.elapsed().as_secs_f64();
    let ms = |d: Duration| d.as_secs_f64() * 1000.0;
    println!("Calls:   {done}");
    println!("Errors:  {errors}");
    println!("Rate:    {:.0} req/s", done as f64 / secs.max(f64::EPSILON));
    println!("Average: {:.3} ms", ms(total) / done.max(1) as f64);
    println!("Min:     {:.3} ms", if done == 0 { 0.0 } else { ms(min) });
    println!("Max:     {:.3} ms", ms(worst));
    Ok(())
}

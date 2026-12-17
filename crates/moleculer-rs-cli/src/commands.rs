//! The commands, shared by the command line and the REPL.

use clap::Subcommand;
use moleculer_rs::ServiceBroker;

use crate::{
    bench::{self, Plan},
    calls,
    connect::ConnectOpts,
    flags::{FLAGS_HELP, Rest},
    info,
    lists::{self, Kind, ListArgs},
    metrics::{self, MetricsArgs},
    tables::{parse_json, parse_object},
};

/// What `mol` can do.
#[derive(Subcommand)]
pub enum Command {
    /// Call an action and print the response.
    #[command(after_help = format!("{FLAGS_HELP}\n  --load [file]  --save [file]  read params from, write the response to a file"))]
    Call {
        action: String,
        #[command(flatten)]
        rest: Rest,
    },
    /// Call an action on a given node.
    #[command(after_help = FLAGS_HELP)]
    Dcall {
        node: String,
        action: String,
        #[command(flatten)]
        rest: Rest,
    },
    /// Emit a balanced event; with --broadcast, send it to every node.
    #[command(after_help = FLAGS_HELP)]
    Emit {
        event: String,
        #[command(flatten)]
        rest: Rest,
    },
    /// Broadcast an event to every node.
    #[command(after_help = FLAGS_HELP)]
    Broadcast {
        event: String,
        #[command(flatten)]
        rest: Rest,
    },
    /// List the nodes.
    Nodes(ListArgs),
    /// List the services.
    Services(ListArgs),
    /// List the actions.
    Actions(ListArgs),
    /// List the events.
    Events(ListArgs),
    /// List the metrics of the other nodes.
    Metrics(MetricsArgs),
    /// Show this node, its settings and the cluster size.
    Info,
    /// Ping one node, or all of them.
    Ping { node: Option<String> },
    /// Call an action repeatedly and measure it.
    Bench {
        action: String,
        /// Params as JSON.
        params: Option<String>,
        /// Meta as a JSON object.
        meta: Option<String>,
        /// Number of calls; without --num or --time it runs for 5 seconds.
        #[arg(long, conflicts_with = "time")]
        num: Option<u64>,
        /// Run for this many seconds.
        #[arg(long)]
        time: Option<f64>,
        /// Call this node only.
        #[arg(long, alias = "nodeID")]
        node: Option<String>,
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
        Command::Call { action, rest } => calls::call(broker, &action, None, &rest.words).await,
        Command::Dcall { node, action, rest } => {
            calls::call(broker, &action, Some(node), &rest.words).await
        }
        Command::Emit { event, rest } => calls::emit(broker, &event, &rest.words, false).await,
        Command::Broadcast { event, rest } => calls::emit(broker, &event, &rest.words, true).await,
        Command::Nodes(a) => lists::run(broker, Kind::Nodes, &a).await,
        Command::Services(a) => lists::run(broker, Kind::Services, &a).await,
        Command::Actions(a) => lists::run(broker, Kind::Actions, &a).await,
        Command::Events(a) => lists::run(broker, Kind::Events, &a).await,
        Command::Metrics(a) => metrics::run(broker, &a).await,
        Command::Info => info::info(broker, opts).await,
        Command::Ping { node } => info::ping(broker, node).await,
        Command::Bench {
            action,
            params,
            meta,
            num,
            time,
            node,
        } => {
            let plan = Plan {
                action,
                params: parse_json(params.as_deref())?,
                meta: parse_object(meta.as_deref())?,
                node,
                num,
                time,
            };
            bench::run(broker, plan).await
        }
        Command::Init { dir, name } => crate::init::run(&dir, name.as_deref()),
        Command::Repl => Err("already in the REPL".into()),
    }
}

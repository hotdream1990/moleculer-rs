//! `nodes`, `services`, `actions` and `events`: tables built from the `$node` actions.

use clap::Args;
use moleculer_rs::{ServiceBroker, Value, json, match_pattern};

use crate::tables::{pretty, save_json, table};

/// Options of the listing commands, as in moleculer-repl.
#[derive(Args)]
pub struct ListArgs {
    /// Also list the offline ones.
    #[arg(short, long)]
    all: bool,
    /// One row per node, with more columns.
    #[arg(short, long)]
    details: bool,
    /// Only names matching a pattern, e.g. `user.*`.
    #[arg(short, long)]
    filter: Option<String>,
    /// Leave out the internal `$` ones (not for nodes).
    #[arg(short = 'i', long, alias = "skipinternal")]
    skip_internal: bool,
    /// Only what this CLI node hosts itself.
    #[arg(short, long)]
    local: bool,
    /// Print the raw JSON.
    #[arg(long, alias = "raw")]
    json: bool,
    /// Write the raw JSON to a file [default: LIST.json].
    #[arg(long, num_args = 0..=1)]
    save: Option<Option<String>>,
}

#[derive(Clone, Copy)]
pub enum Kind {
    Nodes,
    Services,
    Actions,
    Events,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Nodes => "nodes",
            Self::Services => "services",
            Self::Actions => "actions",
            Self::Events => "events",
        }
    }
}

type Table = (Vec<&'static str>, Vec<Vec<String>>);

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

fn keys(v: &Value) -> String {
    let names = v.as_object().into_iter().flat_map(|o| o.keys());
    names.cloned().collect::<Vec<_>>().join(", ")
}

/// The `$node` action to call and its params.
fn request(kind: Kind, args: &ListArgs) -> (&'static str, Value) {
    let (skip, local, online) = (args.skip_internal, args.local, !args.all);
    match kind {
        Kind::Nodes => (
            "$node.list",
            json!({ "withServices": true, "onlyAvailable": online }),
        ),
        Kind::Services => (
            "$node.services",
            json!({
                "skipInternal": skip, "onlyLocal": local, "onlyAvailable": online,
                "withActions": true, "withEvents": true, "grouping": !args.details,
            }),
        ),
        Kind::Actions => (
            "$node.actions",
            json!({ "skipInternal": skip, "onlyLocal": local, "onlyAvailable": online, "withEndpoints": true }),
        ),
        Kind::Events => (
            "$node.events",
            json!({ "skipInternal": skip, "onlyLocal": local, "onlyAvailable": online, "withEndpoints": true }),
        ),
    }
}

/// Fetches and prints one listing.
pub async fn run(broker: &ServiceBroker, kind: Kind, args: &ListArgs) -> Result<(), String> {
    let (action, params) = request(kind, args);
    let data = broker
        .call(action, params)
        .await
        .map_err(|e| e.to_string())?;
    let name_key = match kind {
        Kind::Nodes => "id",
        Kind::Services => "fullName",
        Kind::Actions | Kind::Events => "name",
    };
    let items: Vec<Value> = (data.as_array().into_iter().flatten())
        .filter(|i| args.all || i["available"] != false)
        .filter(|i| !(args.local && matches!(kind, Kind::Nodes)) || i["local"] == true)
        .filter(|i| {
            let pattern = args.filter.as_deref();
            pattern.is_none_or(|p| match_pattern(&text(&i[name_key]), p))
        })
        .cloned()
        .collect();
    if let Some(file) = &args.save {
        let default = format!("{}.json", kind.name());
        save_json(
            file.as_deref().unwrap_or(&default),
            &Value::Array(items.clone()),
        )?;
    }
    if args.json {
        println!("{}", pretty(&Value::Array(items)));
        return Ok(());
    }
    let (headers, rows) = match kind {
        Kind::Nodes => nodes(&items, args.details),
        Kind::Services => services(&items, args.details),
        Kind::Actions => endpoints(&items, "Action", "Cached", args.details),
        Kind::Events => endpoints(&items, "Event", "Group", args.details),
    };
    println!("{}", table(&headers, &rows));
    Ok(())
}

fn nodes(items: &[Value], details: bool) -> Table {
    let mut headers = vec!["Node ID", "Client", "Hostname", "Services", "CPU", "State"];
    if details {
        headers.extend(["IP", "Port", "Seq"]);
    }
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
            let mut row = vec![
                text(&n["id"]),
                client.trim().to_owned(),
                text(&n["hostname"]),
                services.to_string(),
                cpu,
                state(n),
            ];
            if details {
                let ip = n["ipList"].get(0).map_or(String::new(), text);
                row.extend([ip, text(&n["port"]), text(&n["seq"])]);
            }
            row
        })
        .collect();
    (headers, rows)
}

fn services(items: &[Value], details: bool) -> Table {
    // Details list every node apart (`grouping: false`), so each row has one `nodeID`.
    let node = if details { "Node" } else { "Nodes" };
    let rows = items
        .iter()
        .map(|s| {
            let nodes = if details {
                text(&s["nodeID"])
            } else {
                ids(&s["nodes"])
            };
            let version = text(&s["version"]);
            let counts = [count(&s["actions"]), count(&s["events"])];
            [
                vec![text(&s["fullName"]), version, state(s)],
                counts.into(),
                vec![nodes],
            ]
            .concat()
        })
        .collect();
    (
        vec!["Service", "Version", "State", "Actions", "Events", node],
        rows,
    )
}

/// Moleculer JS publishes `cache: false` or `{ enabled: false }` for an action it does not cache.
fn cached(cache: &Value) -> bool {
    !matches!(cache, Value::Null | Value::Bool(false)) && cache["enabled"] != false
}

fn endpoints(items: &[Value], title: &'static str, extra: &'static str, details: bool) -> Table {
    let events = title == "Event";
    let rows = items
        .iter()
        .flat_map(|a| {
            let def = &a[if events { "event" } else { "action" }];
            let nodes = a["endpoints"].as_array().map_or(&[][..], Vec::as_slice);
            if !details {
                let all: Vec<String> = nodes.iter().map(|e| text(&e["nodeID"])).collect();
                return vec![vec![text(&a["name"]), state(a), all.join(", ")]];
            }
            let extra = match events {
                true => text(&a["group"]),
                false => if cached(&def["cache"]) { "yes" } else { "no" }.to_owned(),
            };
            let params = keys(&def["params"]);
            let row = |e: &Value| {
                vec![
                    text(&a["name"]),
                    text(&e["nodeID"]),
                    state(e),
                    extra.clone(),
                    params.clone(),
                ]
            };
            nodes.iter().map(row).collect()
        })
        .collect();
    match details {
        true => (vec![title, "Node", "State", extra, "Params"], rows),
        false => (vec![title, "State", "Nodes"], rows),
    }
}

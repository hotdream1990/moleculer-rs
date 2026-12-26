//! `call`, `dcall`, `emit` and `broadcast`.

use std::time::Duration;

use moleculer_rs::{CallOptions, EventOptions, ServiceBroker, Value, json};

use crate::{
    flags::{self, Parsed},
    tables::{parse_json, pretty, print_error},
};

const DEFAULT_CALL_WAIT: Duration = Duration::from_secs(5);

/// Waits until the action's service is known, so a call right after start does not miss it.
pub async fn wait_for_action(broker: &ServiceBroker, action: &str, timeout: Duration) {
    // An action with a dot in its name has a shorter service name than it looks.
    if let Some((service, _)) = action.rsplit_once('.')
        && !is_known(broker, action).await
    {
        // A missing service is reported by the call itself.
        let _ = broker.wait_for_services(&[service], timeout).await;
    }
}

async fn is_known(broker: &ServiceBroker, action: &str) -> bool {
    let params = json!({ "onlyAvailable": true });
    let list = broker.call("$node.actions", params).await;
    let list = list.unwrap_or_default();
    let mut actions = list.as_array().into_iter().flatten();
    actions.any(|a| a["name"] == action)
}

/// Calls an action with the JSON and flags of the command line; `node` is the `dcall` target.
pub async fn call(
    broker: &ServiceBroker,
    action: &str,
    node: Option<String>,
    words: &[String],
) -> Result<(), String> {
    let mut p = flags::parse(words)?;
    refuse(
        "call",
        &[("group", !p.groups.is_empty()), ("broadcast", p.broadcast)],
    )?;
    if let Some(file) = &p.load {
        p.params = merge(load_params(action, file)?, p.params)?;
    }
    let mut opts = CallOptions::default();
    opts.meta = Some(p.meta).filter(|m| !m.is_empty());
    opts.node_id = node.or(p.node);
    opts.timeout = p.timeout;
    opts.retries = p.retries;
    wait_for_action(broker, action, opts.timeout.unwrap_or(DEFAULT_CALL_WAIT)).await;
    match broker.call_with(action, p.params, opts).await {
        Ok(res) => {
            println!("{}", pretty(&res));
            if let Some(file) = &p.save {
                save_response(action, file, &res)?;
            }
            Ok(())
        }
        Err(err) => {
            print_error(&err);
            Err(String::new())
        }
    }
}

/// Emits a balanced event, or broadcasts it with `--broadcast`.
pub async fn emit(
    broker: &ServiceBroker,
    event: &str,
    words: &[String],
    broadcast: bool,
) -> Result<(), String> {
    let Parsed {
        mut params,
        meta,
        node,
        timeout,
        retries,
        groups,
        broadcast: flagged,
        save,
        load,
    } = flags::parse(words)?;
    refuse(
        "emit",
        &[
            ("node", node.is_some()),
            ("timeout", timeout.is_some()),
            ("retries", retries.is_some()),
            ("save", save.is_some()),
        ],
    )?;
    if let Some(file) = &load {
        params = merge(load_params(event, file)?, params)?;
    }
    let mut opts = EventOptions::default().groups(groups);
    opts.meta = Some(meta).filter(|m| !m.is_empty());
    let sent = match broadcast || flagged {
        true => broker.broadcast_with(event, params, opts).await,
        false => broker.emit_with(event, params, opts).await,
    };
    sent.map_err(|e| e.to_string())
}

/// Fails on the first flag that is set, as `command` would ignore it.
fn refuse(command: &str, flags: &[(&str, bool)]) -> Result<(), String> {
    match flags.iter().find(|(_, set)| *set) {
        Some((name, _)) => Err(format!("--{name} does not apply to {command}")),
        None => Ok(()),
    }
}

/// `base` with the keys of `over` on top.
fn merge(base: Value, over: Value) -> Result<Value, String> {
    match (base, over) {
        (Value::Object(mut base), Value::Object(over)) => {
            base.extend(over);
            Ok(Value::Object(base))
        }
        (base, over) if over.as_object().is_some_and(|o| o.is_empty()) => Ok(base),
        _ => Err("params from a file must be a JSON object to add flags to it".into()),
    }
}

/// Params from `--load [file]`, by default `<action>.params.json`.
fn load_params(action: &str, file: &Option<String>) -> Result<Value, String> {
    let path = file
        .clone()
        .unwrap_or_else(|| format!("{action}.params.json"));
    let text = std::fs::read_to_string(&path).map_err(|e| format!("cannot read {path}: {e}"))?;
    parse_json(Some(&text)).map_err(|e| format!("{path}: {e}"))
}

/// Writes `--save [file]`: by default `<action>.response.json`, or `.txt` for a plain value.
fn save_response(action: &str, file: &Option<String>, res: &Value) -> Result<(), String> {
    let structured = res.is_object() || res.is_array();
    let ext = if structured { "json" } else { "txt" };
    let path = file.clone();
    let path = path.unwrap_or_else(|| format!("{action}.response.{ext}"));
    let text = match res {
        Value::String(s) => s.clone(),
        _ if structured => pretty(res),
        other => other.to_string(),
    };
    std::fs::write(&path, text).map_err(|e| format!("cannot write {path}: {e}"))?;
    eprintln!("Response saved to {path}");
    Ok(())
}

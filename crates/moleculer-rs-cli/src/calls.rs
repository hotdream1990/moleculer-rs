//! `call`, `dcall`, `emit` and `broadcast`.

use std::time::Duration;

use moleculer_rs::{CallOptions, EventOptions, ServiceBroker, Value};

use crate::{
    flags::{self, Parsed},
    tables::{parse_json, pretty, print_error},
};

const DEFAULT_CALL_WAIT: Duration = Duration::from_secs(5);

/// Waits until the action's service is known, so a call right after start does not miss it.
pub async fn wait_for_action(broker: &ServiceBroker, action: &str, timeout: Duration) {
    if let Some((service, _)) = action.rsplit_once('.') {
        // A missing service is reported by the call itself.
        let _ = broker.wait_for_services(&[service], timeout).await;
    }
}

/// Calls an action with the JSON and flags of the command line; `node` is the `dcall` target.
pub async fn call(
    broker: &ServiceBroker,
    action: &str,
    node: Option<String>,
    words: &[String],
) -> Result<(), String> {
    let mut p = flags::parse(words)?;
    if let Some(file) = &p.load {
        p.params = merge(load_params(action, file)?, p.params)?;
    }
    let opts = CallOptions {
        meta: Some(p.meta).filter(|m| !m.is_empty()),
        node_id: node.or(p.node),
        timeout: p.timeout,
        retries: p.retries,
        ..CallOptions::default()
    };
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
        params,
        meta,
        groups,
        broadcast: flagged,
        ..
    } = flags::parse(words)?;
    let opts = EventOptions {
        groups,
        meta: Some(meta).filter(|m| !m.is_empty()),
        ..EventOptions::default()
    };
    let sent = match broadcast || flagged {
        true => broker.broadcast_with(event, params, opts).await,
        false => broker.emit_with(event, params, opts).await,
    };
    sent.map_err(|e| e.to_string())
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

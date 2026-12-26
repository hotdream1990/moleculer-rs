//! The words after `call`, `dcall`, `emit` and `broadcast`: JSON and flags, as in moleculer-repl.
//!
//! `--a 5 --no-b --c.d x` makes `{"a":5,"b":false,"c":{"d":"x"}}`; `--#key v` is meta;
//! `--$timeout 1000` is a call option; `--@a 5` is a param, as moleculer-cli writes it.

use std::time::{Duration, Instant};

use clap::Args;
use moleculer_rs::{Map, Value};

use crate::tables::parse_json;

/// The trailing words of a command that sends params.
#[derive(Args)]
pub struct Rest {
    /// Params as JSON and/or `--name value` flags, then meta as JSON.
    #[arg(
        value_name = "PARAMS",
        trailing_var_arg = true,
        allow_hyphen_values = true,
        num_args = 0..
    )]
    pub words: Vec<String>,
}

/// Help shared by the commands that send params.
pub const FLAGS_HELP: &str = "\
Params are JSON, flags, or both (flags win):
  --a 5 --b Bob --c --no-d --e.f x   params {a:5, b:\"Bob\", c:true, d:false, e:{f:\"x\"}}
  --#key value                       meta
  --$timeout ms  --$nodeID id  --$retries n  --$groups a,b   options
  --meta JSON  --node ID  --timeout ms  --group NAME         the same, as named flags
  --@name value                      a param, as moleculer-cli writes it
The options of mol (--transporter, --namespace, --wait, ...) may end the line; a param of
such a name is --@name there.";

/// A flag that may or may not carry a file name.
pub type FileFlag = Option<Option<String>>;

/// What the words of a command add up to.
#[derive(Default)]
pub struct Parsed {
    pub params: Value,
    pub meta: Map<String, Value>,
    pub node: Option<String>,
    pub timeout: Option<Duration>,
    pub retries: Option<u32>,
    pub groups: Vec<String>,
    pub broadcast: bool,
    pub save: FileFlag,
    pub load: FileFlag,
}

/// Reads the words: the first JSON word is the params, the second the meta.
pub fn parse(words: &[String]) -> Result<Parsed, String> {
    let mut out = Parsed::default();
    let (mut positional, mut params) = (Vec::new(), Map::new());
    let mut words = words.iter().peekable();
    while let Some(word) = words.next() {
        let Some(flag) = flag_name(word) else {
            positional.push(word.as_str());
            continue;
        };
        let (name, mut value) = match flag.split_once('=') {
            Some((n, v)) => (n, Some(v.to_owned())),
            None => (flag, None),
        };
        // `broadcast` takes only a boolean; a file flag takes a plain word, never JSON.
        let takes = match name {
            "broadcast" | "b" => words
                .peek()
                .is_some_and(|w| matches!(w.as_str(), "true" | "false")),
            n if n.starts_with("no-") => false,
            "save" | "load" => words
                .peek()
                .is_some_and(|w| !w.starts_with(['-', '{', '[', '\'', '"'])),
            _ => words
                .peek()
                .is_some_and(|w| !w.starts_with("--") && flag_name(w).is_none()),
        };
        if value.is_none() && takes {
            value = words.next().cloned();
        }
        out.set(name, value, &mut params)?;
    }
    let mut it = positional.into_iter();
    let base = it.next().map(|w| parse_json(Some(w))).transpose()?;
    if let Some(meta) = it.next() {
        // The meta flags win over the meta word.
        let flags = std::mem::replace(&mut out.meta, object(parse_json(Some(meta))?, "meta")?);
        out.meta.extend(flags);
    }
    if let Some(extra) = it.next() {
        return Err(format!(
            "unexpected `{extra}` after the params and the meta"
        ));
    }
    out.params = match base {
        Some(base) if params.is_empty() => base,
        Some(base) => {
            let mut map = object(base, "params")?;
            map.extend(params);
            Value::Object(map)
        }
        None => Value::Object(params),
    };
    Ok(out)
}

/// `--name` gives `name`; `-g` and `-b` are the short forms of `group` and `broadcast`.
fn flag_name(word: &str) -> Option<&str> {
    match word {
        "-g" => Some("group"),
        "-b" => Some("broadcast"),
        _ => word.strip_prefix("--").filter(|n| !n.is_empty()),
    }
}

impl Parsed {
    fn set(
        &mut self,
        name: &str,
        value: Option<String>,
        params: &mut Map<String, Value>,
    ) -> Result<(), String> {
        let text = value.as_deref();
        if let Some(key) = name.strip_prefix('#') {
            self.meta.insert(key.to_owned(), convert(text));
        } else if let Some(key) = name.strip_prefix('@') {
            put(params, key, convert(text));
        } else if let Some(option) = name.strip_prefix('$') {
            self.option(option, text)?;
        } else if matches!(name, "meta" | "node" | "timeout" | "group" | "broadcast") {
            self.option(name, text)?;
        } else if matches!(name, "save" | "load") {
            let file = Some(text.map(str::to_owned));
            *(if name == "save" {
                &mut self.save
            } else {
                &mut self.load
            }) = file;
        } else if let Some(key) = name.strip_prefix("no-").filter(|_| text.is_none()) {
            put(params, key, Value::Bool(false));
        } else {
            put(params, name, convert(text));
        }
        Ok(())
    }

    fn option(&mut self, name: &str, value: Option<&str>) -> Result<(), String> {
        let need = || value.ok_or(format!("--{name} needs a value"));
        let number = |v: &str| {
            v.parse::<u64>()
                .map_err(|_| format!("--{name}: `{v}` is not a number"))
        };
        match name {
            "meta" => self
                .meta
                .extend(object(parse_json(Some(need()?))?, "meta")?),
            "node" | "nodeID" => self.node = Some(need()?.to_owned()),
            "timeout" => {
                let timeout = Duration::from_millis(number(need()?)?);
                // Waiting for the service adds the timeout to the clock, which panics when
                // the sum does not fit.
                if Instant::now().checked_add(timeout).is_none() {
                    return Err(format!("--{name}: `{}` is too long", need()?));
                }
                self.timeout = Some(timeout);
            }
            "retries" => self.retries = Some(number(need()?)?.try_into().unwrap_or(u32::MAX)),
            "group" | "groups" => self.groups.extend(need()?.split(',').map(str::to_owned)),
            "broadcast" => self.broadcast = value.is_none_or(|v| v != "false"),
            _ => return Err(format!("unknown option --${name}")),
        }
        Ok(())
    }
}

fn object(value: Value, what: &str) -> Result<Map<String, Value>, String> {
    match value {
        Value::Object(map) => Ok(map),
        _ => Err(format!("{what} must be a JSON object")),
    }
}

/// A flag value as moleculer-repl reads it: numbers, `true`, `false` and JSON are typed.
fn convert(text: Option<&str>) -> Value {
    let Some(text) = text else {
        return Value::Bool(true);
    };
    match text {
        "true" => return Value::Bool(true),
        "false" => return Value::Bool(false),
        _ => {}
    }
    if text.starts_with(|c: char| c.is_ascii_digit() || matches!(c, '-' | '+' | '.')) {
        if let Ok(n) = text.parse::<i64>() {
            return n.into();
        }
        if let Ok(n) = text.parse::<u64>() {
            return n.into();
        }
        if let Ok(f) = text.parse::<f64>()
            && f.is_finite()
        {
            return f.into();
        }
    }
    if text.starts_with(['{', '['])
        && let Ok(json) = serde_json::from_str::<Value>(text)
    {
        return json;
    }
    Value::String(text.to_owned())
}

/// Sets `a.b.c` as nested objects; a repeated key makes a list.
fn put(map: &mut Map<String, Value>, path: &str, value: Value) {
    match path.split_once('.') {
        Some((head, tail)) => {
            let child = map
                .entry(head)
                .and_modify(|v| {
                    if !v.is_object() {
                        *v = Value::Object(Map::new());
                    }
                })
                .or_insert_with(|| Value::Object(Map::new()));
            if let Value::Object(inner) = child {
                put(inner, tail, value);
            }
        }
        None => match map.get_mut(path) {
            Some(Value::Array(list)) => list.push(value),
            Some(old) => *old = Value::Array(vec![old.take(), value]),
            None => {
                map.insert(path.to_owned(), value);
            }
        },
    }
}

// Ported from moleculerjs/moleculer src/validators/base.js and fastest-validator 1.19.1: the
// rules any, string, number, boolean, date, object, array, email, enum, equal, forbidden, uuid,
// url, multi, record, tuple, mac, luhn, currency and objectID, with `$$type`, `$$root`,
// `$$strict`, `nullable`, `default`, custom `messages` and the shorthand strings.
// `custom`, `class` and `function` rules, and unknown types, are accepted as `any`.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Map, Value, json};

mod compile;
mod composite;
mod container;
mod date;
mod formats;
mod js;
mod messages;
mod regex;
mod regex_parse;
mod rules;
mod scalar;
mod text;

use crate::{ActionDef, ActionHandler, Context, Error, EventDef, EventHandler, Result};
use messages::fail;

/// One compiled rule.
#[derive(Default)]
struct Rule {
    kind: Kind,
    optional: bool,
    nullable: bool,
    default: Option<Value>,
    /// Custom `messages` of the rule, by error type.
    messages: Option<HashMap<String, String>>,
}

#[derive(Default)]
enum Kind {
    #[default]
    Any,
    Str(text::Str),
    Email(formats::Email),
    Url {
        empty: bool,
    },
    Uuid(formats::Uuid),
    Mac,
    Luhn,
    Currency(Map<String, Value>),
    ObjectId,
    Num(scalar::Num),
    Bool {
        convert: bool,
    },
    Date {
        convert: bool,
    },
    Enum(scalar::EnumRule),
    Equal(scalar::Equal),
    Forbidden {
        remove: bool,
    },
    Obj(container::Obj),
    Arr(container::Arr),
    Tuple(composite::Tuple),
    Record(composite::Record),
    Multi(Vec<Rule>),
}

enum Seg<'a> {
    Root,
    /// A record key: `a.key`.
    Key(&'a str),
    /// An object property: `a.key`, or `a['key.x']` when it is not an identifier.
    Prop(&'a str),
    Idx(usize),
}

/// Where a value is, rendered only when an error needs the field name.
struct Path<'a> {
    up: Option<&'a Path<'a>>,
    seg: Seg<'a>,
}

impl<'a> Path<'a> {
    const ROOT: Path<'static> = Path {
        up: None,
        seg: Seg::Root,
    };

    fn key(&'a self, key: &'a str) -> Path<'a> {
        Path {
            up: Some(self),
            seg: Seg::Key(key),
        }
    }

    fn prop(&'a self, key: &'a str) -> Path<'a> {
        Path {
            up: Some(self),
            seg: Seg::Prop(key),
        }
    }

    fn idx(&'a self, i: usize) -> Path<'a> {
        Path {
            up: Some(self),
            seg: Seg::Idx(i),
        }
    }

    fn is_root(&self) -> bool {
        matches!(self.seg, Seg::Root)
    }

    fn render(&self) -> String {
        let mut segs = Vec::new();
        let mut at = Some(self);
        while let Some(p) = at {
            segs.push(&p.seg);
            at = p.up;
        }
        let mut out = String::new();
        for seg in segs.into_iter().rev() {
            match seg {
                Seg::Root => {}
                Seg::Key(k) if out.is_empty() => out.push_str(k),
                Seg::Key(k) => {
                    out.push('.');
                    out.push_str(k);
                }
                Seg::Prop(k) if out.is_empty() => out.push_str(k),
                Seg::Prop(k) if is_identifier(k) => {
                    out.push('.');
                    out.push_str(k);
                }
                Seg::Prop(k) => {
                    out.push_str("['");
                    out.push_str(k);
                    out.push_str("']");
                }
                Seg::Idx(i) => out.push_str(&format!("[{i}]")),
            }
        }
        out
    }
}

/// `/^[_$a-zA-Z][_$a-zA-Z0-9]*$/`
fn is_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    let start = |c: char| c == '_' || c == '$' || c.is_ascii_alphabetic();
    chars.next().is_some_and(start) && chars.all(|c| start(c) || c.is_ascii_digit())
}

/// Checks `ctx.params` against the action's `params` schema before the handler runs.
pub(crate) fn wrap(handler: ActionHandler, def: &ActionDef) -> ActionHandler {
    let Some(check) = Check::new(def.params.as_ref(), "action", &def.name) else {
        return handler;
    };
    Arc::new(move |mut ctx| match check.run(&mut ctx) {
        Ok(()) => handler(ctx),
        Err(err) => Box::pin(async move { Err(err) }),
    })
}

/// Checks an event's payload against its `params` schema, as Moleculer does for events.
pub(crate) fn wrap_event(handler: EventHandler, def: &EventDef) -> EventHandler {
    let Some(check) = Check::new(def.params.as_ref(), "event", &def.name) else {
        return handler;
    };
    Arc::new(move |mut ctx| match check.run(&mut ctx) {
        Ok(()) => handler(ctx),
        Err(err) => Box::pin(async move { Err(err) }),
    })
}

/// A compiled `params` schema, with the action or event name for its errors.
struct Check {
    rule: Rule,
    field: &'static str,
    name: Arc<str>,
}

impl Check {
    fn new(schema: Option<&Value>, field: &'static str, name: &Arc<str>) -> Option<Arc<Self>> {
        let schema = schema.filter(|s| s.is_object() || s.is_array())?;
        let rule = compile::root(schema);
        let name = name.clone();
        Some(Arc::new(Self { rule, field, name }))
    }

    fn run(&self, ctx: &mut Context) -> Result<()> {
        if ctx.params.is_null() {
            ctx.params = Value::Object(Map::new());
        }
        let mut errors = Vec::new();
        let mut slot = Some(std::mem::take(&mut ctx.params));
        check(&self.rule, &mut slot, &Path::ROOT, None, &mut errors);
        ctx.params = slot.unwrap_or(Value::Null);
        if errors.is_empty() {
            return Ok(());
        }
        for e in &mut errors {
            e["nodeID"] = json!(ctx.node_id);
            e[self.field] = json!(self.name);
        }
        let errors = Some(Value::Array(errors));
        Err(Error::validation("Parameters validation error!", errors))
    }
}

/// Checks one value, `None` being `undefined`: the `required`, `optional`, `nullable` and
/// `default` handling of fastest-validator, then the rule itself on a real value.
fn check(
    rule: &Rule,
    slot: &mut Option<Value>,
    path: &Path,
    parent: Option<&Map<String, Value>>,
    errors: &mut Vec<Value>,
) {
    check_at(rule, slot, path, path, parent, errors)
}

/// `check` for a member of an array, tuple or record: its `required` error names the
/// container (`req`), as fastest-validator does, while other errors name the member.
fn check_at(
    rule: &Rule,
    slot: &mut Option<Value>,
    path: &Path,
    req: &Path,
    parent: Option<&Map<String, Value>>,
    errors: &mut Vec<Value>,
) {
    let forbidden = matches!(rule.kind, Kind::Forbidden { .. });
    match slot {
        None => match &rule.default {
            Some(default) => *slot = Some(default.clone()),
            None if rule.optional || forbidden => {}
            None => fail(rule, errors, "required", req, None, None),
        },
        Some(Value::Null) => match &rule.default {
            Some(default) if !rule.nullable => *slot = Some(default.clone()),
            _ if rule.optional || rule.nullable || forbidden => {}
            _ => fail(rule, errors, "required", req, None, Some(Value::Null)),
        },
        Some(value) => match &rule.kind {
            Kind::Forbidden { remove: true } => *slot = None,
            Kind::Forbidden { remove: false } => {
                fail(rule, errors, "forbidden", path, None, Some(value.clone()))
            }
            _ => inner(rule, value, path, parent, errors),
        },
    }
}

fn inner(
    rule: &Rule,
    value: &mut Value,
    path: &Path,
    parent: Option<&Map<String, Value>>,
    errors: &mut Vec<Value>,
) {
    match &rule.kind {
        Kind::Any | Kind::Forbidden { .. } => {}
        Kind::Str(r) => r.run(rule, value, path, errors),
        Kind::Email(r) => r.run(rule, value, path, errors),
        Kind::Url { empty } => formats::url(rule, *empty, value, path, errors),
        Kind::Uuid(r) => r.run(rule, value, path, errors),
        Kind::Mac | Kind::Luhn | Kind::ObjectId | Kind::Currency(_) => {
            rules::run(rule, value, path, errors)
        }
        Kind::Num(r) => r.run(rule, value, path, errors),
        Kind::Bool { convert } => scalar::boolean(rule, *convert, value, path, errors),
        Kind::Date { convert } => scalar::date(rule, *convert, value, path, errors),
        Kind::Enum(r) => r.run(rule, value, path, errors),
        Kind::Equal(r) => r.run(rule, value, path, parent, errors),
        Kind::Obj(r) => r.run(rule, value, path, errors),
        Kind::Arr(r) => r.run(rule, value, path, parent, errors),
        Kind::Tuple(r) => r.run(rule, value, path, parent, errors),
        Kind::Record(r) => r.run(rule, value, path, errors),
        Kind::Multi(subs) => composite::multi(subs, value, path, parent, errors),
    }
}

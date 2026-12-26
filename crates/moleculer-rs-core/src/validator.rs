//! Parameter validation from a `params` schema, as fastest-validator does it.
//!
//! What differs from fastest-validator:
//!
//! - There are no custom checkers, aliases, `defaults`, global `messages`,
//!   `considerNullAsAValue` or `haltOnFirstError`, and at most 100 errors are kept.
//! - `\p{..}` in a `pattern` knows the General_Category values and a few binary properties, not
//!   scripts; the `v` flag has no set notation. A pattern that backtracks too much counts as
//!   not matching, with a warning in the log.
//! - `date` with `convert` reads numbers, booleans and ISO 8601 strings only, not the other
//!   formats `new Date()` accepts (`2024/01/05`, `March 7, 2024`, RFC 2822, `2024-1-5`). A time
//!   without a zone (`2024-01-05T10:00`) is UTC, where JavaScript uses the server's local time.
//! - Properties are checked by name, not in declaration order (those with `equal` and `field`
//!   last), which shows in the order of the errors and in `expected` of `objectStrict`.
//! - A schema that does not compile fails [`start`](crate::ServiceBroker::start) and
//!   [`add_service`](crate::ServiceBroker::add_service) with a `ServiceSchemaError`, where
//!   Moleculer throws from `createService`.

// Ported from moleculerjs/moleculer src/validators/base.js and fastest-validator 1.19.1: the
// rules any, string, number, boolean, date, object, array, email, enum, equal, forbidden, uuid,
// url, multi, record, tuple, mac, luhn, currency and objectID, with `$$type`, `$$root`,
// `$$strict`, `nullable`, `default`, `label`, custom `messages` and the shorthand strings.
// `custom` is `any`; `function` fails every value (JSON has no functions) and `class` needs a
// JS class, so it does not compile. A schema fastest-validator would refuse to compile is a
// `ServiceSchemaError` of the service, and its handler fails every call with it.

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
mod regex_class;
mod regex_escape;
mod regex_exec;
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
    /// `label`, shown in the messages of the errors it is the field of.
    label: Option<String>,
    /// A `label` that is not a string; as a property label it does not compile.
    label_not_text: bool,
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
    Currency(regex::Regex),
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
    Function,
    Obj(container::Obj),
    Arr(container::Arr),
    Tuple(composite::Tuple),
    Record(composite::Record),
    Multi(Vec<Rule>),
}

#[derive(Clone, Copy)]
enum Seg<'a> {
    Root,
    /// A record key: `a.key`.
    Key(&'a str),
    /// An object property: `a.key`, or `a['key.x']` when it is not an identifier.
    Prop(&'a str),
    Idx(usize),
}

/// Where a value is, rendered only when an error needs the field name.
#[derive(Clone, Copy)]
struct Path<'a> {
    up: Option<&'a Path<'a>>,
    seg: Seg<'a>,
    /// The `label` of the property this is, which fastest-validator hands only to the rules
    /// of object properties and to the root.
    label: Option<&'a str>,
}

impl<'a> Path<'a> {
    fn key(&'a self, key: &'a str) -> Path<'a> {
        Path {
            up: Some(self),
            seg: Seg::Key(key),
            label: None,
        }
    }

    fn prop(&'a self, key: &'a str, label: Option<&'a str>) -> Path<'a> {
        Path {
            up: Some(self),
            seg: Seg::Prop(key),
            label,
        }
    }

    fn idx(&'a self, i: usize) -> Path<'a> {
        Path {
            up: Some(self),
            seg: Seg::Idx(i),
            label: None,
        }
    }

    /// The same place with another label, as the sub-rules of a `multi` and the end of an
    /// object see it.
    fn labelled(&self, label: Option<&'a str>) -> Path<'a> {
        Path { label, ..*self }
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

/// Checks `ctx.params` against the action's `params` schema before the handler runs. A schema
/// that does not compile is kept in `invalid`, the first one winning.
pub(crate) fn wrap(
    handler: ActionHandler,
    def: &ActionDef,
    invalid: &mut Option<Error>,
) -> ActionHandler {
    match Check::new(def.params.as_ref(), "action", &def.name) {
        Ok(None) => handler,
        Ok(Some(check)) => Arc::new(move |mut ctx| match check.run(&mut ctx) {
            Ok(()) => handler(ctx),
            Err(err) => Box::pin(async move { Err(err) }),
        }),
        Err(err) => {
            invalid.get_or_insert_with(|| err.clone());
            Arc::new(move |_| {
                let err = err.clone();
                Box::pin(async move { Err(err) })
            })
        }
    }
}

/// Checks an event's payload against its `params` schema, as Moleculer does for events.
pub(crate) fn wrap_event(
    handler: EventHandler,
    def: &EventDef,
    invalid: &mut Option<Error>,
) -> EventHandler {
    match Check::new(def.params.as_ref(), "event", &def.name) {
        Ok(None) => handler,
        Ok(Some(check)) => Arc::new(move |mut ctx| match check.run(&mut ctx) {
            Ok(()) => handler(ctx),
            Err(err) => Box::pin(async move { Err(err) }),
        }),
        Err(err) => {
            invalid.get_or_insert_with(|| err.clone());
            Arc::new(move |_| {
                let err = err.clone();
                Box::pin(async move { Err(err) })
            })
        }
    }
}

impl Rule {
    /// Whether the rule, or an item of it, reads the object around it (`equal` with a `field`).
    /// Arrays and tuples hand that object on; objects and records give their own.
    fn wants_parent(&self) -> bool {
        match &self.kind {
            Kind::Equal(r) => r.has_field(),
            Kind::Multi(subs) => subs.iter().any(Rule::wants_parent),
            Kind::Arr(r) => r.items.as_deref().is_some_and(Rule::wants_parent),
            Kind::Tuple(r) => r.items.iter().flatten().any(Rule::wants_parent),
            _ => false,
        }
    }
}

/// A compiled `params` schema, with the action or event name for its errors.
struct Check {
    rule: Rule,
    field: &'static str,
    name: Arc<str>,
}

impl Check {
    /// `Err` is what fastest-validator throws when it compiles the schema.
    fn new(
        schema: Option<&Value>,
        field: &'static str,
        name: &Arc<str>,
    ) -> Result<Option<Arc<Self>>, Error> {
        let Some(schema) = schema.filter(|s| s.is_object() || s.is_array()) else {
            return Ok(None);
        };
        let rule = compile::root(schema).map_err(|reason| {
            let message = format!("Invalid params schema of the {field} '{name}': {reason}");
            tracing::error!("{message}");
            Error::service_schema(message, None)
        })?;
        let name = name.clone();
        Ok(Some(Arc::new(Self { rule, field, name })))
    }

    /// The errors of `params`, which are changed in place as fastest-validator changes them.
    fn verify(&self, params: &mut Value) -> Vec<Value> {
        let root = Path {
            up: None,
            seg: Seg::Root,
            label: self.rule.label.as_deref(),
        };
        let mut errors = Vec::new();
        // fastest-validator drops what the root rule returns: only what it changes inside
        // the object or array it was given stays. Other roots are checked on a copy.
        let in_place = match &self.rule.kind {
            Kind::Obj(_) | Kind::Tuple(_) => true,
            Kind::Arr(_) => params.is_array(),
            _ => false,
        };
        if in_place {
            let mut slot = Some(std::mem::take(params));
            check(&self.rule, &mut slot, &root, None, &mut errors);
            *params = slot.unwrap_or(Value::Null);
        } else {
            let mut copy = Some(params.clone());
            check(&self.rule, &mut copy, &root, None, &mut errors);
            // A `multi` hands the object or array on to its sub-rules, which change it in
            // place there (`strict: "remove"`, defaults): keep that, not a replaced root.
            if let (Kind::Multi(_), Some(done)) = (&self.rule.kind, copy)
                && (params.is_object() && done.is_object() || params.is_array() && done.is_array())
            {
                *params = done;
            }
        }
        errors
    }

    fn run(&self, ctx: &mut Context) -> Result<()> {
        if ctx.params.is_null() {
            ctx.params = Value::Object(Map::new());
        }
        let mut errors = self.verify(&mut ctx.params);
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
            Kind::Multi(subs) => composite::multi(subs, slot, path, parent, errors),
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
        Kind::Function => fail(rule, errors, "function", path, None, Some(value.clone())),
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
        Kind::Multi(_) => {}
    }
}

#[cfg(test)]
mod tests;

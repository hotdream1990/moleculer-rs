// The plain-data options of a route given as JSON (the `addRoute` action), read into the
// settings types. Options that are functions in moleculer-web cannot come from JSON.

use std::{sync::Arc, time::Duration};

use moleculer_rs_core::{CallOptions, Error, Map, Value, json};

use crate::{
    etag::Etag,
    multipart::{BusboyConfig, BusboyLimits},
    settings::{
        BodyParsers, Cors, JsonOptions, RateLimit, RawOptions, TextOptions, UrlencodedOptions,
    },
};

pub(crate) type Obj = Map<String, Value>;

/// Options that are functions in moleculer-web.
const FUNCTIONS: [&str; 14] = [
    "use",
    "onBeforeCall",
    "onAfterCall",
    "onError",
    "authentication",
    "authorization",
    "key",
    "StoreFactory",
    "verify",
    "reviver",
    "onFileSizeLimit",
    "onPartsLimit",
    "onFilesLimit",
    "onFieldsLimit",
];

pub(crate) fn invalid(field: &str, message: impl Into<String>) -> Error {
    Error::validation(
        "Parameters validation error!",
        Some(json!([{ "type": "route", "message": message.into(), "field": field }])),
    )
}

/// The object at `field`, which may hold only the `known` keys.
pub(crate) fn object<'a>(field: &str, v: &'a Value, known: &[&str]) -> Result<&'a Obj, Error> {
    let Some(obj) = v.as_object() else {
        return Err(invalid(
            field,
            format!("The '{field}' field must be an object."),
        ));
    };
    match obj.keys().find(|k| !known.contains(&k.as_str())) {
        None => Ok(obj),
        Some(key) if FUNCTIONS.contains(&key.as_str()) => Err(invalid(
            &format!("{field}.{key}"),
            format!(
                "The '{field}.{key}' option is a function, which JSON cannot hold: add the route with GatewayHandle::add_route."
            ),
        )),
        Some(key) => Err(invalid(
            &format!("{field}.{key}"),
            format!("The '{field}.{key}' option is not known or not supported."),
        )),
    }
}

/// A key's value, unless it is missing or `null`.
pub(crate) fn get<'a>(obj: &'a Obj, key: &str) -> Option<&'a Value> {
    obj.get(key).filter(|v| !v.is_null())
}

pub(crate) fn text(field: &str, v: &Value) -> Result<String, Error> {
    v.as_str()
        .map(str::to_owned)
        .ok_or_else(|| invalid(field, format!("The '{field}' field must be a string.")))
}

pub(crate) fn flag(field: &str, v: &Value) -> Result<bool, Error> {
    v.as_bool()
        .ok_or_else(|| invalid(field, format!("The '{field}' field must be a boolean.")))
}

pub(crate) fn uint(field: &str, v: &Value) -> Result<u64, Error> {
    v.as_u64()
        .or_else(|| {
            v.as_f64()
                .filter(|f| *f >= 0.0 && f.fract() == 0.0)
                .map(|f| f as u64)
        })
        .ok_or_else(|| {
            invalid(
                field,
                format!("The '{field}' field must be a positive number."),
            )
        })
}

/// A string, or an array of strings.
pub(crate) fn texts(field: &str, v: &Value) -> Result<Vec<String>, Error> {
    match v {
        Value::String(s) => Ok(vec![s.clone()]),
        Value::Array(items) => items.iter().map(|i| text(field, i)).collect(),
        _ => Err(invalid(
            field,
            format!("The '{field}' field must be a string or an array of strings."),
        )),
    }
}

/// A size as the `bytes` package reads it: a number, or text such as `"100kb"`.
fn bytes(field: &str, v: &Value) -> Result<usize, Error> {
    let bad = || {
        invalid(
            field,
            format!("The '{field}' field must be a size, as 1024 or \"1mb\"."),
        )
    };
    let Value::String(s) = v else {
        return uint(field, v).map(|n| n as usize);
    };
    let s = s.trim().to_ascii_lowercase();
    let split = s.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(s.len());
    let number: f64 = s[..split].trim().parse().map_err(|_| bad())?;
    let unit: f64 = match s[split..].trim() {
        "" | "b" => 1.0,
        "kb" => 1024.0,
        "mb" => 1024.0_f64.powi(2),
        "gb" => 1024.0_f64.powi(3),
        "tb" => 1024.0_f64.powi(4),
        "pb" => 1024.0_f64.powi(5),
        _ => return Err(bad()),
    };
    (number >= 0.0)
        .then_some((number * unit) as usize)
        .ok_or_else(bad)
}

/// `bodyParsers`: `true`, `false`, or `{ json, urlencoded, raw, text }`, each `true`, `false` or
/// the options of the parser.
pub(crate) fn body_parsers(v: &Value) -> Result<BodyParsers, Error> {
    let field = "route.bodyParsers";
    let o = match v {
        Value::Bool(false) => return Ok(BodyParsers::none()),
        Value::Bool(true) | Value::Null => return Ok(BodyParsers::default()),
        v => object(field, v, &["json", "urlencoded", "raw", "text"])?,
    };
    let mut out = BodyParsers::none();
    let common = ["limit", "inflate", "type"];
    let known = |extra: &[&'static str]| [&common[..], extra].concat();
    if let Some(p) = parser(field, o, "json", &known(&["strict"]))? {
        let mut j = JsonOptions::default();
        j.limit = get(&p, "limit")
            .map(|v| bytes("limit", v))
            .transpose()?
            .unwrap_or(j.limit);
        j.strict = get(&p, "strict")
            .map(|v| flag("strict", v))
            .transpose()?
            .unwrap_or(j.strict);
        j.inflate = get(&p, "inflate")
            .map(|v| flag("inflate", v))
            .transpose()?
            .unwrap_or(j.inflate);
        j.types = get(&p, "type").map(|v| texts("type", v)).transpose()?;
        out.json = Some(j);
    }
    if let Some(p) = parser(
        field,
        o,
        "urlencoded",
        &known(&["extended", "parameterLimit"]),
    )? {
        let mut u = UrlencodedOptions::default();
        u.limit = get(&p, "limit")
            .map(|v| bytes("limit", v))
            .transpose()?
            .unwrap_or(u.limit);
        u.extended = get(&p, "extended")
            .map(|v| flag("extended", v))
            .transpose()?
            .unwrap_or(u.extended);
        u.inflate = get(&p, "inflate")
            .map(|v| flag("inflate", v))
            .transpose()?
            .unwrap_or(u.inflate);
        u.types = get(&p, "type").map(|v| texts("type", v)).transpose()?;
        if let Some(v) = get(&p, "parameterLimit") {
            u.parameter_limit = uint("parameterLimit", v)? as usize;
        }
        out.urlencoded = Some(u);
    }
    if let Some(p) = parser(field, o, "raw", &known(&[]))? {
        let mut r = RawOptions::default();
        r.limit = get(&p, "limit")
            .map(|v| bytes("limit", v))
            .transpose()?
            .unwrap_or(r.limit);
        r.inflate = get(&p, "inflate")
            .map(|v| flag("inflate", v))
            .transpose()?
            .unwrap_or(r.inflate);
        r.types = get(&p, "type").map(|v| texts("type", v)).transpose()?;
        out.raw = Some(r);
    }
    if let Some(p) = parser(field, o, "text", &known(&["defaultCharset"]))? {
        let mut t = TextOptions::default();
        t.limit = get(&p, "limit")
            .map(|v| bytes("limit", v))
            .transpose()?
            .unwrap_or(t.limit);
        t.inflate = get(&p, "inflate")
            .map(|v| flag("inflate", v))
            .transpose()?
            .unwrap_or(t.inflate);
        t.types = get(&p, "type").map(|v| texts("type", v)).transpose()?;
        if let Some(v) = get(&p, "defaultCharset") {
            t.default_charset = text("defaultCharset", v)?;
        }
        out.text = Some(t);
    }
    Ok(out)
}

/// The options of one body parser: `None` when it is off, empty when it is on with defaults.
fn parser(field: &str, all: &Obj, name: &str, known: &[&str]) -> Result<Option<Obj>, Error> {
    let field = format!("{field}.{name}");
    match all.get(name) {
        None | Some(Value::Bool(false)) => Ok(None),
        Some(Value::Bool(true) | Value::Null) => Ok(Some(Obj::new())),
        Some(v) => object(&field, v, known).map(|o| Some(o.clone())),
    }
}

/// `callOptions`.
pub(crate) fn call_options(v: &Value) -> Result<CallOptions, Error> {
    let known = [
        "timeout",
        "retries",
        "fallbackResponse",
        "nodeID",
        "meta",
        "requestID",
        "caller",
        "headers",
        "tracking",
    ];
    let o = object("route.callOptions", v, &known)?;
    let map = |key: &str, v: &Value| match v {
        Value::Object(m) => Ok(m.clone()),
        _ => Err(invalid(
            key,
            format!("The '{key}' field must be an object."),
        )),
    };
    let mut c = CallOptions::default();
    if let Some(v) = get(o, "timeout") {
        c.timeout = Some(Duration::from_millis(uint("route.callOptions.timeout", v)?));
    }
    if let Some(v) = get(o, "retries") {
        c.retries = Some(uint("route.callOptions.retries", v)? as u32);
    }
    c.fallback = get(o, "fallbackResponse").cloned().map(Into::into);
    c.node_id = get(o, "nodeID")
        .map(|v| text("route.callOptions.nodeID", v))
        .transpose()?;
    c.meta = get(o, "meta")
        .map(|v| map("route.callOptions.meta", v))
        .transpose()?;
    c.headers = get(o, "headers")
        .map(|v| map("route.callOptions.headers", v))
        .transpose()?;
    c.request_id = get(o, "requestID")
        .map(|v| text("route.callOptions.requestID", v).map(Arc::from))
        .transpose()?;
    c.caller = get(o, "caller")
        .map(|v| text("route.callOptions.caller", v).map(Arc::from))
        .transpose()?;
    c.tracking = get(o, "tracking")
        .map(|v| flag("route.callOptions.tracking", v))
        .transpose()?;
    Ok(c)
}

/// `cors`.
pub(crate) fn cors(v: &Value) -> Result<Cors, Error> {
    let known = [
        "origin",
        "methods",
        "allowedHeaders",
        "exposedHeaders",
        "credentials",
        "maxAge",
    ];
    let o = object("route.cors", v, &known)?;
    let mut c = Cors::new();
    c.origin = get(o, "origin")
        .map(|v| match v {
            Value::String(s) => Ok(crate::settings::Origin::Single(s.clone())),
            v => texts("route.cors.origin", v).map(crate::settings::Origin::List),
        })
        .transpose()?;
    c.methods = get(o, "methods")
        .map(|v| texts("route.cors.methods", v))
        .transpose()?;
    c.allowed_headers = get(o, "allowedHeaders")
        .map(|v| texts("route.cors.allowedHeaders", v))
        .transpose()?;
    c.exposed_headers = get(o, "exposedHeaders")
        .map(|v| texts("route.cors.exposedHeaders", v))
        .transpose()?;
    c.credentials = get(o, "credentials")
        .map(|v| flag("route.cors.credentials", v))
        .transpose()?;
    c.max_age = get(o, "maxAge")
        .map(|v| uint("route.cors.maxAge", v))
        .transpose()?;
    Ok(c)
}

/// `rateLimit`.
pub(crate) fn rate_limit(v: &Value) -> Result<RateLimit, Error> {
    let o = object(
        "route.rateLimit",
        v,
        &["window", "limit", "headers", "trustForwardedFor"],
    )?;
    let mut r = RateLimit::default();
    if let Some(v) = get(o, "window") {
        r.window = Duration::from_millis(uint("route.rateLimit.window", v)?);
    }
    if let Some(v) = get(o, "limit") {
        r.limit = uint("route.rateLimit.limit", v)?;
    }
    if let Some(v) = get(o, "headers") {
        r.headers = flag("route.rateLimit.headers", v)?;
    }
    if let Some(v) = get(o, "trustForwardedFor") {
        r.trust_forwarded_for = flag("route.rateLimit.trustForwardedFor", v)?;
    }
    Ok(r)
}

/// `etag`: `true` or `"weak"`, `"strong"`, `false`.
pub(crate) fn etag(v: &Value) -> Result<Etag, Error> {
    match v {
        Value::Bool(true) => Ok(Etag::Weak),
        Value::Bool(false) => Ok(Etag::Off),
        Value::String(s) if s == "weak" => Ok(Etag::Weak),
        Value::String(s) if s == "strong" => Ok(Etag::Strong),
        _ => Err(invalid(
            "route.etag",
            "The 'route.etag' field must be a boolean, \"weak\" or \"strong\".",
        )),
    }
}

/// `busboyConfig`: `{ limits, empty }`; the buffer sizes of busboy are accepted and ignored.
pub(crate) fn busboy(field: &str, v: &Value) -> Result<BusboyConfig, Error> {
    let o = object(field, v, &["limits", "empty", "highWaterMark", "fileHwm"])?;
    let empty = get(o, "empty")
        .map(|v| flag(&format!("{field}.empty"), v))
        .transpose()?
        .unwrap_or(false);
    let mut c = BusboyConfig {
        empty,
        ..BusboyConfig::default()
    };
    if let Some(v) = get(o, "limits") {
        let field = format!("{field}.limits");
        let known = [
            "fieldNameSize",
            "fieldSize",
            "fields",
            "fileSize",
            "bodySize",
            "files",
            "parts",
            "headerPairs",
        ];
        let l = object(&field, v, &known)?;
        let n = |key: &str| {
            get(l, key)
                .map(|v| uint(&format!("{field}.{key}"), v))
                .transpose()
        };
        c.limits = BusboyLimits {
            files: n("files")?.map(|n| n as usize),
            fields: n("fields")?.map(|n| n as usize),
            parts: n("parts")?.map(|n| n as usize),
            file_size: n("fileSize")?,
            body_size: n("bodySize")?,
            field_size: n("fieldSize")?.map(|n| n as usize),
            field_name_size: n("fieldNameSize")?.map(|n| n as usize),
            header_pairs: n("headerPairs")?.map(|n| n as usize),
        };
    }
    Ok(c)
}

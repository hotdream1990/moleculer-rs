// A route given as JSON, as the `addRoute` action gets it: every plain-data option of a
// moleculer-web route, and an error for any other key.

use std::time::Duration;

use moleculer_rs_core::{Error, Value};

use crate::{
    Compression,
    alias_spec::AliasSpec,
    json_opts::{self as j, Obj, get, invalid, object},
    pattern::{Mask, PathToRegexpOptions},
    settings::{MappingPolicy, RouteConfig},
};

const KEYS: [&str; 19] = [
    "path",
    "name",
    "aliases",
    "pathToRegexpOptions",
    "compression",
    "whitelist",
    "blacklist",
    "mappingPolicy",
    "mergeParams",
    "bodyParsers",
    "callOptions",
    "cors",
    "rateLimit",
    "etag",
    "busboyConfig",
    "autoAliases",
    "camelCaseNames",
    "logging",
    "requestTimeout",
];

/// The route of `opts`; fails for an option that is not known or has the wrong type.
pub(crate) fn route_config(opts: &Obj) -> Result<RouteConfig, Error> {
    let field = "route";
    let whole = Value::Object(opts.clone());
    let o = object(field, &whole, &KEYS)?;
    let text = |key: &str| {
        get(o, key)
            .map(|v| j::text(&format!("route.{key}"), v))
            .transpose()
    };
    let flag = |key: &str| {
        get(o, key)
            .map(|v| j::flag(&format!("route.{key}"), v))
            .transpose()
    };
    let masks = |key: &str| -> Result<Option<Vec<Mask>>, Error> {
        get(o, key)
            .map(|v| match v {
                Value::Array(_) => j::texts(&format!("route.{key}"), v)
                    .map(|l| l.into_iter().map(Mask::from).collect()),
                _ => Err(invalid(
                    &format!("route.{key}"),
                    format!("The 'route.{key}' field must be an array of strings."),
                )),
            })
            .transpose()
    };
    let mut cfg = RouteConfig::new(text("path")?.unwrap_or_default());
    cfg.name = text("name")?;
    cfg.whitelist = masks("whitelist")?;
    cfg.blacklist = masks("blacklist")?;
    cfg.mapping_policy = match text("mappingPolicy")?.as_deref() {
        None => None,
        Some("all") => Some(MappingPolicy::All),
        Some("restrict") => Some(MappingPolicy::Restrict),
        Some(_) => {
            return Err(invalid(
                "route.mappingPolicy",
                "The 'route.mappingPolicy' field must be \"all\" or \"restrict\".",
            ));
        }
    };
    if let Some(v) = get(o, "pathToRegexpOptions") {
        cfg.path_to_regexp_options = path_options(v)?;
    }
    cfg.compression = get(o, "compression").map(compression).transpose()?;
    cfg.merge_params = flag("mergeParams")?.unwrap_or(true);
    cfg.auto_aliases = flag("autoAliases")?.unwrap_or(false);
    cfg.camel_case_names = flag("camelCaseNames")?.unwrap_or(false);
    cfg.logging = flag("logging")?.unwrap_or(true);
    cfg.request_timeout = get(o, "requestTimeout")
        .map(|v| j::uint("route.requestTimeout", v).map(Duration::from_millis))
        .transpose()?;
    if let Some(v) = get(o, "bodyParsers") {
        cfg.body_parsers = j::body_parsers(v)?;
    }
    cfg.call_options = get(o, "callOptions").map(j::call_options).transpose()?;
    cfg.cors = get(o, "cors").map(j::cors).transpose()?;
    cfg.rate_limit = get(o, "rateLimit").map(j::rate_limit).transpose()?;
    cfg.etag = get(o, "etag").map(j::etag).transpose()?;
    if let Some(v) = get(o, "busboyConfig") {
        cfg.busboy_config = j::busboy("route.busboyConfig", v)?;
    }
    if let Some(v) = get(o, "aliases") {
        for (key, value) in as_map(v)? {
            cfg = alias(cfg, key, value)?;
        }
    }
    Ok(cfg)
}

/// `true`, `false` or `{ threshold, brotliQuality, gzipLevel }`.
fn compression(v: &Value) -> Result<Compression, Error> {
    let field = "route.compression";
    if let Value::Bool(on) = v {
        return Ok(match on {
            true => Compression::default(),
            false => Compression::off(),
        });
    }
    let o = object(field, v, &["threshold", "brotliQuality", "gzipLevel"])?;
    let number = |key: &str| {
        get(o, key)
            .map(|v| j::uint(&format!("{field}.{key}"), v))
            .transpose()
    };
    let mut out = Compression::default();
    if let Some(n) = number("threshold")? {
        out = out.threshold(usize::try_from(n).unwrap_or(usize::MAX));
    }
    if let Some(n) = number("brotliQuality")? {
        out = out.brotli_quality(u32::try_from(n).unwrap_or(u32::MAX));
    }
    if let Some(n) = number("gzipLevel")? {
        out = out.gzip_level(u32::try_from(n).unwrap_or(u32::MAX));
    }
    Ok(out)
}

/// `pathToRegexpOptions`, with the names of path-to-regexp 8.
fn path_options(v: &Value) -> Result<PathToRegexpOptions, Error> {
    let field = "route.pathToRegexpOptions";
    let o = object(field, v, &["sensitive", "trailing"])?;
    let mut options = PathToRegexpOptions::default();
    if let Some(v) = get(o, "sensitive") {
        options.sensitive = j::flag(&format!("{field}.sensitive"), v)?;
    }
    if let Some(v) = get(o, "trailing") {
        options.trailing = j::flag(&format!("{field}.trailing"), v)?;
    }
    Ok(options)
}

/// The aliases map; any key is allowed.
fn as_map(v: &Value) -> Result<&Obj, Error> {
    v.as_object().ok_or_else(|| {
        invalid(
            "route.aliases",
            "The 'route.aliases' field must be an object.",
        )
    })
}

/// One alias: an action, an array of strings (the last is the action) or an object.
fn alias(cfg: RouteConfig, key: &str, value: &Value) -> Result<RouteConfig, Error> {
    let field = format!("route.aliases[{key}]");
    let known = [
        "action",
        "type",
        "busboyConfig",
        "path",
        "method",
        "fullPath",
        "only",
        "except",
    ];
    match value {
        Value::String(action) => Ok(cfg.alias(key, action.as_str())),
        Value::Array(_) => {
            let last = j::texts(&field, value)?.pop().unwrap_or_default();
            Ok(cfg.alias(key, last))
        }
        Value::Object(_) => {
            let o = object(&field, value, &known)?;
            let text = |name: &str| {
                get(o, name)
                    .map(|v| j::text(&format!("{field}.{name}"), v))
                    .transpose()
            };
            let mut spec = AliasSpec::action(text("action")?.unwrap_or_default());
            spec.kind = match text("type")?.as_deref() {
                None | Some("call") => None,
                Some("stream") => Some(crate::AliasKind::Stream),
                Some("multipart") => Some(crate::AliasKind::Multipart),
                Some(_) => None,
            };
            spec.method = text("method")?;
            spec.path = text("path")?;
            spec.full_path = text("fullPath")?;
            spec.only = get(o, "only")
                .map(|v| j::texts(&format!("{field}.only"), v))
                .transpose()?;
            spec.except = get(o, "except")
                .map(|v| j::texts(&format!("{field}.except"), v))
                .transpose()?;
            if let Some(v) = get(o, "busboyConfig") {
                spec.busboy = Some(j::busboy(&format!("{field}.busboyConfig"), v)?);
            }
            Ok(cfg.alias_spec(key, spec))
        }
        _ => Err(invalid(
            &field,
            format!("The '{field}' field must be a string, an array or an object."),
        )),
    }
}

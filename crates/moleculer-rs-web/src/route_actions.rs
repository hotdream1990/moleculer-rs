// Ported from moleculer-web's `addRoute` and `removeRoute` actions: routes change at run time.

use std::sync::Arc;

use moleculer_rs_core::{Action, Context, Error, Map, Value, Visibility, json};

use crate::{
    auto_aliases,
    pattern::Mask,
    server::Server,
    settings::{MappingPolicy, RouteConfig},
};

/// `addRoute`: `{ route, toBottom = true }`; answers with the path and name of the route.
pub(crate) fn add(server: &Arc<Server>) -> Action {
    let server = server.clone();
    Action::new("addRoute", move |ctx: Context| {
        let server = server.clone();
        async move {
            let Some(Value::Object(route)) = ctx.params.get("route") else {
                return Err(invalid("route", "object"));
            };
            let to_bottom = match ctx.params.get("toBottom") {
                None | Some(Value::Null) => true,
                Some(Value::Bool(b)) => *b,
                Some(_) => return Err(invalid("toBottom", "boolean")),
            };
            let cfg = route_config(route);
            let (path, name, auto) = (cfg.path.clone(), cfg.name.clone(), cfg.auto_aliases);
            server.gateway.add_route(cfg, to_bottom);
            if auto && let Err(err) = auto_aliases::refresh(&server.gateway, &ctx.broker).await {
                tracing::warn!("Unable to generate the auto aliases: {err}");
            }
            Ok(json!({ "path": path, "name": name }))
        }
    })
    .visibility(Visibility::Public)
}

/// `removeRoute`: `{ name }` or `{ path }`; answers whether a route was removed.
pub(crate) fn remove(server: &Arc<Server>) -> Action {
    let server = server.clone();
    Action::new("removeRoute", move |ctx: Context| {
        let server = server.clone();
        async move {
            let text = |key: &str| match ctx.params.get(key) {
                None | Some(Value::Null) => Ok(None),
                Some(Value::String(s)) => Ok(Some(s.as_str())),
                Some(_) => Err(invalid(key, "string")),
            };
            let (name, path) = (text("name")?, text("path")?);
            Ok(Value::Bool(server.gateway.remove_route(name, path)))
        }
    })
    .visibility(Visibility::Public)
}

fn invalid(field: &str, kind: &str) -> Error {
    Error::validation(
        "Parameters validation error!",
        Some(json!([{
            "type": kind,
            "message": format!("The '{field}' field must be a {kind}."),
            "field": field,
        }])),
    )
}

/// The serializable options of a route; hooks and function aliases need Rust closures.
fn route_config(opts: &Map<String, Value>) -> RouteConfig {
    let text = |key: &str| opts.get(key).and_then(Value::as_str).map(str::to_owned);
    let flag = |key: &str| opts.get(key).and_then(Value::as_bool);
    let list = |key: &str| {
        opts.get(key).and_then(Value::as_array).map(|items| {
            items
                .iter()
                .filter_map(|i| i.as_str().map(Mask::from))
                .collect()
        })
    };
    let mut cfg = RouteConfig::new(text("path").unwrap_or_default());
    cfg.name = text("name");
    cfg.whitelist = list("whitelist");
    cfg.blacklist = list("blacklist");
    cfg.mapping_policy = match text("mappingPolicy").as_deref() {
        Some("all") => Some(MappingPolicy::All),
        Some("restrict") => Some(MappingPolicy::Restrict),
        _ => None,
    };
    cfg.merge_params = flag("mergeParams").unwrap_or(true);
    cfg.auto_aliases = flag("autoAliases").unwrap_or(false);
    cfg.camel_case_names = flag("camelCaseNames").unwrap_or(false);
    cfg.logging = flag("logging").unwrap_or(true);
    if let Some(Value::Object(aliases)) = opts.get("aliases") {
        for (path, action) in aliases {
            if let Some(action) = action.as_str() {
                cfg.aliases.push((path.clone(), action.to_owned()));
            }
        }
    }
    cfg
}

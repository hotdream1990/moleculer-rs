// Ported from moleculer-web's `addRoute` and `removeRoute` actions: routes change at run time.

use std::sync::Arc;

use moleculer_rs_core::{Action, Context, Error, Value, Visibility, json};

use crate::{route_json, server::Server};

/// `Public` lets any node call the actions; else only this node can (`Protected`).
pub(crate) fn visibility(remote: bool) -> Visibility {
    if remote {
        Visibility::Public
    } else {
        Visibility::Protected
    }
}

/// `addRoute`: `{ route, toBottom = true }`; answers with the path and name of the route.
pub(crate) fn add(server: &Arc<Server>, visibility: Visibility) -> Action {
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
            let cfg = route_json::route_config(route)?;
            let (path, name) = (cfg.path.clone(), cfg.name.clone());
            server
                .add_route(cfg, to_bottom, Some(ctx.broker.clone()))
                .await?;
            Ok(json!({ "path": path, "name": name }))
        }
    })
    .visibility(visibility)
}

/// `removeRoute`: `{ name }` or `{ path }`; answers whether a route was removed.
pub(crate) fn remove(server: &Arc<Server>, visibility: Visibility) -> Action {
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
    .visibility(visibility)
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

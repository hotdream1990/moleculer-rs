// Ported from moleculer-web's `listAliases` action.

use std::sync::Arc;

use moleculer_rs_core::{Action, Context, Map, Value};

use crate::server::Server;

/// Whether an action describes the inside of the system: the internal services (`$node.*`,
/// `$services`, ...) give the nodes, addresses, settings and process arguments, and `listAliases`
/// of a gateway gives all its routes with their params. HTTP reaches these only through an alias
/// that names them; behaviour change from moleculer-web, which serves both.
pub(crate) fn describes_system(action: &str) -> bool {
    action.starts_with('$') || action.ends_with(".listAliases")
}

/// The routes of the gateway service. No `rest`, so that `auto_aliases` does not publish it.
pub(crate) fn action(server: &Arc<Server>) -> Action {
    let server = server.clone();
    Action::new("listAliases", move |ctx: Context| {
        let server = server.clone();
        async move {
            let grouping = flag(ctx.params.get("grouping"));
            let schemas = match flag(ctx.params.get("withActionSchema")) {
                true => ctx.call("$node.actions", Value::Object(Map::new())).await?,
                false => Value::Null,
            };
            let router = server.gateway.router();
            let mut groups: Vec<(usize, Vec<Value>)> = Vec::new();
            for alias in &router.aliases {
                let route_path = router.routes[alias.route].path.as_str();
                let mut obj = Map::new();
                obj.insert("actionName".into(), alias.action.clone().into());
                obj.insert("path".into(), alias.path.clone().into());
                obj.insert("fullPath".into(), alias.full.clone().into());
                obj.insert("methods".into(), alias.method.clone().into());
                obj.insert("routePath".into(), route_path.into());
                let def = alias.action.as_deref().and_then(|name| {
                    let list = schemas.as_array()?;
                    let item = list.iter().find(|i| i["name"] == name)?;
                    item.get("action").cloned()
                });
                if let Some(def) = def.filter(|d| !d.is_null()) {
                    obj.insert("action".into(), def);
                }
                match groups.iter_mut().find(|(r, _)| *r == alias.route) {
                    Some((_, list)) if grouping => list.push(obj.into()),
                    _ => groups.push((alias.route, vec![obj.into()])),
                }
            }
            if !grouping {
                return Ok(Value::Array(
                    groups.into_iter().flat_map(|(_, l)| l).collect(),
                ));
            }
            Ok(Value::Array(
                groups
                    .into_iter()
                    .map(|(route, aliases)| {
                        let mut item = Map::new();
                        item.insert("aliases".into(), Value::Array(aliases));
                        item.insert("path".into(), router.routes[route].path.as_str().into());
                        item.into()
                    })
                    .collect(),
            ))
        }
    })
}

/// A boolean param that may arrive as a query string.
fn flag(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => matches!(s.as_str(), "true" | "1" | "on"),
        Some(Value::Number(n)) => n.as_f64() == Some(1.0),
        _ => false,
    }
}

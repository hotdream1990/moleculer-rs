// Ported from moleculer-web `regenerateAutoAliases`: aliases made from the `rest` property of
// the published actions, read from `$node.services`.

use std::{collections::HashSet, sync::Arc, time::Duration};

use moleculer_rs_core::{Context, Event, Result, ServiceBroker, Value, json};

use crate::{
    alias::{Alias, AliasKind, Spec, Target, add_slashes, normalize_path, remove_trailing_slashes},
    gateway::Gateway,
    pattern::any_match,
    router::Route,
    server::Server,
};

/// Most aliases one route gets from the services: the list comes from the peers of the cluster,
/// and every request is matched against each alias.
const MAX_ALIASES: usize = 2000;

/// Most optional groups (`{...}`) in one generated path: each doubles the forms to match, and
/// path-to-regexp's own limit is 256 forms.
const MAX_GROUPS: usize = 4;

/// The `$services.changed` handler: rebuilds the auto aliases, debounced like moleculer-web.
pub(crate) fn event(server: &Arc<Server>, wait: Duration) -> Event {
    let server = server.clone();
    let wait = if wait.is_zero() {
        Duration::from_millis(500)
    } else {
        wait
    };
    Event::new("$services.changed", move |ctx: Context| {
        let server = server.clone();
        async move {
            refresh(&server.gateway, &ctx.broker).await?;
            ctx.broadcast("$api.aliases.regenerated", Value::Null).await
        }
    })
    .debounce(wait)
}

/// Reads the service list and rebuilds the routes of `gateway`.
pub(crate) async fn refresh(gateway: &Gateway, broker: &ServiceBroker) -> Result<()> {
    if !gateway.has_auto_aliases() {
        return Ok(());
    }
    let list = broker
        .call(
            "$node.services",
            json!({ "withActions": true, "grouping": true }),
        )
        .await?;
    gateway.rebuild(&list);
    Ok(())
}

/// The aliases `route` gets from `services`.
pub(crate) fn generate(idx: usize, route: &Route, services: &Value) -> Vec<Alias> {
    let mut out = Vec::new();
    let mut done = HashSet::new();
    'services: for svc in services.as_array().into_iter().flatten() {
        let Some(settings) = svc.get("settings").filter(|s| !s.is_null()) else {
            continue;
        };
        let full_name = svc.get("fullName").and_then(Value::as_str).unwrap_or("");
        if done.contains(full_name) {
            continue;
        }
        let default = full_name.replace('.', "/");
        let bases: Vec<String> = match settings.get("rest") {
            Some(Value::String(s)) => vec![s.clone()],
            Some(Value::Array(list)) => list
                .iter()
                .map(|b| b.as_str().map_or_else(|| default.clone(), str::to_owned))
                .collect(),
            _ => vec![default.clone()],
        };
        let actions = svc.get("actions").and_then(Value::as_object);
        for base in bases {
            let base = add_slashes(&base);
            for def in actions.into_iter().flat_map(|a| a.values()) {
                if out.len() >= MAX_ALIASES {
                    break 'services;
                }
                collect(idx, route, def, &base, &mut out);
            }
        }
        if actions.is_some_and(|a| !a.is_empty()) {
            done.insert(full_name.to_owned());
        }
    }
    if out.len() >= MAX_ALIASES {
        tracing::warn!(
            "Too many aliases for the '{}' route: kept {MAX_ALIASES}",
            route.path
        );
        out.truncate(MAX_ALIASES);
    }
    out
}

fn collect(idx: usize, route: &Route, def: &Value, base: &str, out: &mut Vec<Alias>) {
    let Some(name) = def.get("name").and_then(Value::as_str) else {
        return;
    };
    let rest = match def.get("rest") {
        Some(Value::Null | Value::Bool(false)) | None => return,
        Some(Value::String(s)) if s.is_empty() => return,
        Some(r) => r,
    };
    // The route list of a moleculer-web gateway in the cluster: see `describes_system`.
    if name.ends_with(".listAliases") && rest == "GET /list-aliases" {
        return;
    }
    if def
        .get("visibility")
        .and_then(Value::as_str)
        .is_some_and(|v| v != "published")
    {
        return;
    }
    if route
        .whitelist
        .as_ref()
        .is_some_and(|w| !any_match(w, name))
        || route.blacklist.as_ref().is_some_and(|b| any_match(b, name))
    {
        return;
    }
    let raw = def.get("rawName").and_then(Value::as_str).unwrap_or(name);
    let items = match rest {
        Value::Array(list) => list.iter().collect(),
        one => vec![one],
    };
    for item in items {
        let Some(mut spec) = spec_of(item, raw, base) else {
            continue;
        };
        spec.path = remove_trailing_slashes(&normalize_path(&spec.path)).to_owned();
        if spec.path.matches('{').count() > MAX_GROUPS {
            tracing::warn!("Skipped the alias of the '{name}' action: too many optional groups");
            continue;
        }
        // A peer's `fullPath` must stay under the route, or it could shadow the paths of others.
        if spec.full.as_deref().is_some_and(|f| !under(&route.path, f)) {
            spec.full = None;
        }
        let target = Target::Action(name.to_owned());
        match Alias::new(idx, &route.path, route.match_options, spec, target) {
            Ok(mut alias) => {
                alias.generated = true;
                out.push(alias);
            }
            Err(err) => tracing::warn!("Skipped the alias of the '{name}' action: {err}"),
        }
    }
}

/// Whether `full` is the route path or below it, as the matcher reads paths (ignoring case).
fn under(route_path: &str, full: &str) -> bool {
    let full = normalize_path(&format!("/{full}")).to_lowercase();
    let prefix = route_path.trim_end_matches('/').to_lowercase();
    full == prefix || full.starts_with(&format!("{prefix}/"))
}

/// `"POST /import"`, `"/import"` or `{ method, path, basePath, fullPath, type }`.
fn spec_of(item: &Value, raw: &str, base: &str) -> Option<Spec> {
    match item {
        Value::String(s) => {
            let mut parts = s.split_whitespace();
            let (method, path) = match s.contains(' ') {
                true => (
                    parts.next().unwrap_or("*"),
                    parts.next().unwrap_or_default(),
                ),
                false => ("*", s.as_str()),
            };
            Some(Spec {
                method: method.to_owned(),
                path: format!("{base}{path}"),
                full: None,
                kind: AliasKind::Call,
                hooks: Vec::new(),
                busboy: None,
            })
        }
        Value::Object(o) => {
            let text = |key: &str| o.get(key).and_then(Value::as_str).filter(|s| !s.is_empty());
            Some(Spec {
                method: text("method").unwrap_or("*").to_owned(),
                path: format!(
                    "{}{}",
                    text("basePath").unwrap_or(base),
                    text("path").unwrap_or(raw)
                ),
                full: text("fullPath").map(str::to_owned),
                kind: match text("type") {
                    Some("stream") => AliasKind::Stream,
                    Some("multipart") => AliasKind::Multipart,
                    _ => AliasKind::Call,
                },
                hooks: Vec::new(),
                busboy: None,
            })
        }
        _ => None,
    }
}

//! Reads the services and the aliases of the gateways and writes the `paths`.

use std::collections::{HashMap, HashSet};

use moleculer_rs_core::{Map, Result, ServiceBroker, Value, json};

use crate::{OpenApi, merge, params, routes};

/// Methods of an alias without one (`*`).
const METHODS: [&str; 5] = ["get", "put", "post", "delete", "patch"];
const BODY_METHODS: [&str; 3] = ["put", "post", "patch"];

/// An action, and `settings.openapi` of its service.
struct Target<'a> {
    action: &'a Value,
    service: &'a Value,
    service_name: &'a str,
}

pub(crate) async fn generate(options: &OpenApi, broker: &ServiceBroker) -> Result<Value> {
    let services = broker
        .call(
            "$node.services",
            json!({ "withActions": true, "grouping": true }),
        )
        .await?;
    let mut targets = HashMap::new();
    let mut gateways = Vec::new();
    for svc in services.as_array().into_iter().flatten() {
        let full = svc["fullName"].as_str().unwrap_or_default();
        for (name, action) in svc["actions"].as_object().into_iter().flatten() {
            targets.insert(
                name.as_str(),
                Target {
                    action,
                    service: &svc["settings"]["openapi"],
                    service_name: full,
                },
            );
            if name.strip_prefix(full) == Some(".listAliases") {
                gateways.push((full, &svc["settings"]));
            }
        }
    }
    gateways.sort_by_key(|(name, _)| *name);

    let mut doc = options.document.clone();
    let mut base = merge::Operation::default();
    if options.default_responses {
        base.add(&merge::default_responses());
    }
    base.add(&json!({
        "responses": doc["responses"].clone(),
        "components": doc["components"].clone(),
    }));
    // Declared components stay even when nothing is listed yet.
    let mut components = Map::new();
    merge::merge_components(&mut components, doc["components"].clone());
    if let Some(root) = doc.as_object_mut() {
        root.remove("responses");
        root.remove("components");
    }

    let mut paths: Map<String, Value> = Map::new();
    let mut tags = Vec::new();
    let mut ids = HashSet::new();
    let mut objects = base.tags.clone();
    let mut servers = doc["servers"].as_array().cloned().unwrap_or_default();
    for (gateway, settings) in gateways {
        // The public address of a gateway, `settings.openapi.server` as in the Node.js package.
        let server = &settings["openapi"]["server"];
        if server["url"].is_string() && !servers.contains(server) {
            servers.push(server.clone());
        }
        let list = match broker
            .call(&format!("{gateway}.listAliases"), Value::Object(Map::new()))
            .await
        {
            Ok(list) => list,
            Err(err) => {
                tracing::warn!("no aliases of '{gateway}': {err}");
                continue;
            }
        };
        let mut aliases: Vec<&Value> = list.as_array().into_iter().flatten().collect();
        // The order of the gateway, but an alias for one method wins over `*` on its path.
        aliases.sort_by_key(|a| {
            let any = a["methods"].as_str().is_none_or(|m| m == "*");
            (a["fullPath"].as_str(), any)
        });
        for alias in aliases {
            let Some(action) = alias["actionName"].as_str() else {
                continue;
            };
            let Some(target) = targets.get(action) else {
                continue;
            };
            if target.action["openapi"] == false
                || target.action["visibility"]
                    .as_str()
                    .is_some_and(|v| v != "published")
            {
                continue;
            }
            let Some(route) = routes::config(settings, alias) else {
                continue;
            };
            let (path, path_names) = routes::template(alias["fullPath"].as_str().unwrap_or("/"));
            // OpenAPI has one template per shape: later aliases take the names of the first.
            let shape = shape_of(&path);
            let (path, renamed) = match paths.keys().find(|p| shape_of(p) == shape) {
                Some(first) => (first.clone(), routes::names(first)),
                None => (path, path_names.clone()),
            };
            let method = alias["methods"]
                .as_str()
                .unwrap_or("*")
                .to_ascii_lowercase();
            let methods: Vec<&str> = match method.as_str() {
                "*" => METHODS.to_vec(),
                one => vec![one],
            };
            for method in methods {
                if !paths.get(&path).is_none_or(|p| p[method].is_null()) {
                    tracing::warn!("{method} {path} is listed twice, '{action}' is left out");
                    continue;
                }
                let mut op = base.clone();
                op.add(&settings["openapi"]);
                op.add(&route.route);
                op.add(&route.alias);
                op.add(target.service);
                op.add(&target.action["openapi"]);
                let generated = params::operation(
                    &target.action["params"],
                    &path_names,
                    BODY_METHODS.contains(&method),
                    route.upload,
                );
                let (mut operation, used, declared) =
                    op.finish(generated, action, target.service_name);
                rename(&mut operation, &path_names, &renamed);
                unique_id(&mut operation, method, &mut ids);
                objects.extend(declared);
                merge::merge_components(&mut components, used);
                for name in operation["tags"].as_array().into_iter().flatten() {
                    if !tags.contains(name) {
                        tags.push(name.clone());
                    }
                }
                paths.entry(path.clone()).or_insert_with(|| json!({}))[method] = operation;
            }
        }
    }

    if !servers.is_empty() {
        doc["servers"] = servers.into();
    }
    merge::root_tags(&mut doc, &objects, &tags);
    doc["openapi"] = "3.1.0".into();
    doc["paths"] = Value::Object(paths);
    doc["components"] = Value::Object(components);
    Ok(doc)
}

/// OpenAPI wants every `operationId` once: an action with several paths or methods would
/// repeat its own, so the later ones get the method, then a number.
fn unique_id(operation: &mut Value, method: &str, used: &mut HashSet<String>) {
    let Some(id) = operation["operationId"].as_str().map(str::to_owned) else {
        return;
    };
    let mut next = id.clone();
    let mut n = 1;
    while !used.insert(next.clone()) {
        next = match n {
            1 => format!("{id}_{method}"),
            _ => format!("{id}_{method}_{n}"),
        };
        n += 1;
    }
    operation["operationId"] = next.into();
}

/// The path with its parameter names left out.
fn shape_of(path: &str) -> String {
    let mut inside = false;
    path.chars()
        .filter(|&c| {
            let keep = !inside || c == '}';
            inside = (inside || c == '{') && c != '}';
            keep
        })
        .collect()
}

fn rename(operation: &mut Value, from: &[String], to: &[String]) {
    let Some(parameters) = operation
        .get_mut("parameters")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    // A path parameter the path does not have would make the document invalid.
    let known = |p: &Value| from.iter().any(|name| p["name"] == name.as_str());
    parameters.retain(|p| p["in"] != "path" || known(p));
    for p in parameters.iter_mut().filter(|p| p["in"] == "path") {
        let at = from.iter().position(|name| p["name"] == name.as_str());
        if let Some(new) = at.and_then(|i| to.get(i)) {
            p["name"] = new.as_str().into();
        }
    }
}

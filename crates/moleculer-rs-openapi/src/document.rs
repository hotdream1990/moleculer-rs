//! Reads the services and the aliases of the gateways and writes the `paths`.

use std::collections::HashMap;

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
        aliases.sort_by_key(|a| (a["fullPath"].as_str(), a["methods"].as_str()));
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
                let (operation, used) = op.finish(generated, action, target.service_name);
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
    merge::root_tags(&mut doc, &base.tags, &tags);
    doc["openapi"] = "3.1.0".into();
    doc["paths"] = Value::Object(paths);
    doc["components"] = Value::Object(components);
    Ok(doc)
}

//! fastest-validator `params` as JSON Schema, parameters and request body.

use moleculer_rs_core::{Map, Value, json};

/// The `parameters` and `requestBody` of an operation.
pub(crate) fn operation(
    params: &Value,
    path_names: &[String],
    body: bool,
    upload: Option<&str>,
) -> Map<String, Value> {
    let mut parameters = Vec::new();
    let mut properties = Map::new();
    let mut required = Vec::new();
    let empty = Map::new();
    // `$$root`: the params are one rule, the body itself.
    let root = params["$$root"] == true;
    let fields = params.as_object().filter(|_| !root).unwrap_or(&empty);
    for name in path_names {
        let rule = fields.get(name);
        let mut schema = rule.map_or_else(|| json!({ "type": "string" }), schema);
        let mut p = json!({ "name": name, "in": "path", "required": true });
        move_description(&mut schema, &mut p);
        p["schema"] = schema;
        parameters.push(p);
    }
    for (name, rule) in fields {
        if name.starts_with("$$") || path_names.contains(name) {
            continue;
        }
        let spec = spec(rule);
        if matches!(spec["type"].as_str(), Some("forbidden" | "function")) {
            continue;
        }
        let needed = !optional(rule);
        let mut schema = schema(rule);
        // A place the parameter cannot go to is ignored, so it is still listed.
        let location = (spec["$$oa"]["in"].as_str()).filter(|at| match *at {
            "body" => body,
            other => matches!(other, "query" | "header" | "cookie"),
        });
        if location.map_or(body, |l| l == "body") {
            properties.insert(name.clone(), schema);
            if needed {
                required.push(Value::from(name.as_str()));
            }
            continue;
        }
        let mut p = json!({ "name": name, "in": location.unwrap_or("query"), "required": needed });
        move_description(&mut schema, &mut p);
        // `filter[name]=x`, as the gateway reads nested query strings.
        if p["in"] == "query" && spec["type"] == "object" {
            p["style"] = "deepObject".into();
            p["explode"] = true.into();
        }
        p["schema"] = schema;
        parameters.push(p);
    }

    let mut out = Map::new();
    if !parameters.is_empty() {
        out.insert("parameters".into(), parameters.into());
    }
    let whole = (root && body && upload.is_none()).then(|| {
        let mut rule = params.clone();
        if let Some(rule) = rule.as_object_mut() {
            rule.remove("$$root");
        }
        (schema(&rule), !optional(&rule))
    });
    let required_any = !required.is_empty() || whole.as_ref().is_some_and(|w| w.1);
    let content = match upload {
        Some("stream") => Some(json!({
            "application/octet-stream": { "schema": { "type": "string", "format": "binary" } }
        })),
        Some(_) => {
            let file =
                json!({ "type": "array", "items": { "type": "string", "format": "binary" } });
            properties.insert("file".into(), file);
            Some(
                json!({ "multipart/form-data": { "schema": object(properties, required, false) } }),
            )
        }
        None if body && !properties.is_empty() => {
            let strict = fields.get("$$strict").is_some_and(|s| s == true);
            Some(json!({ "application/json": { "schema": object(properties, required, strict) } }))
        }
        None => whole.map(|(schema, _)| json!({ "application/json": { "schema": schema } })),
    };
    if let Some(content) = content {
        let mut request = json!({ "content": content });
        if required_any || upload == Some("stream") {
            request["required"] = true.into();
        }
        out.insert("requestBody".into(), request);
    }
    out
}

fn move_description(schema: &mut Value, parameter: &mut Value) {
    if let Some(text) = schema.as_object_mut().and_then(|s| s.remove("description")) {
        parameter["description"] = text;
    }
}

fn object(properties: Map<String, Value>, required: Vec<Value>, strict: bool) -> Value {
    let mut schema = json!({ "type": "object", "properties": properties });
    if !required.is_empty() {
        schema["required"] = required.into();
    }
    if strict {
        schema["additionalProperties"] = false.into();
    }
    schema
}

/// A rule as an object: `"string|min:3"`, `{ "$$type": "object|optional", .. }` or itself.
fn spec(rule: &Value) -> Value {
    match rule {
        Value::String(text) => shorthand(text),
        Value::Object(map) => match map.get("$$type").and_then(Value::as_str) {
            Some(ty) => {
                let mut outer = shorthand(ty);
                let mut props = map.clone();
                props.remove("$$type");
                outer["props"] = Value::Object(props);
                outer
            }
            None => rule.clone(),
        },
        _ => json!({}),
    }
}

fn shorthand(text: &str) -> Value {
    let mut parts = text.split('|').map(str::trim);
    let ty = parts.next().unwrap_or_default();
    let mut spec = match ty.strip_suffix("[]") {
        Some(item) => json!({ "type": "array", "items": item }),
        None => json!({ "type": ty }),
    };
    for part in parts {
        match part.split_once(':') {
            Some((key, value)) => {
                let value = value.trim();
                spec[key.trim()] = match (value.parse::<i64>(), value.parse::<f64>()) {
                    (Ok(n), _) => n.into(),
                    (_, Ok(n)) => n.into(),
                    _ if value == "true" || value == "false" => (value == "true").into(),
                    _ => value.into(),
                };
            }
            None => match part.strip_prefix("no-") {
                Some(key) => spec[key] = false.into(),
                None => spec[part] = true.into(),
            },
        }
    }
    spec
}

fn optional(rule: &Value) -> bool {
    if let Value::Array(rules) = rule {
        return rules.iter().all(optional);
    }
    let spec = spec(rule);
    spec["optional"] == true || !spec["default"].is_null()
}

/// The JSON Schema of one rule. `$$oa` keys of a rule are written over what is derived.
pub(crate) fn schema(rule: &Value) -> Value {
    if let Value::Array(rules) = rule {
        return any_of(rules);
    }
    let spec = spec(rule);
    let ty = spec["type"].as_str().unwrap_or_default();
    let string = |format: &str| json!({ "type": "string", "format": format });
    let mut out = match ty {
        "string" => json!({ "type": "string" }),
        "email" => string("email"),
        "url" => string("uri"),
        "uuid" => string("uuid"),
        "date" => string("date-time"),
        "mac" | "luhn" | "currency" => json!({ "type": "string" }),
        "objectID" => json!({ "type": "string", "pattern": "^[0-9a-fA-F]{24}$" }),
        "number" if spec["integer"] == true => json!({ "type": "integer" }),
        "number" => json!({ "type": "number" }),
        "boolean" => json!({ "type": "boolean" }),
        "enum" => json!({ "enum": spec["values"] }),
        "equal" => json!({ "const": spec["value"] }),
        "object" => {
            let props = [&spec["props"], &spec["properties"]]
                .into_iter()
                .find_map(Value::as_object);
            match props {
                Some(props) => {
                    let named = || props.iter().filter(|(name, _)| !name.starts_with("$$"));
                    let required = named()
                        .filter(|(_, rule)| !optional(rule))
                        .map(|(name, _)| Value::from(name.as_str()))
                        .collect();
                    let properties = named().map(|(n, r)| (n.clone(), schema(r))).collect();
                    object(properties, required, spec["strict"] == true)
                }
                None => json!({ "type": "object" }),
            }
        }
        "array" => {
            let mut array = json!({ "type": "array" });
            if !spec["items"].is_null() {
                array["items"] = schema(&spec["items"]);
            }
            if !spec["enum"].is_null() {
                array["items"]["enum"] = spec["enum"].clone();
            }
            if spec["unique"] == true {
                array["uniqueItems"] = true.into();
            }
            array
        }
        "tuple" => match spec["items"].as_array() {
            Some(items) => json!({
                "type": "array",
                "prefixItems": items.iter().map(schema).collect::<Vec<_>>(),
                "minItems": items.len(),
                "maxItems": items.len(),
            }),
            None => json!({ "type": "array" }),
        },
        "record" if !spec["value"].is_null() => {
            json!({ "type": "object", "additionalProperties": schema(&spec["value"]) })
        }
        "record" => json!({ "type": "object" }),
        "multi" => spec["rules"]
            .as_array()
            .map_or_else(|| json!({}), |rules| any_of(rules)),
        _ => json!({}),
    };
    let limits: &[(&str, &str)] = match ty {
        "string" => &[
            ("min", "minLength"),
            ("max", "maxLength"),
            ("length", "minLength"),
            ("length", "maxLength"),
            ("pattern", "pattern"),
            ("enum", "enum"),
        ],
        "number" => &[("min", "minimum"), ("max", "maximum"), ("equal", "const")],
        "array" => &[
            ("min", "minItems"),
            ("max", "maxItems"),
            ("length", "minItems"),
            ("length", "maxItems"),
        ],
        _ => &[],
    };
    for (from, to) in limits {
        // Only the type JSON Schema expects: a RegExp of a Node.js node arrives as `{}`.
        let value = &spec[*from];
        let fits = match *to {
            "pattern" => value.is_string(),
            "enum" => value.is_array(),
            "const" => !value.is_null(),
            _ => value.is_number(),
        };
        if fits {
            out[*to] = value.clone();
        }
    }
    text_rules(ty, &spec, &mut out);
    if spec["positive"] == true {
        out["exclusiveMinimum"] = 0.into();
    }
    if spec["negative"] == true {
        out["exclusiveMaximum"] = 0.into();
    }
    if !spec["default"].is_null() {
        out["default"] = spec["default"].clone();
    }
    if spec["nullable"] == true {
        nullable(&mut out);
    }
    for key in ["description", "$$t"] {
        if let Some(text) = spec[key].as_str() {
            out["description"] = text.into();
        }
    }
    for (key, value) in spec["$$oa"].as_object().into_iter().flatten() {
        if key != "in" {
            out[key.as_str()] = value.clone();
        }
    }
    out
}

/// `anyOf` cannot be empty, so no rules allow anything.
fn any_of(rules: &[Value]) -> Value {
    match rules {
        [] => json!({}),
        _ => json!({ "anyOf": rules.iter().map(schema).collect::<Vec<_>>() }),
    }
}

/// The string checks and `empty: false`. A `pattern` of the rule is kept over these.
fn text_rules(ty: &str, spec: &Value, out: &mut Value) {
    if spec["empty"] == false {
        let min = match ty {
            "string" => "minLength",
            "array" => "minItems",
            _ => return,
        };
        if out[min].is_null() {
            out[min] = 1.into();
        }
    }
    if ty != "string" {
        return;
    }
    let patterns = [
        ("numeric", "^-?[0-9]+(\\.[0-9]+)?$"),
        ("alpha", "^[a-zA-Z]+$"),
        ("alphanum", "^[a-zA-Z0-9]+$"),
        ("alphadash", "^[a-zA-Z0-9_-]+$"),
        ("hex", "^([0-9a-fA-F]{2})+$"),
    ];
    for (rule, pattern) in patterns {
        if spec[rule] == true && out["pattern"].is_null() {
            out["pattern"] = pattern.into();
        }
    }
    if spec["base64"] == true {
        out["contentEncoding"] = "base64".into();
    }
    if !spec["notEqual"].is_null() {
        out["not"] = json!({ "const": spec["notEqual"] });
    }
}

/// Adds `null` to what `schema` allows.
fn nullable(schema: &mut Value) {
    let empty = schema.as_object().is_none_or(Map::is_empty);
    match schema["type"].as_str() {
        Some(ty) if schema["const"].is_null() => {
            schema["type"] = json!([ty, "null"]);
            if let Some(values) = schema.get_mut("enum").and_then(Value::as_array_mut)
                && !values.contains(&Value::Null)
            {
                values.push(Value::Null);
            }
        }
        _ if empty => {}
        _ => *schema = json!({ "anyOf": [schema.take(), { "type": "null" }] }),
    }
}

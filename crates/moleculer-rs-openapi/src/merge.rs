//! Merges the `openapi` objects of an operation, later ones winning.

use moleculer_rs_core::{Map, Value, json};

const JSON: &str = "application/json";

/// The fields of an operation object; `x-` extensions are allowed too. Root keys such as
/// `info` in a gateway's `settings.openapi` are not for an operation.
const FIELDS: [&str; 11] = [
    "tags",
    "summary",
    "description",
    "externalDocs",
    "operationId",
    "parameters",
    "requestBody",
    "callbacks",
    "deprecated",
    "security",
    "servers",
];

/// An operation being collected.
#[derive(Default, Clone)]
pub(crate) struct Operation {
    fields: Map<String, Value>,
    responses: Map<String, Value>,
    components: Map<String, Value>,
    /// Keys set to `false`, so nothing generated brings them back.
    removed: Vec<String>,
    /// Tags given as objects, for the root of the document.
    pub tags: Vec<Value>,
}

impl Operation {
    /// Adds one `openapi` object. `false` removes what came before; anything else that is
    /// not an object is ignored.
    pub fn add(&mut self, fragment: &Value) {
        let Some(map) = fragment.as_object() else {
            return;
        };
        for (key, value) in map {
            match key.as_str() {
                "responses" => merge_entries(&mut self.responses, value),
                "response" => self.add_response(value),
                "components" => merge_components(&mut self.components, value.clone()),
                "tags" => self.add_tags(value),
                _ if *value == false && !matches!(key.as_str(), "deprecated") => {
                    self.fields.remove(key);
                    self.removed.push(key.clone());
                }
                _ if value.is_null() => {}
                _ => {
                    self.removed.retain(|k| k != key);
                    self.fields.insert(key.clone(), value.clone());
                }
            }
        }
    }

    /// `response`: a media type object, or `{ statusCode, type, description, content }`.
    fn add_response(&mut self, spec: &Value) {
        if !spec.is_object() {
            return;
        }
        let kind = spec["type"].as_str().unwrap_or(JSON);
        let (code, response) = if spec["description"].is_null() {
            (
                "200".to_owned(),
                json!({ "description": "", "content": { JSON: spec } }),
            )
        } else {
            let code = match &spec["statusCode"] {
                Value::Null => "200".to_owned(),
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            let mut response = json!({ "description": spec["description"] });
            for key in ["headers", "links"] {
                if !spec[key].is_null() {
                    response[key] = spec[key].clone();
                }
            }
            if !spec["content"].is_null() {
                response["content"] = json!({ kind: spec["content"] });
            }
            (code, response)
        };
        self.responses.insert(code, response);
    }

    /// Names go on the operation, tag objects to the root, `null` drops the ones before.
    fn add_tags(&mut self, tags: &Value) {
        for tag in tags.as_array().into_iter().flatten() {
            let list = self
                .fields
                .entry("tags")
                .or_insert_with(|| Value::Array(Vec::new()));
            let Some(list) = list.as_array_mut() else {
                continue;
            };
            match tag {
                Value::Null => list.clear(),
                Value::String(_) if !list.contains(tag) => list.push(tag.clone()),
                Value::Object(_) => self.tags.push(tag.clone()),
                _ => {}
            }
        }
    }

    /// The operation object and the components it declared. `generated` holds the
    /// `parameters` and `requestBody` made from the alias and the action's `params`.
    pub fn finish(
        mut self,
        mut generated: Map<String, Value>,
        action: &str,
        service: &str,
    ) -> (Value, Value, Vec<Value>) {
        let mut parameters = match generated.remove("parameters") {
            Some(Value::Array(list)) => list,
            _ => Vec::new(),
        };
        let removed = |key: &str| self.removed.iter().any(|k| k == key);
        if removed("parameters") {
            parameters.clear();
        }
        parameters.retain(|p| !(p["in"] == "query" && removed("queryParameters")));
        // `queryParameters` stands for all of them; a path parameter cannot go missing, so
        // only the ones named are replaced.
        if let Some(Value::Array(own)) = self.fields.remove("queryParameters") {
            parameters.retain(|p| p["in"] != "query");
            replace(&mut parameters, own, Some("query"));
        }
        if let Some(Value::Array(own)) = self.fields.remove("pathParameters") {
            replace(&mut parameters, own, Some("path"));
        }
        if let Some(Value::Array(own)) = self.fields.remove("parameters") {
            replace(&mut parameters, own, None);
        }
        if let Some(body) = generated.remove("requestBody")
            && !removed("requestBody")
        {
            self.fields.entry("requestBody").or_insert(body);
        }
        let mut op = self.fields;
        op.retain(|key, _| FIELDS.contains(&key.as_str()) || key.starts_with("x-"));
        op.entry("summary").or_insert_with(|| action.into());
        op.entry("tags").or_insert_with(|| json!([service]));
        if !parameters.is_empty() {
            op.insert("parameters".into(), parameters.into());
        }
        if self.responses.is_empty() {
            self.responses
                .insert("default".into(), json!({ "description": "Response" }));
        }
        // `content` written on top of a `$ref` response replaces the reference.
        for response in self.responses.values_mut() {
            if let Some(map) = response.as_object_mut()
                && map.contains_key("content")
            {
                map.remove("$ref");
                map.entry("description").or_insert_with(|| "".into());
            }
        }
        op.insert("responses".into(), Value::Object(self.responses));
        op.insert("x-moleculer-action".into(), action.into());
        (Value::Object(op), Value::Object(self.components), self.tags)
    }
}

/// Adds the parameters written in an `openapi` object over those of the same name and place.
fn replace(parameters: &mut Vec<Value>, own: Vec<Value>, location: Option<&str>) {
    for mut p in own {
        if !p.is_object() {
            continue;
        }
        if p["$ref"].is_null() {
            if let Some(location) = location {
                p["in"] = location.into();
            }
            if p["in"] == "path" {
                p["required"] = true.into();
            }
            parameters.retain(|g| g["name"] != p["name"] || g["in"] != p["in"]);
            if p["schema"].is_null() && p["content"].is_null() {
                p["schema"] = json!({ "type": "string" });
            }
        }
        parameters.push(p);
    }
}

/// Each entry of `from` replaces the fields it names; `false` removes the entry.
fn merge_entries(into: &mut Map<String, Value>, from: &Value) {
    for (key, value) in from.as_object().into_iter().flatten() {
        match (into.get_mut(key), value) {
            (_, Value::Bool(false)) => {
                into.remove(key);
            }
            (Some(Value::Object(old)), Value::Object(new)) => old.extend(new.clone()),
            _ => {
                into.insert(key.clone(), value.clone());
            }
        }
    }
}

/// `components`: by kind, then by name.
pub(crate) fn merge_components(into: &mut Map<String, Value>, from: Value) {
    for (kind, entries) in from.as_object().into_iter().flatten() {
        let slot = into
            .entry(kind.as_str())
            .or_insert_with(|| Value::Object(Map::new()));
        if let (Some(slot), Some(entries)) = (slot.as_object_mut(), entries.as_object()) {
            slot.extend(entries.clone());
        }
    }
}

/// The `tags` of the document: what it declares, then the objects of operations, then every
/// name in use.
pub(crate) fn root_tags(doc: &mut Value, declared: &[Value], used: &[Value]) {
    let mut tags = doc["tags"].as_array().cloned().unwrap_or_default();
    let named = used.iter().map(|name| json!({ "name": name }));
    for tag in declared.iter().cloned().chain(named) {
        if !tags.iter().any(|t| t["name"] == tag["name"]) {
            tags.push(tag);
        }
    }
    doc["tags"] = tags.into();
}

/// The answers of Moleculer's gateway.
pub(crate) fn default_responses() -> Value {
    let error = |description: &str| {
        json!({
            "description": description,
            "content": { JSON: { "schema": { "$ref": "#/components/schemas/MoleculerError" } } }
        })
    };
    json!({
        "responses": {
            "200": { "description": "Success" },
            "401": { "$ref": "#/components/responses/UnauthorizedError" },
            "422": { "$ref": "#/components/responses/ValidationError" },
            "default": { "$ref": "#/components/responses/ServerError" }
        },
        "components": {
            "schemas": { "MoleculerError": {
                "type": "object",
                "properties": {
                    "name": { "type": "string" },
                    "message": { "type": "string" },
                    "code": { "type": "integer" },
                    "type": { "type": "string" },
                    "data": {}
                }
            } },
            "responses": {
                "UnauthorizedError": error("Not authorized"),
                "ValidationError": error("Invalid parameters"),
                "ServerError": error("Error")
            }
        }
    })
}

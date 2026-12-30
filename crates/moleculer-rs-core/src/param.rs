//! One param of a call as a Rust type, and the replies of calls as Rust types.

use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::{Context, Error, Result, ServiceBroker};

impl Context {
    /// The param `name` as a `T`. A missing or `null` param is `None` for an `Option`, and a
    /// `ValidationError` (422) that names it for any other type, as is a value that does not fit.
    ///
    /// Path and query params of an HTTP request are text, so the text of a number or a boolean
    /// is taken for one where `T` needs it (`"5"` as a `u64`), as `convert: true` does in a
    /// Moleculer schema.
    ///
    /// ```
    /// # use moleculer_rs_core::{Context, Result};
    /// # async fn list(ctx: Context) -> Result<String> {
    /// let name: String = ctx.param("name")?;
    /// let page: Option<u32> = ctx.param("page")?;
    /// # Ok(format!("{name} {page:?}"))
    /// # }
    /// ```
    pub fn param<T: DeserializeOwned>(&self, name: &str) -> Result<T> {
        read(self.params.get(name)).map_err(|reason| {
            let missing = self.params.get(name).is_none_or(Value::is_null);
            let message = match missing {
                true => format!("The '{name}' field is required."),
                false => format!("The '{name}' field is not valid: {reason}."),
            };
            let data = json!([{
                "type": if missing { "required" } else { "invalid" },
                "field": name,
                "message": message,
                "action": self.action,
                "nodeID": self.node_id,
            }]);
            Error::validation(message, Some(data))
        })
    }

    /// [`call`](Self::call) with the reply as a `T`:
    /// `let user: User = ctx.call_as("users.get", json!({ "id": 1 })).await?`.
    pub async fn call_as<T: DeserializeOwned>(
        &self,
        action: &str,
        params: impl Into<Value>,
    ) -> Result<T> {
        reply(action, self.call(action, params).await?)
    }
}

impl ServiceBroker {
    /// [`call`](Self::call) with the reply as a `T`:
    /// `let sum: i64 = broker.call_as("math.add", json!({ "a": 1, "b": 2 })).await?`.
    pub async fn call_as<T: DeserializeOwned>(
        &self,
        action: &str,
        params: impl Into<Value>,
    ) -> Result<T> {
        reply(action, self.call(action, params).await?)
    }
}

fn read<T: DeserializeOwned>(value: Option<&Value>) -> serde_json::Result<T> {
    let value = value.unwrap_or(&Value::Null);
    T::deserialize(value).or_else(|err| {
        let Value::String(text) = value else {
            return Err(err);
        };
        match serde_json::from_str(text) {
            Ok(plain @ (Value::Number(_) | Value::Bool(_))) => T::deserialize(&plain),
            _ => Err(err),
        }
    })
}

pub(crate) fn reply<T: DeserializeOwned>(action: &str, value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|err| {
        let message = format!("The reply of '{action}' does not fit the type asked for: {err}");
        Error::new(message, 500, "INVALID_REPLY")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_becomes_a_number_or_a_boolean_only_where_one_is_needed() {
        let read_as = |v: Value| read::<u64>(Some(&v)).ok();
        assert_eq!(read_as(json!("5")), Some(5));
        assert_eq!(read_as(json!("-5")), None);
        assert_eq!(read_as(json!("five")), None);
        assert_eq!(read::<String>(Some(&json!("5"))).unwrap(), "5");
        assert!(read::<bool>(Some(&json!("true"))).unwrap());
        assert_eq!(read::<Option<u64>>(None).unwrap(), None);
        assert!(read::<u64>(None).is_err());
    }
}

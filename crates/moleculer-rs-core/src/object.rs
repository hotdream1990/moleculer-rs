/// Builds a JSON object like [`json!`](crate::json), but moves each value in. `json!` takes a
/// reference and copies, so a `String` or a whole `Value` put in it is cloned first; here a
/// `String`, an `Option<String>`, a `Vec<Value>` or a nested `object!` goes in as it is.
///
/// ```
/// # use moleculer_rs_core as moleculer_rs;
/// use moleculer_rs::{Value, object};
///
/// let rows: Vec<Value> = vec![object! { "id": "7", "name": Some("Ann".to_string()), "age": 31 }];
/// let reply = object! { "success": true, "data": rows };
/// assert_eq!(reply["data"][0]["name"], "Ann");
/// ```
///
/// Keys are string literals; use `Value::Null` for `null`.
#[macro_export]
macro_rules! object {
    ($($key:literal : $value:expr),* $(,)?) => {{
        #[allow(unused_mut)]
        let mut map = $crate::Map::new();
        $(map.insert(::std::string::String::from($key), $crate::Value::from($value));)*
        $crate::Value::Object(map)
    }};
}

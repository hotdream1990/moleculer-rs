# Errors

Handlers return `moleculer_rs::Result<T>`. Its `Error` has the fields of a Moleculer error (`name`,
`message`, `code`, `type` as `kind`, `data`, `retryable`), so it crosses nodes, Node.js ones too.

## Making errors

```rust,ignore
Error::client("Bad date", "BAD_DATE");            // 400 MoleculerClientError
Error::validation("name is required", None);      // 422 ValidationError
Error::server("Upstream is down");                // 500, retryable
Error::new("Already taken", 409, "TAKEN").with_data(json!({ "field": "email" }));
```

Error classes of your own, as `class NotFoundError extends MoleculerClientError` in JS:

```rust,ignore
use moleculer_rs::error_class;

error_class!(pub NotFoundError, client, 404, "NOT_FOUND");

return Err(NotFoundError::new("No such user"));
```

The caller reads the fields: `if err.code == 404`, `err.kind == "NOT_FOUND"`, `err.name`, `err.data`.

## `?` with other errors

`?` converts `serde_json::Error` only (to a 500). Convert the rest, once per kind of error:

```rust,ignore
trait OrServerError<T> {
    fn or_server_error(self) -> Result<T>;
}

impl<T, E: std::fmt::Display> OrServerError<T> for std::result::Result<T, E> {
    fn or_server_error(self) -> Result<T> {
        self.map_err(|err| {
            tracing::error!(%err, "internal error");
            Error::new("Internal error", 500, "INTERNAL")
        })
    }
}

let text = std::fs::read_to_string(path).or_server_error()?;
```

The message of an error reaches the caller, HTTP clients too: keep internal detail in the log. For sqlx,
`moleculer-rs-sqlx` has `.map_db()`.

## HTTP answers

The gateway uses `code` as the status when it is an error status (400 to 598), else 500, and sends
`{ "name", "message", "code", "type", "data" }` as the body. `on_error`, on the settings or a route,
builds another answer; `None` keeps the default one:

```rust,ignore
use moleculer_rs::web::{ErrorReply, RouteConfig};

let route = RouteConfig::new("/api").on_error(|_req, err| {
    (err.code >= 500).then(|| ErrorReply::json(err.code, &json!({ "error": "try again later" })))
});
```

## Broker hooks

- `BrokerBuilder::error_handler(|err, info| async move { Err(err) })` sees the errors of local actions and
  event handlers; return `Ok(value)` to swallow one.
- `BrokerBuilder::error_regenerator(|err| err)` rewrites errors that come from other nodes.

An error of an event handler is logged, and `emit` still returns `Ok` unless you pass
`EventOptions::default().throw_error(true)` to `emit_with`. Call `init_logging` (feature `logging`) or set
a `tracing` subscriber, or you see nothing.

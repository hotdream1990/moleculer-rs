# moleculer-rs-outbox-sqlx

Transactional outbox for moleculer-rs in Postgres: write a message with your data, deliver it after the commit, with retries.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

- `Delivery::sent().clear([...])` and `Worker::clear_on_skip` clear columns in the `UPDATE` that marks a message. Choose what each is left with: `Clear::null`, `Clear::default_value` (the default `payload` goes back to `{}`), or `Clear::to(column, "''")`.
- With a cron lock, each table has its own job name (`outbox`, else `outbox:<table>`); workers that share a table take `Worker::name`.
- Delivery is at least once. `emit_events` marks a message `sent` when the event is published (and the local listeners succeeded), not when a remote listener processed it, and also when nobody listens. When it must be processed, give the topic a handler that makes a `call`.

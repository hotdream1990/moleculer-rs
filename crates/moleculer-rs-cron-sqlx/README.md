# moleculer-rs-cron-sqlx

Postgres lock for moleculer-rs-cron: each scheduled run goes to one node.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

Job names must be unique among everything that shares the claims table.

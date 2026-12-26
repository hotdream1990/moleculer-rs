# Roadmap

Every release stays wire-compatible with Moleculer 0.15 (protocol v5) and 0.14 (protocol v4). What each version changed is in the `CHANGELOG.md` of its crate.

## Done

- The broker with Moleculer's behaviour: actions, events, hooks, mixins, validation, balancing, fault tolerance, caching, streams, metrics and tracing
- Transporters: NATS, Redis, TCP, MQTT, AMQP 0.9, AMQP 1.0, Kafka; discovery through Redis and etcd
- API gateway like moleculer-web, and an OpenAPI document of it
- 1.x for the core, the macros, the gateway and the NATS, Redis and TCP transporters
- CLI (`mol`), configuration from the environment, documentation site
- Plugin crates on Postgres and beyond: sqlx, cron, outbox, jobs, rate limit, mail, storage

## Next

- 1.x for the plugin crates, once their API has settled
- What users ask for in [issues](https://github.com/hotdream1990/moleculer-rs/issues) and [discussions](https://github.com/hotdream1990/moleculer-rs/discussions)

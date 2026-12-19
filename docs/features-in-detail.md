# Features in detail

The full lists behind the short entries in the [README](../README.md).

## Services

Actions, events (wildcards, groups), versions, action visibility, settings, metadata, mixins, dependencies, lifecycle and action hooks (`before`, `after`, `error`), request and response headers, `ctx.locals`, custom action properties, `$noVersionPrefix`, `$noServiceNamePrefix`, `$secureSettings`, `$dependencyTimeout` and `$cache`, params validation for actions and events with Moleculer's schemas (fastest-validator's rules, options and messages). Services can be added and removed at run time.

## Configuration at run time

`BrokerBuilder::from_env()` reads the variables of `moleculer-runner` (`NODEID`, `NAMESPACE`, `TRANSPORTER` as a URL such as `nats://host:4222`, `SERIALIZER`, `CACHER` as `Memory`, `MemoryLRU` or a `redis://` URL, `REQUESTTIMEOUT`, `CIRCUITBREAKER_ENABLED`, `METRICS`, `TRACING` and more), and `MOL_<PATH>` for any option, so one binary runs with another transporter, cacher or limits without a rebuild.

`MOLECULER_CONFIG=moleculer.config.json` (or `with_config_file`) loads the same options from a JSON file with the names of Moleculer, and the variables win over it.

`SERVICES=users,orders` starts only the services that match (`*` and `!name` work too), all of them when it is not set.

## API gateway

The `web` feature answers as moleculer-web does: routes (also added and removed at run time), aliases (`REST` too), whitelists, params from query, body and path, JSON, form, raw and text bodies, file uploads (`stream:` and `multipart:` aliases), streamed and binary responses, static files, `autoAliases` from the actions' `rest` property, ETag, CORS, rate limits, call hooks and `use` middlewares, HTTPS (client certificates too) and HTTP/2.

## Observability

- **Metrics** with Prometheus, Event (`$metrics.snapshot`), Console, CSV, StatsD and Datadog reporters.
- **Debugging**: `ActionLogger` and `TransitLogger`.
- **Tracing** with Console, Event, Zipkin, NewRelic and Datadog exporters and an OpenTelemetry bridge whose trace and span IDs match the Moleculer Jaeger exporter, so mixed traces join. Span tags are set per broker or per action and event.
- **Logs** go through `tracing`: set levels per module with `RUST_LOG`, as Moleculer's `logLevel` per module.

# Differences from Moleculer JS

The protocol is the same, so Rust and Node.js nodes work in one cluster. The API and some of the tooling
are not. For moving a service over, see [replacing-a-js-service.md](replacing-a-js-service.md).

## Not there

- **Hot reload**, `SERVICEDIR`, `.env` files and `moleculer-runner`: services are compiled in. The variables
  of the runner are read by [`from_env`](environment-variables.md).
- **GraphQL**: there is no counterpart of moleculer-apollo-server.
- **WebSockets** in the gateway (moleculer-web has none either; that is moleculer-io).
- **Tracing exporters** `Jaeger` and the dd-trace based `Datadog`. For Jaeger use the OpenTelemetry bridge,
  `moleculer-rs-otel`. The `Datadog` exporter here is Moleculer's `DatadogSimple`.
- **Loggers** (Pino, Winston, Bunyan, ...): logs go through `tracing`, and any subscriber can take them.
- **Custom serializers and validators**: the serializer is one of JSON, JSONExt, MsgPack and CBOR, and the
  validator can only be turned off. Transporters, cachers, strategies, middlewares and tracing exporters
  are traits you can implement.
- **STAN**, and the 0.14 **Avro, ProtoBuf and Thrift** serializers.
- **`broker.repl()`**: use the [`mol` CLI](../crates/moleculer-rs-cli/README.md) from outside.
- **`broker.getCurrentContext()`**: pass `ctx` on and call with `ctx.call`; `ctx.broker.call` starts a new
  request.

## Works differently

- The gateway in another HTTP server: `Settings::server(false)` and `GatewayHandle::serve` in place of
  moleculer-web's `server: false` and `express()`; see
  [its README](../crates/moleculer-rs-web/README.md#in-a-server-of-your-own).
- Services are `#[service]` blocks or `Service` values, not schema objects. Methods are plain Rust methods.
- Params are JSON values or a struct of yours; results of `call` are JSON values.
- Nothing is logged until you set up a subscriber (`init_logging`, feature `logging`).
- JSON object keys come out in alphabetical order, not in the order written.
- Error classes are declared with [`error_class!`](errors.md).
- Cache keys are built with object keys sorted; when nodes of both kinds share entries is in
  [replacing a JS service](replacing-a-js-service.md).
- The gateway is stricter in a few places; see
  [its README](../crates/moleculer-rs-web/README.md).

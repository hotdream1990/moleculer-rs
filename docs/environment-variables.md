# Environment variables

`BrokerBuilder::from_env()` builds a broker from the environment, with the names moleculer-runner uses. One binary then runs in every environment: only the variables change.

```rust,ignore
use moleculer_rs::{BrokerBuilder, BrokerBuilderEnv, init_logging};

init_logging()?; // feature `logging`
let broker = BrokerBuilder::from_env()?.service(my_service).build();
broker.start().await?;
```

```sh
NAMESPACE=prod
TRANSPORTER=nats://nats:4222
CACHER=redis://redis:6379        # feature `redis-cacher`
```

`.with_env()` applies the variables over what the code has set. For a default in the code that a variable can change, set it first: a setter called after `from_env()` overrides the variable.

```rust,ignore
let broker = BrokerBuilder::default()
    .node_id("api")   // used when NODEID is not set
    .with_env()?
    .build();
```

## Rules

- A nested option is its path in upper case joined by `_`: `circuitBreaker.halfOpenTime` is `CIRCUITBREAKER_HALFOPENTIME`.
- The `MOL_` form, `MOL_CIRCUIT_BREAKER__HALF_OPEN_TIME`, reaches the same option, wins over the plain name, and is logged when it names no option.
- A plain name spelt as after `MOL_`, such as `REQUEST_TIMEOUT` or `NODE_ID`, is not read and is warned about.
- Empty variables are ignored. Booleans are `true`, `false`, `1` or `0`. Lists are comma separated.
- Times are in **milliseconds** unless the table says seconds.
- A value that does not fit its option stops the start with an error that names the variable.
- `MOLECULER_CONFIG=file.json` loads the same options from a JSON file with Moleculer's names; variables win over it.

## Cargo features

Some values need a feature of `moleculer-rs`; without it the error names the feature.

```toml
moleculer-rs = { version = "1", features = ["redis-cacher", "prometheus", "logging"] }
```

`nats` is on by default. The others: `redis`, `redis-tls`, `tcp`, `mqtt`, `amqp`, `amqp10`, `kafka` (and `mqtt-tls`, `amqp-tls`, `amqp10-tls`, `kafka-tls`), `redis-cacher`, `etcd`, `metrics-reporters`, `prometheus`, `tracing-exporters`, `msgpack`, `cbor`, `logging`.

## Node

| Variable | Meaning |
| --- | --- |
| `NODEID` | Node ID; host name and process ID by default |
| `NAMESPACE` | Separates clusters on one broker, and the keys of the cache |
| `SERVICES` | Start only the services that match: `users,orders`, `api*`, `!reports` |
| `INTERNALSERVICES` | `false` leaves out `$node` |
| `VALIDATOR` | `false` turns params validation off |
| `SKIPPROCESSEVENTREGISTRATION` | `true` leaves process signals to the application |
| `SERIALIZER` | `JSON` (default), `JSONExt`, `MsgPack`, `Notepack` (feature `msgpack`), `CBOR` (feature `cbor`) |

## Transporter

| Variable | Meaning |
| --- | --- |
| `TRANSPORTER` | `nats://host:4222`, `redis://host:6379`, `tcp://`, `tcp://host:port/nodeID,...`, `mqtt://`, `amqp://`, `amqp10://`, `kafka://`, or a type name such as `NATS` for its default on `127.0.0.1` |
| `TRANSIT_MAXQUEUESIZE` | Calls waiting for an answer (default 50000) |
| `TRANSIT_MAXCHUNKSIZE` | Bytes of a stream chunk (default 196608) |
| `TRANSIT_DISABLERECONNECT` | `true` does not reconnect |
| `TRANSIT_DISABLEVERSIONCHECK` | `true` accepts other protocol versions |
| `TRANSIT_PROTOCOLVERSION` | `4` or `5` |

Over `amqp://` and `amqp10://` a node handles one request of a queue at a time, as Moleculer JS does. For more, set the transporter
after `from_env`: `.transporter(Amqp::new(url).prefetch(20))`.

## Calls and balancing

| Variable | Meaning |
| --- | --- |
| `REQUESTTIMEOUT` | Timeout of a call; none by default |
| `MAXCALLLEVEL` | Depth of nested calls; `0` is no limit |
| `HEARTBEATINTERVAL` | Seconds (default 10) |
| `HEARTBEATTIMEOUT` | Seconds (default 30) |
| `DEPENDENCYINTERVAL` | Between checks for dependencies (default 1000) |
| `DEPENDENCYTIMEOUT` | Longest wait for dependencies; `0` waits for ever |
| `TRACKING_ENABLED`, `TRACKING_SHUTDOWNTIMEOUT` | Wait for running calls when stopping |
| `DISABLEBALANCER` | `true` lets the transporter balance |
| `REGISTRY_STRATEGY` (or `STRATEGY`) | `RoundRobin` (default), `Random`, `CpuUsage`, `Latency`, `Shard` |
| `REGISTRY_STRATEGYOPTIONS_*` | `SAMPLECOUNT`, `LOWCPUUSAGE`, `LOWLATENCY`, `COLLECTCOUNT`, `PINGINTERVAL` (seconds), `SHARDKEY`, `VNODES`, `RINGSIZE` |
| `REGISTRY_PREFERLOCAL` | `false` also balances to other nodes when the service is local |
| `REGISTRY_STOPDELAY` | Default 100 |

Without `REGISTRY_STRATEGY`, the strategy options change the strategy set in code; they are warned about when it takes none of them.

## Discovery

| Variable | Meaning |
| --- | --- |
| `REGISTRY_DISCOVERER` | `Local` (default), `Redis` or a `redis://` URL (feature `redis`), `Etcd3` or an `etcd3://` URL (feature `etcd`). Needs `TRANSPORTER` |
| `REGISTRY_DISCOVERER_OPTIONS_REDIS`, `_ETCD`, `_FULLCHECK` | Address when the variable above is only a name, and how often all nodes are read |
| `REGISTRY_DISCOVERER_DISABLEHEARTBEATCHECKS` | `true` or `false` |
| `REGISTRY_DISCOVERER_DISABLEOFFLINENODEREMOVING` | `true` or `false` |
| `REGISTRY_DISCOVERER_CLEANOFFLINENODESTIMEOUT` | Seconds (default 600) |

## Fault tolerance

All off by default.

| Variable | Options after the prefix |
| --- | --- |
| `RETRYPOLICY_` | `ENABLED`, `RETRIES`, `DELAY`, `MAXDELAY`, `FACTOR` |
| `CIRCUITBREAKER_` | `ENABLED`, `THRESHOLD`, `WINDOWTIME` (seconds), `MINREQUESTCOUNT`, `HALFOPENTIME` |
| `BULKHEAD_` | `ENABLED`, `CONCURRENCY`, `MAXQUEUESIZE` |

## Cache

| Variable | Meaning |
| --- | --- |
| `CACHER` | `true` or `Memory`, `MemoryLRU`, `Redis` or a `redis://` URL (feature `redis-cacher`; `rediss://` also needs `redis-tls`) |
| `CACHER_OPTIONS_TTL` | Seconds; without it entries have no expiry |
| `CACHER_OPTIONS_MAXPARAMSLENGTH` | Longer keys are cut and end with a hash |
| `CACHER_OPTIONS_MAX` | Entries of `MemoryLRU` (default 1000) |
| `CACHER_OPTIONS_REDIS` | Redis URL when `CACHER=Redis` |
| `CACHER_OPTIONS_PREFIX` | Redis key prefix, instead of `MOL-<namespace>` |
| `CACHER_OPTIONS_PINGINTERVAL` | Redis ping, milliseconds |

The `CACHER_OPTIONS_*` need `CACHER`: without it they are warned about and ignored, and do not change a cacher set in code.

The cacher only serves the actions that are marked to be cached, e.g. `#[action(cache(keys = ["id"], ttl = 60))]`.

## Metrics

| Variable | Meaning |
| --- | --- |
| `METRICS_ENABLED` (or `METRICS`) | `true` turns metrics on; reporters need it |
| `METRICS_REPORTER` | `Console`, `CSV`, `StatsD`, `Datadog` (feature `metrics-reporters`), `Prometheus` (feature `prometheus`) |
| `METRICS_REPORTER_OPTIONS_*` | Shared by the reporters of the list |

| Reporter | Options |
| --- | --- |
| Console | `INTERVAL` (seconds), `COLORS`, `ONLYCHANGES` |
| CSV | `FOLDER`, `DELIMITER`, `ROWDELIMITER`, `MODE` (`metric` or `label`), `INTERVAL` |
| StatsD | `HOST`, `PORT`, `MAXPAYLOADSIZE`, `INTERVAL` |
| Datadog | `HOST`, `BASEURL`, `APIVERSION`, `PATH`, `APIKEY` (or `DATADOG_API_KEY`), `INTERVAL` |
| Prometheus | `HOST`, `PORT`, `PATH`, `BEARERTOKEN`, `METRICNAMEPREFIX`, `METRICNAMESUFFIX` |

All but Prometheus also take `TYPES`, `INCLUDES` and `EXCLUDES`.

## Tracing

| Variable | Meaning |
| --- | --- |
| `TRACING_ENABLED` (or `TRACING`) | `true` turns tracing on |
| `TRACING_SAMPLING_RATE`, `_TRACESPERSECOND`, `_MINPRIORITY` | What is sampled |
| `TRACING_ACTIONS`, `TRACING_EVENTS`, `TRACING_STACKTRACE` | What a span covers and records |
| `TRACING_EXPORTER` | `Console`, `Event`, or `Zipkin`, `Datadog`, `NewRelic` (feature `tracing-exporters`) |
| `TRACING_EXPORTER_OPTIONS_*` | Shared by the exporters of the list |

| Exporter | Options |
| --- | --- |
| Console | `WIDTH`, `GAUGEWIDTH`, `COLORS` |
| Event | `EVENTNAME`, `SENDSTARTSPAN`, `SENDFINISHSPAN`, `BROADCAST`, `GROUPS`, `INTERVAL` (seconds) |
| Zipkin | `BASEURL` (or `ZIPKIN_URL`), `INTERVAL` (seconds) |
| Datadog | `AGENTURL` (or `DD_AGENT_URL`), `INTERVAL` (seconds) |
| NewRelic | `BASEURL` (or `NEW_RELIC_TRACE_API_URL`), `INSERTKEY`, `INTERVAL` (seconds) |

## Logging

Read by `init_logging()` (feature `logging`), not by `from_env()`.

| Variable | Meaning |
| --- | --- |
| `LOGLEVEL` | `trace`, `debug`, `info` (default), `warn`, `error`, `fatal` |
| `RUST_LOG` | Filter per module when `LOGLEVEL` is not set, e.g. `moleculer_rs_core::transit=debug,info` |
| `LOGGER` | `false` prints nothing |
| `LOGFORMAT` | `full` (default) or `json` |
| `LOGCOLORS` | `true`, `false` or `auto`; `NO_COLOR` turns colors off |

## API gateway

The `web` feature reads `PORT` and `IP` for the address to listen on.

## Not read

`SERVICEDIR`, hot reload and `.env` files of moleculer-runner: services are compiled in, and the platform (Docker, Compose, the shell) sets the variables.

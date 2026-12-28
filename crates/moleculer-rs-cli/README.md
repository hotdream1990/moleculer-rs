# moleculer-rs-cli

The `mol` command: a REPL and one-shot commands for any Moleculer cluster (Node.js or Rust), the counterpart of moleculer-repl, plus a project generator.

```sh
cargo install moleculer-rs-cli

mol --transporter nats://127.0.0.1:4222 nodes
mol call math.add '{"a":1,"b":2}'
mol emit user.created '{"id":1}' --group mail
mol bench math.add '{"a":1,"b":2}' --num 5000
mol                      # interactive prompt: mol $
mol init my-service      # new project: a greeter service, an HTTP gateway and a page
```

`mol init` needs no server to run: `cargo run`, then <http://localhost:3000> shows the configuration, nodes and services of the project and calls its actions. The information comes from `/~node`, which answers only the same machine, in debug builds.

Commands: `call`, `dcall`, `emit`, `broadcast`, `nodes`, `services`, `actions`, `events`, `metrics`, `info`, `ping`, `bench`, `repl`, `init`.

Params are JSON, flags as in moleculer-repl, or both:

```sh
mol call math.add --a 5 --b 3                       # {"a":5,"b":3}
mol call users.create --name Bob --no-admin --address.city Hanoi
mol call math.add '{"a":1}' --b 2 --#user bob --$timeout 1000   # --# is meta, --$ is a call option
mol call math.add --load params.json --save result.json
mol emit user.created --id 3 --group mail --broadcast
```

The lists take `-a/--all` (offline ones too), `-d/--details`, `-f/--filter <pattern>`, `-i/--skip-internal`, `-l/--local`, `--json` and `--save [file]`. `metrics [-f <pattern>] [--node <id>]` reads `$node.metrics` of the other nodes. `bench <action> [params]` runs for 5 seconds, or `--time <s>` / `--num <n>`.

In the prompt, `listener add <event> [--group g]`, `listener remove <event>` and `listener list` print the events this node receives; `cls`, `env`, `help [command]` and `exit`, `quit`, `q` work as in moleculer-repl. For history and line editing, run it under `rlwrap mol`.

Global options (before the command, or last): `--transporter` / `-t` (a URL, or a type name: NATS, Redis, MQTT, AMQP, AMQP10, Kafka, TCP; default `nats://127.0.0.1:4222`; env `TRANSPORTER`), `--namespace` (env `NAMESPACE`), `--serializer json|jsonext|msgpack|notepack|cbor` (env `SERIALIZER`), `--protocol-version 4|5` (4 for a Moleculer 0.14 cluster; env `TRANSIT_PROTOCOLVERSION`), `--node-id` (env `NODEID`), `--wait <ms>` (discovery time, default 1000). `mol` reads only these plain variables: `MOL_` variables, `REGISTRY_DISCOVERER`, `TRANSIT_DISABLEVERSIONCHECK` and `MOLECULER_CONFIG` are not read, and it warns when one that matters for joining the cluster is set.

In `call`, `dcall`, `emit` and `broadcast`, the words after the action are params; a global option is read there only when it ends the line, so write `--@namespace x` for a param of that name. `mol` exits with 1 when it cannot connect, when a ping gets no answer and when every call of a bench fails.

# moleculer-rs-cli

The `mol` command: a REPL and one-shot commands for any Moleculer cluster (Node.js or Rust), the counterpart of moleculer-repl, plus a project generator.

```sh
cargo install moleculer-rs-cli

mol --transporter nats://127.0.0.1:4222 nodes
mol call math.add '{"a":1,"b":2}'
mol emit user.created '{"id":1}' --group mail
mol bench math.add '{"a":1,"b":2}' --num 5000
mol                      # interactive prompt: mol $
mol init my-service      # new Cargo project with a sample service
```

Commands: `call`, `dcall`, `emit`, `broadcast`, `nodes`, `services`, `actions`, `events` (`--json` for raw output), `info`, `ping`, `bench`, `repl`, `init`.

Global options: `--transporter` (default `nats://127.0.0.1:4222`; schemes nats, redis, mqtt, amqp, amqp10, kafka, tcp), `--namespace`, `--serializer json|jsonext|msgpack|notepack|cbor`, `--node-id`, `--wait <ms>` (discovery time, default 1000).

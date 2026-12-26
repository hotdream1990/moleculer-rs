# __NAME__

A [moleculer-rs](https://moleculer-rs.dev/getting-started/quick-start/) project. No server is needed to start it:

```sh
cargo run
```

Open <http://localhost:3000>: the page shows the configuration, the nodes and the services, and calls the actions. Or:

```sh
curl http://localhost:3000/api/greeter/welcome/Ann
```

## What is here

- `src/main.rs`: the `greeter` service and the HTTP gateway.
- `public/`: the page. Put your own files here, or delete it together with the `assets` and `node_info` lines of `main.rs`.

The page reads `/~node`, which answers only this machine at `localhost`, and only in a debug build.

## Settings

Environment variables, among them `PORT` (3000), `LOGLEVEL` (`info`) and `TRANSPORTER` (none). With a transporter, processes find each other, Moleculer JS nodes too:

```sh
docker run -d -p 4222:4222 nats
TRANSPORTER=nats://127.0.0.1:4222 cargo run
mol call greeter.welcome '{"name":"Ann"}'   # from another terminal: cargo install moleculer-rs-cli
```

[All the variables](https://moleculer-rs.dev/reference/environment-variables/)

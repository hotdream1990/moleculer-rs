# Python services next to Rust

A Python service can join a moleculer-rs cluster through [moleculerpy](https://pypi.org/project/moleculerpy/), a third-party port of Moleculer. It fits code that is not worth rewriting, such as scrapers or models: keep it in Python, run it as its own service, and call it like any other action.

moleculerpy is a young project that this library does not maintain. What follows was tried on 2026-12-23 with **moleculerpy 0.14.22** over **NATS**. Pin that version and test your own calls before relying on it.

## What worked

- Discovery, and calls in both directions.
- `meta` from Rust to Python.
- A client error raised in Python arrives in Rust with its message, code and type.
- Events in both directions.
- A call timeout.
- JSON and MsgPack (MsgPack needs `pip install msgpack`).
- A Python node that was killed and started again is found again.

Other transporters, streams, `meta` going back to the caller, caching, tracing and a graceful stop of the Python node were not tried.

## Four things to set up

### 1. The Rust side speaks protocol version 4

moleculerpy drops version 5 packets.

```rust
let broker = ServiceBroker::builder()
    .transporter(Nats::new("nats://localhost:4222"))
    .protocol_version(ProtocolVersion::V4)
    .build();
```

Set it on every Rust node of the cluster. Moleculer 0.15 nodes speak version 5: mixing them in needs the version check off on every node ([Compatibility](../README.md#compatibility)). moleculerpy was not tried in such a mixed cluster.

### 2. Run requests at the same time

moleculerpy 0.14.22 handles the requests of one action one after another: five calls of 2 s took 10 s. This patch, applied before the broker starts, brought them to 2 s. It reaches into the library, which is one more reason to pin the version.

```python
import asyncio
from moleculerpy.transporter.nats import NatsTransporter

_handle = NatsTransporter.message_handler
_tasks = set()

async def _concurrent(self, msg):
    task = asyncio.create_task(_handle(self, msg))
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)

NatsTransporter.message_handler = _concurrent
```

Nothing then limits how many requests run at once. Put an `asyncio.Semaphore` around heavy work.

### 3. Keep replies under the NATS limit

NATS refuses a message over its `max_payload` (1 MB by default). The Python node only logs it, and the caller sees a timeout. Return a smaller result, or put large data in storage and return where it is.

### 4. Run without a namespace

moleculerpy 0.14.22 leaves the namespace out of its NATS topics (they always start with `MOL.`). With a namespace on the Rust side, calls to the Python service fail with `SERVICE_NOT_FOUND`. Leave the namespace unset on both sides.

A Python node that is killed hard is only noticed missing when its heartbeat runs out: a call made meanwhile waits until then or until its own timeout. Set a call timeout.

## A service

```python
import asyncio
from moleculerpy import Broker, Context, MoleculerClientError, Service, Settings, action

class Crawler(Service):
    name = "crawler"

    @action()
    async def run(self, ctx: Context):
        if "source" not in ctx.params:
            raise MoleculerClientError("source is required", 400, "NO_SOURCE")
        return {"source": ctx.params["source"], "rows": []}

async def main():
    # Apply the patch above first.
    broker = Broker(id="py-crawler", settings=Settings(transporter="nats://localhost:4222"))
    await broker.register(Crawler())
    await broker.start()
    await asyncio.Event().wait()

asyncio.run(main())
```

From Rust:

```rust
let rows = broker.call("crawler.run", json!({ "source": "example" })).await?;
```

Python calls a Rust action with `await ctx.call("math.add", {"a": 1, "b": 2})`.

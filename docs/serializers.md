# Serializers

The serializer is the format of the packets between nodes. Set it with `.serializer(..)` on the builder or with
`SERIALIZER`, and give **every node of a cluster the same one**.

| `Serializer` | In Moleculer (Node.js) | Feature | What it is for |
|---|---|---|---|
| `Json` (default) | `"JSON"` | | Readable on the wire; the fastest choice here for records of text and small calls. |
| `JsonExt` | `"JSONExt"` | | For JS nodes that send dates, buffers, maps, sets or big integers as JSONExt. The slowest one in Rust. |
| `MsgPack` | `"MsgPack"`, `"Notepack"` | `msgpack` | Smaller packets; the fastest one here for numbers and Buffers. |
| `Cbor` | `"CBOR"` | `cbor` | For clusters that already use CBOR. Faster than JSON on numbers, slower on records of text. |

A call to a service on the same broker is not serialized at all: these costs are paid only between nodes.

With `Cbor`, integers above 32 bits are written as floats, as `cbor-x` does, up to 2^53 - 1; larger ones stay
integers, which a JS node reads as `BigInt`. A JS `Date` arrives as its ISO string.

## Measured

Apple M5 Max, macOS, Node.js 22.23, Moleculer 0.15.2, rustc 1.99.1. All numbers are microseconds, lower is
better. The machine was not idle and a single remote run can be off by much more than the differences between
close columns, so read them as ratios and run it on your own payloads.

The payloads: two integers; 100 records of seven fields (strings, numbers, a boolean, an array); an array of
2,000 floats; and a 64 KiB Buffer.

### Serializer alone (Rust)

Encode and then decode the parameters, without a broker.

| Payload | JSON | JSONExt | MsgPack | CBOR |
|---|--:|--:|--:|--:|
| Two integers | 0.07 | 0.21 | 0.06 | 0.13 |
| 100 records | 28.5 | 88.7 | 28.5 | 55.7 |
| 2,000 floats | 50.7 | 91.9 | 20.2 | 38.4 |
| 64 KiB Buffer | 725 | 1,463 | 693 | 1,225 |

### A remote call over NATS

The time of one call that echoes the payload, one call in flight, median of three runs of 2 s. Both ends are of
the same kind; a call from Node.js to Rust was not measured.

Rust to Rust:

| Payload | JSON | JSONExt | MsgPack | CBOR |
|---|--:|--:|--:|--:|
| Two integers | 53.9 | 57.1 | 52.5 | 55.0 |
| 100 records | 143 | 270 | 137 | 198 |
| 2,000 floats | 181 | 258 | 113 | 151 |
| 64 KiB Buffer | 2,000 | 3,546 | 1,527 | 2,494 |

Node.js to Node.js (`MsgPack` there is its `Notepack` serializer):

| Payload | JSON | JSONExt | Notepack | CBOR |
|---|--:|--:|--:|--:|
| Two integers | 64.1 | 70.9 | 67.2 | 62.8 |
| 100 records | 230 | 724 | 309 | 308 |
| 2,000 floats | 414 | 1,500 | 177 | 135 |
| 64 KiB Buffer | 2,326 | 1,007 | 171 | 180 |

### Buffers

Rust is far behind Node.js on the Buffer. Node.js keeps a Buffer as raw bytes, which MessagePack and CBOR copy
as they are. In Rust the params are a `serde_json::Value`, which has no bytes, so a Buffer is
`{ "type": "Buffer", "data": [..] }` with one number per byte, whatever the serializer. For large binary data,
use a [stream](calling-actions.md#streams) with MessagePack, which keeps its chunks as raw bytes, or pass a
reference to where the data is stored.

## Run it

```sh
./bench/serializers.sh                      # needs Rust, Node.js 22+, npm and nats-server
BENCH_SECS=5 BENCH_ROUNDS=5 ./bench/serializers.sh
```

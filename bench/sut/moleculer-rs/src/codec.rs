//! Serializers alone: the time to encode and then decode one value, without a broker.

use std::{
    hint::black_box,
    time::{Duration, Instant},
};

use moleculer_rs::{Serializer, prelude::*};

const WINDOW: Duration = Duration::from_millis(200);

/// Best of five windows, in microseconds per operation.
fn time(mut op: impl FnMut() -> Result<()>) -> Result<f64> {
    let mut best = f64::MAX;
    for _ in 0..5 {
        let (mut ops, started) = (0u32, Instant::now());
        while started.elapsed() < WINDOW {
            for _ in 0..20 {
                op()?;
            }
            ops += 20;
        }
        best = best.min(started.elapsed().as_secs_f64() * 1e6 / f64::from(ops));
    }
    Ok(best)
}

/// Prints one JSON line: `{ "<serializer>": <µs to encode and decode> }`.
pub(crate) fn run(value: &Value) -> Result<()> {
    let serializers = [
        ("JSON", Serializer::Json),
        ("JSONExt", Serializer::JsonExt),
        #[cfg(feature = "serializers")]
        ("MsgPack", Serializer::MsgPack),
        #[cfg(feature = "serializers")]
        ("CBOR", Serializer::Cbor),
    ];
    let mut out = json!({});
    for (name, serializer) in serializers {
        let bytes = serializer.encode(value)?;
        let encode = time(|| {
            serializer
                .encode(black_box(value))
                .map(|b| drop(black_box(b)))
        })?;
        let decode = time(|| {
            serializer
                .decode::<Value>(black_box(&bytes))
                .map(|v| drop(black_box(v)))
        })?;
        out[name] = json!(encode + decode);
    }
    println!("{out}");
    Ok(())
}

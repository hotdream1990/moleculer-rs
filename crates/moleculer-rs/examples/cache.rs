//! Cached action: the second call is served from the cache until it is cleaned.
//!
//! Run with `cargo run --example cache`.

use std::{
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};

use moleculer_rs::{MemoryCacher, prelude::*};
use serde::Deserialize;

#[derive(Deserialize)]
struct UserParams {
    id: u32,
}

#[derive(Default)]
struct Users {
    runs: AtomicU32,
}

#[service(name = "users")]
impl Users {
    #[action(cache(keys = ["id"], ttl = 30))]
    async fn get(&self, _ctx: Context, p: UserParams) -> Result<Value> {
        let run = self.runs.fetch_add(1, Ordering::Relaxed) + 1;
        Ok(json!({ "id": p.id, "run": run }))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let broker = ServiceBroker::builder()
        .cacher(MemoryCacher::new().ttl(Duration::from_secs(60)))
        .service(Users::default())
        .build();
    broker.start().await?;

    for label in ["first", "second", "after clean"] {
        if label == "after clean" {
            broker
                .cacher()
                .expect("cacher is set")
                .clean(&["users.**"])
                .await?;
        }
        println!(
            "{label}: {}",
            broker.call("users.get", json!({ "id": 1 })).await?
        );
    }
    broker.stop().await
}

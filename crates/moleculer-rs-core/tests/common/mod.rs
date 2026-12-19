//! Waiting for something to happen, not for a fixed time: a slow runner passes, a bug still fails.

use std::{future::Future, time::Duration};

const STEP: Duration = Duration::from_millis(20);
const STEPS: u32 = 250; // about 5 s

/// Polls `check` every 20 ms until it is true; panics after about 5 s.
pub async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..STEPS {
        if check().await {
            return;
        }
        tokio::time::sleep(STEP).await;
    }
    panic!("not within 5 s: {what}");
}

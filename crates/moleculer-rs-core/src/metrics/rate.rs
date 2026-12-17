// Ported from moleculerjs/moleculer src/metrics/rates.js

use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

/// Calls closer than this reuse the last rate.
const MIN_TICK: Duration = Duration::from_secs(1);

/// Smoothed change per minute. Unlike Moleculer there is no timer: it moves forward when read.
pub(super) struct Rate(Mutex<State>);

struct State {
    rate: f64,
    last_value: f64,
    last_tick: Instant,
}

impl Rate {
    pub fn new() -> Self {
        Self(Mutex::new(State {
            rate: 0.0,
            last_value: 0.0,
            last_tick: Instant::now(),
        }))
    }

    /// Rate per minute for the current `value`.
    pub fn get(&self, value: f64) -> f64 {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let elapsed = now.duration_since(s.last_tick);
        if elapsed >= MIN_TICK {
            let per_minute = (value - s.last_value) / elapsed.as_secs_f64() * 60.0;
            let rate = s.rate + (per_minute - s.rate) * 0.5;
            s.rate = if rate.abs() < 0.05 { 0.0 } else { rate };
            s.last_value = value;
            s.last_tick = now;
        }
        s.rate
    }

    /// Forgets the history, like `reset` of Moleculer's `MetricRate`.
    pub fn reset(&self) {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        s.rate = 0.0;
        s.last_value = 0.0;
    }
}

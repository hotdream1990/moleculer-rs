// Ported from moleculerjs/moleculer src/middlewares/circuit-breaker.js

use std::{
    sync::{Mutex, MutexGuard},
    time::{Duration, Instant},
};

use crate::Error;

/// Takes failing endpoints out of balancing for a while, then lets one probe call through.
/// Enable it with [`BrokerBuilder::circuit_breaker`](crate::BrokerBuilder::circuit_breaker), or
/// per action with [`Action::circuit_breaker`](crate::Action::circuit_breaker).
///
/// State changes are broadcast as `$circuit-breaker.opened`, `.half-opened` and `.closed`.
#[derive(Debug, Clone, Copy)]
pub struct CircuitBreaker {
    /// `false` turns it off, e.g. for one action when the broker has it on.
    pub enabled: bool,
    /// Failure rate that trips the circuit, from 0 to 1.
    pub threshold: f64,
    /// Failures are counted over windows of this length.
    pub window_time: Duration,
    /// Calls needed in a window before the circuit can trip.
    pub min_request_count: u32,
    /// How long a tripped circuit stays open before the probe call.
    pub half_open_time: Duration,
    /// Which errors count as failures. Default: code 500 and above.
    pub check: fn(&Error) -> bool,
}

impl Default for CircuitBreaker {
    fn default() -> Self {
        Self {
            enabled: true,
            threshold: 0.5,
            window_time: Duration::from_secs(60),
            min_request_count: 20,
            half_open_time: Duration::from_secs(10),
            check: |err| err.code >= 500,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Closed,
    Open,
    HalfOpen,
    /// The probe call is running.
    HalfOpenWait,
}

struct State {
    mode: Mode,
    since: Instant,
    window: Instant,
    count: u32,
    failures: u32,
}

impl State {
    fn closed(now: Instant) -> Self {
        Self {
            mode: Mode::Closed,
            since: now,
            window: now,
            count: 0,
            failures: 0,
        }
    }
}

/// A state change to broadcast.
pub(crate) struct Change {
    pub event: &'static str,
    /// Failures and calls, when the circuit opened.
    pub stats: Option<(u32, u32)>,
}

/// Circuit of one action endpoint.
pub(crate) struct Circuit(Mutex<State>);

impl Circuit {
    pub fn new() -> Self {
        Self(Mutex::new(State::closed(Instant::now())))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether balancing may pick the endpoint.
    pub fn available(&self, cb: &CircuitBreaker) -> bool {
        let mut s = self.lock();
        match s.mode {
            Mode::Closed | Mode::HalfOpen => true,
            // Open waits for the half-open time; a stuck probe gets the same timeout.
            _ if s.since.elapsed() >= cb.half_open_time => {
                s.mode = Mode::HalfOpen;
                true
            }
            _ => false,
        }
    }

    /// Marks the first call after the half-open time as the probe.
    pub fn enter(&self) -> Option<Change> {
        let mut s = self.lock();
        if s.mode != Mode::HalfOpen {
            return None;
        }
        s.mode = Mode::HalfOpenWait;
        s.since = Instant::now();
        Some(Change {
            event: "$circuit-breaker.half-opened",
            stats: None,
        })
    }

    /// Records the result of a call.
    pub fn record(&self, cb: &CircuitBreaker, failed: bool) -> Option<Change> {
        let mut s = self.lock();
        let now = Instant::now();
        if now.duration_since(s.window) >= cb.window_time {
            (s.window, s.count, s.failures) = (now, 0, 0);
        }
        s.count += 1;
        if !failed && s.mode == Mode::HalfOpenWait {
            *s = State::closed(now);
            return Some(Change {
                event: "$circuit-breaker.closed",
                stats: None,
            });
        }
        s.failures += u32::from(failed);
        let rate = f64::from(s.failures) / f64::from(s.count);
        if s.mode == Mode::Open || s.count < cb.min_request_count || rate < cb.threshold {
            return None;
        }
        (s.mode, s.since) = (Mode::Open, now);
        Some(Change {
            event: "$circuit-breaker.opened",
            stats: Some((s.failures, s.count)),
        })
    }
}

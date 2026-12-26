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
///
/// The breaker counts the calls made from this node; requests from other nodes are not counted
/// or refused by it, unlike in Moleculer. A call to a remote node that times out counts as a
/// failure, except when the deadline of a parent request cut it short.
///
/// `#[non_exhaustive]`: build it with `CircuitBreaker::default()` and the setters, or assign a
/// public field on a value. A struct literal, or `..Default::default()`, does not compile
/// outside this crate.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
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

impl CircuitBreaker {
    /// Turns the breaker on or off, e.g. for one action when the broker has it on. Default: on.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Sets the failure rate that trips the circuit, from 0 to 1. Default: 0.5.
    pub fn threshold(mut self, threshold: f64) -> Self {
        self.threshold = threshold;
        self
    }

    /// Sets the length of the windows failures are counted over. Default: 60 s.
    pub fn window_time(mut self, window_time: Duration) -> Self {
        self.window_time = window_time;
        self
    }

    /// Sets the calls needed in a window before the circuit can trip. Default: 20.
    pub fn min_request_count(mut self, min_request_count: u32) -> Self {
        self.min_request_count = min_request_count;
        self
    }

    /// Sets how long a tripped circuit stays open before the probe call. Default: 10 s.
    pub fn half_open_time(mut self, half_open_time: Duration) -> Self {
        self.half_open_time = half_open_time;
        self
    }

    /// Sets which errors count as failures. Default: code 500 and above.
    pub fn check(mut self, check: fn(&Error) -> bool) -> Self {
        self.check = check;
        self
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
    /// Bumped when the half-open timer is armed or the circuit closes, so stale timers do nothing.
    timer: u64,
    window: Instant,
    count: u32,
    failures: u32,
}

impl State {
    fn closed(now: Instant, timer: u64) -> Self {
        Self {
            mode: Mode::Closed,
            timer,
            window: now,
            count: 0,
            failures: 0,
        }
    }
}

/// A state change to broadcast, and a half-open timer to arm.
pub(crate) struct Change {
    /// Event to broadcast; none when only the timer is armed.
    pub event: Option<&'static str>,
    /// Failures and calls, when the circuit opened.
    pub stats: Option<(u32, u32)>,
    /// Arm the half-open timer; hand this back to [`Circuit::half_open`] when it fires.
    pub timer: Option<u64>,
}

/// Circuit of one action endpoint.
pub(crate) struct Circuit(Mutex<State>);

impl Circuit {
    pub fn new() -> Self {
        Self(Mutex::new(State::closed(Instant::now(), 0)))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether balancing may pick the endpoint.
    pub fn available(&self) -> bool {
        matches!(self.lock().mode, Mode::Closed | Mode::HalfOpen)
    }

    /// Marks the first call after the half-open timer as the probe. A probe that never
    /// answers is released by a new timer.
    pub fn enter(&self) -> Option<Change> {
        let mut s = self.lock();
        if s.mode != Mode::HalfOpen {
            return None;
        }
        s.mode = Mode::HalfOpenWait;
        s.timer += 1;
        Some(Change {
            event: None,
            stats: None,
            timer: Some(s.timer),
        })
    }

    /// The half-open timer armed as `timer` fired.
    pub fn half_open(&self, timer: u64) -> Option<Change> {
        let mut s = self.lock();
        if s.timer != timer || !matches!(s.mode, Mode::Open | Mode::HalfOpenWait) {
            return None;
        }
        s.mode = Mode::HalfOpen;
        s.timer += 1;
        Some(Change {
            event: Some("$circuit-breaker.half-opened"),
            stats: None,
            timer: None,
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
            *s = State::closed(now, s.timer + 1);
            return Some(Change {
                event: Some("$circuit-breaker.closed"),
                stats: None,
                timer: None,
            });
        }
        s.failures += u32::from(failed);
        let rate = f64::from(s.failures) / f64::from(s.count);
        if s.mode == Mode::Open || s.count < cb.min_request_count || rate < cb.threshold {
            return None;
        }
        s.mode = Mode::Open;
        s.timer += 1;
        Some(Change {
            event: Some("$circuit-breaker.opened"),
            stats: Some((s.failures, s.count)),
            timer: Some(s.timer),
        })
    }
}

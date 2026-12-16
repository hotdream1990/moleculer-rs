// Ported from moleculerjs/moleculer src/strategies/round-robin.js and random.js

use std::sync::atomic::{AtomicUsize, Ordering};

/// Picks one endpoint when several can serve a request.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Strategy {
    /// Takes endpoints in turn.
    #[default]
    RoundRobin,
    /// Takes a random endpoint.
    Random,
}

impl Strategy {
    pub(crate) fn select(self, len: usize, counter: &AtomicUsize) -> usize {
        match self {
            Self::RoundRobin => counter.fetch_add(1, Ordering::Relaxed) % len,
            Self::Random => fastrand::usize(..len),
        }
    }
}

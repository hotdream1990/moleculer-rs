//! Fault tolerance: retry, circuit breaker, bulkhead. Fallbacks live in the call path.

mod breaker;
mod bulkhead;
mod info;
mod metrics;
mod retry;

pub use breaker::CircuitBreaker;
pub(crate) use breaker::{Change, Circuit};
pub use bulkhead::Bulkhead;
pub(crate) use metrics::FaultMetrics;
pub use retry::RetryPolicy;

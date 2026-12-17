// Ported from moleculerjs/moleculer src/middlewares/retry.js

use std::time::Duration;

use crate::Error;

/// Retries failed calls with exponential backoff, picking the endpoint again each time.
/// Enable it with [`BrokerBuilder::retry_policy`](crate::BrokerBuilder::retry_policy), or per
/// action with [`Action::retry_policy`](crate::Action::retry_policy).
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    /// `false` turns it off, e.g. for one action when the broker has it on.
    pub enabled: bool,
    /// Retries after the first attempt. [`CallOptions::retries`](crate::CallOptions::retries)
    /// overrides it per call.
    pub retries: u32,
    /// Delay before the first retry.
    pub delay: Duration,
    /// Upper bound of the delay.
    pub max_delay: Duration,
    /// Delay multiplier between retries.
    pub factor: f64,
    /// Which errors to retry. Default: the retryable ones.
    pub check: fn(&Error) -> bool,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            retries: 5,
            delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(1),
            factor: 2.0,
            check: |err| err.retryable,
        }
    }
}

impl RetryPolicy {
    /// Delay before retry number `attempt`, starting at 1.
    pub(crate) fn backoff(&self, attempt: u32) -> Duration {
        let exp = i32::try_from(attempt.saturating_sub(1)).unwrap_or(i32::MAX);
        Duration::try_from_secs_f64(self.delay.as_secs_f64() * self.factor.powi(exp))
            .map_or(self.max_delay, |delay| delay.min(self.max_delay))
    }
}

// Ported from moleculerjs/moleculer src/middlewares/retry.js

use std::time::Duration;

use crate::Error;

/// Retries failed calls with exponential backoff, picking the endpoint again each time.
/// Enable it with [`BrokerBuilder::retry_policy`](crate::BrokerBuilder::retry_policy), or per
/// action with [`Action::retry_policy`](crate::Action::retry_policy).
///
/// A call that sends a stream ([`CallOptions::stream`](crate::CallOptions::stream)) is never
/// retried: the stream can be read only once.
///
/// `#[non_exhaustive]`: build it with `RetryPolicy::default()` and the setters, or assign a
/// public field on a value. A struct literal, or `..Default::default()`, does not compile
/// outside this crate.
///
/// ```
/// use std::time::Duration;
/// use moleculer_rs_core::RetryPolicy;
///
/// let policy = RetryPolicy::default()
///     .retries(3)
///     .delay(Duration::from_millis(50))
///     .max_delay(Duration::from_secs(2));
/// assert_eq!(policy.retries, 3);
/// ```
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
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
    /// Turns the policy on or off, e.g. for one action when the broker has it on. Default: on.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Sets the retries after the first attempt. Default: 5.
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = retries;
        self
    }

    /// Sets the delay before the first retry. Default: 100 ms.
    pub fn delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    /// Sets the upper bound of the delay. Default: 1 s.
    pub fn max_delay(mut self, max_delay: Duration) -> Self {
        self.max_delay = max_delay;
        self
    }

    /// Sets the delay multiplier between retries. Default: 2.
    pub fn factor(mut self, factor: f64) -> Self {
        self.factor = factor;
        self
    }

    /// Sets which errors to retry. Default: the retryable ones.
    pub fn check(mut self, check: fn(&Error) -> bool) -> Self {
        self.check = check;
        self
    }

    /// Delay before retry number `attempt`, starting at 1.
    pub(crate) fn backoff(&self, attempt: u32) -> Duration {
        let exp = i32::try_from(attempt.saturating_sub(1)).unwrap_or(i32::MAX);
        Duration::try_from_secs_f64(self.delay.as_secs_f64() * self.factor.powi(exp))
            .map_or(self.max_delay, |delay| delay.min(self.max_delay))
    }
}

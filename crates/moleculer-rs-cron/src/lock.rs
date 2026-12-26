use std::{future::Future, pin::Pin};

use moleculer_rs_core::Result;

/// The future of a [`CronLock`] call.
pub type LockFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Lets one node run each scheduled run when several nodes have the job. Before a run, a node
/// calls [`claim`](Self::claim) with the job and the slot of the run; the node that gets `true`
/// runs, the others skip it.
///
/// For a cron expression the slot is the scheduled time in epoch milliseconds, the same on every
/// node. For an interval it is the epoch time of the run divided by the period, minus one, so two
/// nodes whose timers are less than a period apart share a slot, but a run may be doubled or missed
/// at the edge. The slot of a [`run_on_start`](crate::Job::run_on_start) run of a cron expression
/// is the start of the current minute, plus 1 ms.
pub trait CronLock: Send + Sync {
    /// Whether this node takes the run `slot` of `job`. An error skips the run.
    fn claim<'a>(&'a self, job: &'a str, slot: u64) -> LockFuture<'a, Result<bool>>;
}

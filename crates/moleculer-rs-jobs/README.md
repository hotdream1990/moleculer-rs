# moleculer-rs-jobs

Tracked background tasks with an id that any node can ask about: status, progress, result and cancellation.

This is a task store, not a queue: work runs at once on the node that starts it, and nothing is queued or retried.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs` and `use moleculer_rs_jobs`.

# moleculer-rs-cron

Background jobs on an interval or a cron schedule, tied to the life cycle of a moleculer-rs service. A cron schedule is in UTC, or in the time zone of the job.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

- With jobs that use a database pool or another mixin, mix the cron in first, `.mixin(cron.service()).mixin(pg.service())`: the pool then opens before the jobs and closes after them. A `run_on_start` run waits for the broker to have started.
- With a `CronLock` a startup run goes to one node; for a cron expression, nodes that start within the same minute share it.

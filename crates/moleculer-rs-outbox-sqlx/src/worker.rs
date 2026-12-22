// Takes the messages that are due, hands each to its handler and records what came of it.
// The SQL here is built with `format!` from the table and column names, which `identifier`
// accepted as plain identifiers when they were configured, and every value is a bind: that is
// why it is given to sqlx as `AssertSqlSafe`.

use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use moleculer_rs_core::{BoxFuture, Error, Result, Service, ServiceBroker};
use moleculer_rs_cron::{Cron, Job};
use moleculer_rs_sqlx::{DbResultExt, sqlx};
use sqlx::Row;

use crate::{
    columns::Columns,
    delivery::{Clear, Delivery, Message, Outcome},
    outbox::Outbox,
};

/// Finished messages are deleted once in this many runs of the worker.
const SWEEP_EVERY: u64 = 100;

/// How often the worker looks for due messages that no handler takes, to say so in the log.
const UNHANDLED_CHECK_EVERY_SECS: u64 = 600;

type Handler = Arc<dyn Fn(Message, ServiceBroker) -> BoxFuture<Result<Delivery>> + Send + Sync>;

/// Delivers the messages of an [`Outbox`]. A handler that returns an error is tried again after
/// the next delay of [`retry`](Self::retry); when the delays are used up the message is `failed`.
#[derive(Clone)]
pub struct Worker {
    outbox: Outbox,
    handlers: HashMap<String, Handler>,
    default_handler: Option<Handler>,
    emit_events: bool,
    poll: Duration,
    batch: i64,
    retry: Vec<Duration>,
    stuck_after: Duration,
    keep: Option<Duration>,
    clear_on_skip: Vec<Clear>,
    name: Option<String>,
    claim_where: Vec<&'static str>,
    skip_where: Vec<(&'static str, String)>,
    runs: Arc<AtomicU64>,
    unhandled_checked: Arc<AtomicU64>,
}

impl Worker {
    pub(crate) fn new(outbox: Outbox) -> Self {
        Self {
            outbox,
            handlers: HashMap::new(),
            default_handler: None,
            emit_events: false,
            poll: Duration::from_secs(5),
            batch: 10,
            retry: [30, 120, 600, 3_600, 21_600]
                .map(Duration::from_secs)
                .to_vec(),
            stuck_after: Duration::from_secs(300),
            keep: Some(Duration::from_secs(7 * 24 * 3600)),
            clear_on_skip: Vec::new(),
            name: None,
            claim_where: Vec::new(),
            skip_where: Vec::new(),
            runs: Arc::new(AtomicU64::new(0)),
            unhandled_checked: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Delivers the messages of `topic` with `handler`.
    #[must_use]
    pub fn topic<F, Fut>(mut self, topic: impl Into<String>, handler: F) -> Self
    where
        F: Fn(Message, ServiceBroker) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Delivery>> + Send + 'static,
    {
        self.handlers
            .insert(topic.into(), Arc::new(move |m, b| Box::pin(handler(m, b))));
        self
    }

    /// Delivers the messages of every topic that has no handler of its own with `handler`; it
    /// tells the topic in [`Message::topic`]. It takes the place of [`emit_events`](Self::emit_events).
    /// Without either, a message of another topic is not taken: it stays `pending` and the
    /// worker says so in the log now and then (see [`unhandled_topics`](Self::unhandled_topics)).
    #[must_use]
    pub fn default_topic<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(Message, ServiceBroker) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Delivery>> + Send + 'static,
    {
        self.default_handler = Some(Arc::new(move |m, b| Box::pin(handler(m, b))));
        self
    }

    /// Delivers the messages of every topic without a handler by emitting an event named as the
    /// topic, with the payload as its params. Without this the worker takes only its topics.
    #[must_use]
    pub fn emit_events(mut self) -> Self {
        self.emit_events = true;
        self
    }

    /// How often the table is looked at. Default 5 s.
    #[must_use]
    pub fn poll(mut self, every: Duration) -> Self {
        self.poll = every;
        self
    }

    /// Most messages taken at once. Default 10.
    #[must_use]
    pub fn batch(mut self, size: u32) -> Self {
        self.batch = i64::from(size.max(1));
        self
    }

    /// The waits before each new try after a failure. Default 30 s, 2 min, 10 min, 1 h, 6 h
    /// (the message fails after the sixth try).
    #[must_use]
    pub fn retry(mut self, delays: impl IntoIterator<Item = Duration>) -> Self {
        self.retry = delays.into_iter().collect();
        self
    }

    /// A message left `sending` this long (its node died) is put back in the queue. Default 5 min:
    /// keep it above the longest a handler can take.
    #[must_use]
    pub fn stuck_after(mut self, after: Duration) -> Self {
        self.stuck_after = after;
        self
    }

    /// How long `sent` and `skipped` messages are kept. Default 7 days; `failed` ones stay.
    #[must_use]
    pub fn keep(mut self, keep: Duration) -> Self {
        self.keep = Some(keep);
        self
    }

    /// Keeps `sent` and `skipped` messages for ever: the worker deletes nothing.
    #[must_use]
    pub fn no_sweep(mut self) -> Self {
        self.keep = None;
        self
    }

    /// Takes only the messages for which this condition on the row (alias `o`) is true, for
    /// example `"o.tenant_id IS NOT NULL"`; a message that does not match stays `pending`, its
    /// attempts untouched, and another worker with another condition can take it. Several calls
    /// are all required.
    ///
    /// It is a `&'static str` on purpose: it is put in SQL as it is, so it can only be a literal of
    /// your code and never data of a user. It cannot have `$` placeholders; use what Postgres has
    /// (`now()`, a column).
    ///
    /// A message the condition leaves stays `pending` for ever; to finish it instead, add
    /// [`skip_where`](Self::skip_where) with the opposite condition.
    #[must_use]
    pub fn claim_where(mut self, condition: &'static str) -> Self {
        self.claim_where.push(condition);
        self
    }

    /// Marks as `skipped`, with `reason` as its error, every `pending` message of this worker's
    /// topics for which this condition on the row (alias `o`) is true, at each look at the table
    /// and before it takes any: a reset link that has expired, a mail that has waited too long.
    /// The columns of [`clear_on_skip`](Self::clear_on_skip) are cleared, and a message that was
    /// tried and waits for its retry is also skipped. It is the other half of
    /// [`claim_where`](Self::claim_where): `claim_where("o.expires_at > now()")` with
    /// `skip_where("o.expires_at <= now()", "expired")`. Several calls are each applied.
    ///
    /// Like `claim_where`, the condition is a `&'static str` put in SQL as it is, so it can only be
    /// a literal of your code, and it cannot have `$` placeholders.
    #[must_use]
    pub fn skip_where(mut self, condition: &'static str, reason: impl Into<String>) -> Self {
        self.skip_where.push((condition, reason.into()));
        self
    }

    /// Columns cleared when a message is skipped, so that what it carried does not stay in the
    /// table: a link that has expired, a body that must not be kept. See [`Clear`] for the value
    /// each column is left with. Replaces an earlier call.
    #[must_use]
    pub fn clear_on_skip(mut self, columns: impl IntoIterator<Item = Clear>) -> Self {
        self.clear_on_skip = columns.into_iter().collect();
        self
    }

    /// The name of the job of this worker, which a [`CronLock`](moleculer_rs_cron::CronLock)
    /// claims its runs by. Default `outbox` for the table `outbox`, else `outbox:<table>`. Give
    /// workers that share a table and a lock, such as two with different
    /// [`claim_where`](Self::claim_where) conditions, a name each.
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    fn job_name(&self) -> String {
        match (&self.name, self.outbox.table.as_str()) {
            (Some(name), _) => name.clone(),
            (None, "outbox") => "outbox".into(),
            (None, table) => format!("outbox:{table}"),
        }
    }

    /// The worker as a [`Job`], to put in a [`Cron`] with other jobs; the database must then be
    /// opened by a [`Pg`](moleculer_rs_sqlx::Pg) mixin of the service.
    pub fn job(self) -> Job {
        let poll = self.poll;
        let name = self.job_name();
        let worker = Arc::new(self);
        Job::every(name, poll, move |broker| {
            let worker = worker.clone();
            async move { worker.run(broker).await }
        })
    }

    /// A mixin that runs the worker while the service is started. It also opens the database of
    /// the outbox (see [`Pg::service`](moleculer_rs_sqlx::Pg::service)) and closes it after the
    /// worker has stopped, so the service needs no other mixin for it.
    pub fn service(self) -> Service {
        let pg = self.outbox.pg.service();
        // The mixin added last starts first and stops last: the pool opens before the worker runs
        // and closes after it has stopped.
        Service::new("outbox")
            .mixin(Cron::new().job(self.job()).service())
            .mixin(pg)
    }

    async fn run(&self, broker: ServiceBroker) -> Result<()> {
        self.recover().await?;
        self.skip_marked().await?;
        loop {
            let taken = self.claim().await?;
            let full = taken.len() as i64 >= self.batch;
            for message in taken {
                self.deliver(message, &broker).await?;
            }
            if !full {
                break;
            }
        }
        if (self.runs.fetch_add(1, Ordering::Relaxed) + 1).is_multiple_of(SWEEP_EVERY) {
            self.sweep().await?;
        }
        self.warn_unhandled().await;
        Ok(())
    }

    /// The topics of the messages that are due and that this worker does not take, with how many
    /// there are of each: the topics that have neither a handler nor [`default_topic`](Self::default_topic)
    /// or [`emit_events`](Self::emit_events) to take them. A message of such a topic stays
    /// `pending`; use this in a health check, or to find a handler you forgot. At most 50 topics.
    pub async fn unhandled_topics(&self) -> Result<Vec<(String, u64)>> {
        if self.emit_events || self.default_handler.is_some() {
            return Ok(Vec::new());
        }
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        let sql = format!(
            "SELECT {topic} AS topic, count(*)::bigint AS n FROM {t}
             WHERE {status} = 'pending' AND {due} <= now() AND NOT ({topic} = ANY($1))
             GROUP BY {topic} ORDER BY {topic} LIMIT 50",
            t = self.outbox.table,
            topic = c.topic,
            status = c.status,
            due = c.next_attempt_at,
        );
        let topics: Vec<String> = self.handlers.keys().cloned().collect();
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(topics)
            .fetch_all(&pool)
            .await
            .map_db()?;
        rows.iter()
            .map(|row| {
                let n: i64 = row.try_get("n").map_db()?;
                Ok((
                    row.try_get("topic").map_db()?,
                    u64::try_from(n).unwrap_or_default(),
                ))
            })
            .collect()
    }

    /// Says in the log, once in a while, that there are messages nobody takes.
    async fn warn_unhandled(&self) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let last = self.unhandled_checked.load(Ordering::Relaxed);
        if now.saturating_sub(last) < UNHANDLED_CHECK_EVERY_SECS
            || self
                .unhandled_checked
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
        {
            return;
        }
        match self.unhandled_topics().await {
            Ok(topics) if !topics.is_empty() => {
                let list: Vec<String> = topics.iter().map(|(t, n)| format!("{t} ({n})")).collect();
                tracing::warn!(
                    "outbox {}: messages wait for a topic with no handler: {}",
                    self.outbox.table,
                    list.join(", ")
                );
            }
            Ok(_) => {}
            Err(err) => tracing::debug!("outbox: cannot look for unhandled topics: {err}"),
        }
    }

    /// Puts back what a dead node left `sending`.
    async fn recover(&self) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        let sql = format!(
            "UPDATE {t} SET {status} = 'pending', {due} = now()
             WHERE {status} = 'sending' AND {due} < now() - make_interval(secs => $1)",
            t = self.outbox.table,
            status = c.status,
            due = c.next_attempt_at,
        );
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(self.stuck_after.as_secs_f64())
            .execute(&pool)
            .await
            .map_db()?;
        Ok(())
    }

    /// Skips the `pending` messages that a `skip_where` condition selects.
    async fn skip_marked(&self) -> Result<()> {
        if self.skip_where.is_empty() {
            return Ok(());
        }
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        let topics: Vec<String> = self.handlers.keys().cloned().collect();
        let any_topic = self.emit_events || self.default_handler.is_some();
        // A column that only says when a message was sent stays empty for a skipped one.
        let stamp = if c.stamp_only_sent {
            String::new()
        } else {
            format!(", {} = now()", c.finished_at)
        };
        let clear = assignments(&self.clear_on_skip);
        for (condition, reason) in &self.skip_where {
            let sql = format!(
                "UPDATE {t} o SET {status} = 'skipped', {last_error} = $3{stamp}{clear}
                 WHERE o.{status} = 'pending' AND ($1 OR o.{topic} = ANY($2)) AND ({condition})",
                t = self.outbox.table,
                status = c.status,
                last_error = c.last_error,
                topic = c.topic,
            );
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(any_topic)
                .bind(&topics)
                .bind(reason)
                .execute(&pool)
                .await
                .map_db()?;
        }
        Ok(())
    }

    fn cols(&self) -> &Columns {
        &self.outbox.cols
    }

    /// Takes the due messages, so that no other worker takes them too.
    async fn claim(&self) -> Result<Vec<Message>> {
        let pool = self.outbox.pg.pool()?;
        let topics: Vec<String> = self.handlers.keys().cloned().collect();
        let c = self.cols();
        let payload = c
            .payload
            .as_ref()
            .map_or_else(|| "to_jsonb(o)".to_owned(), |p| format!("o.{p}"));
        let extra: String = self
            .claim_where
            .iter()
            .map(|condition| format!(" AND ({condition})"))
            .collect();
        let sql = format!(
            "WITH due AS (
               SELECT o.{id} FROM {t} o
               WHERE o.{status} = 'pending' AND o.{due} <= now()
                 AND ($2 OR o.{topic} = ANY($3)){extra}
               ORDER BY o.{due}, o.{id}
               LIMIT $1
               FOR UPDATE SKIP LOCKED
             )
             UPDATE {t} o SET {status} = 'sending', {attempts} = o.{attempts} + 1, {due} = now()
             FROM due WHERE o.{id} = due.{id}
             RETURNING o.{id}::text AS id, o.{topic} AS topic, {payload} AS payload,
                       o.{attempts} AS attempts",
            t = self.outbox.table,
            id = c.id,
            status = c.status,
            due = c.next_attempt_at,
            topic = c.topic,
            attempts = c.attempts,
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(self.batch)
            .bind(self.emit_events || self.default_handler.is_some())
            .bind(topics)
            .fetch_all(&pool)
            .await
            .map_db()?;
        rows.iter()
            .map(|row| {
                Ok(Message {
                    id: row.try_get("id").map_db()?,
                    topic: row.try_get("topic").map_db()?,
                    payload: row.try_get("payload").map_db()?,
                    attempt: row.try_get("attempts").map_db()?,
                })
            })
            .collect()
    }

    async fn deliver(&self, message: Message, broker: &ServiceBroker) -> Result<()> {
        let (id, attempt) = (message.id.clone(), message.attempt);
        let outcome = self.handle(message, broker).await;
        match outcome {
            Ok(delivery) => self.finish(&id, delivery).await,
            Err(err) => {
                tracing::warn!("outbox message {id} failed (attempt {attempt}): {err}");
                self.retry_or_fail(&id, attempt, &err).await
            }
        }
    }

    /// Runs the handler of the message in its own task, so a panic fails the message and not
    /// the worker.
    async fn handle(&self, message: Message, broker: &ServiceBroker) -> Result<Delivery> {
        let broker = broker.clone();
        let task = match self
            .handlers
            .get(&message.topic)
            .or(self.default_handler.as_ref())
        {
            Some(handler) => tokio::spawn(handler(message, broker)),
            None => tokio::spawn(async move {
                broker.emit(&message.topic, message.payload).await?;
                Ok(Delivery::sent())
            }),
        };
        task.await
            .map_err(|err| Error::server(format!("handler panicked: {err}")))?
    }

    async fn finish(&self, id: &str, delivery: Delivery) -> Result<()> {
        let (status, note) = match delivery.outcome {
            Outcome::Sent => ("sent", None),
            Outcome::Skip(reason) => ("skipped", Some(reason)),
            Outcome::Fail(reason) => ("failed", Some(reason)),
        };
        // What the worker always clears of a skipped message, then what the handler asked for,
        // which wins for a column in both.
        let mut columns = Vec::new();
        if status == "skipped" {
            columns.extend(self.clear_on_skip.iter().cloned());
        }
        columns.extend(delivery.clear);
        let clear = assignments(&columns);
        let marked = self.mark(id, status, note.as_deref(), &clear).await;
        match marked {
            // Left `sending`, the message would be delivered again: mark it without the columns.
            Err(err) if !clear.is_empty() => {
                tracing::error!(
                    "outbox {}: message {id} is marked {status} but its columns are not cleared: {err}",
                    self.outbox.table
                );
                self.mark(id, status, note.as_deref(), "").await
            }
            other => other,
        }
    }

    async fn mark(&self, id: &str, status: &str, note: Option<&str>, clear: &str) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        let stamp = if c.stamp_only_sent {
            format!("{} = CASE WHEN $2 = 'sent' THEN now() END", c.finished_at)
        } else {
            format!("{} = now()", c.finished_at)
        };
        let sql = format!(
            "UPDATE {t} SET {status} = $2, {last_error} = $3, {stamp}{clear} WHERE {id} = $1::text::{id_type}",
            t = self.outbox.table,
            status = c.status,
            last_error = c.last_error,
            id = c.id,
            id_type = c.id_type.sql(),
        );
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(id)
            .bind(status)
            .bind(note)
            .execute(&pool)
            .await
            .map_db()?;
        Ok(())
    }

    async fn retry_or_fail(&self, id: &str, attempt: i32, err: &Error) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        let note: String = err.message.chars().take(500).collect();
        // No wait left: the message fails.
        let wait = usize::try_from(attempt - 1)
            .ok()
            .and_then(|i| self.retry.get(i))
            .map(Duration::as_secs_f64);
        let stamp = if c.stamp_only_sent {
            String::new()
        } else {
            format!(
                "{} = CASE WHEN $3::float8 IS NULL THEN now() END,",
                c.finished_at
            )
        };
        let sql = format!(
            "UPDATE {t} SET {last_error} = $2,
                {status} = CASE WHEN $3::float8 IS NULL THEN 'failed' ELSE 'pending' END,
                {stamp}
                {due} = CASE WHEN $3::float8 IS NULL THEN {due}
                             ELSE now() + make_interval(secs => $3) END
             WHERE {id} = $1::text::{id_type}",
            t = self.outbox.table,
            last_error = c.last_error,
            status = c.status,
            due = c.next_attempt_at,
            id = c.id,
            id_type = c.id_type.sql(),
        );
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(id)
            .bind(note)
            .bind(wait)
            .execute(&pool)
            .await
            .map_db()?;
        Ok(())
    }

    async fn sweep(&self) -> Result<()> {
        let Some(keep) = self.keep else {
            return Ok(());
        };
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        // A column that only says when a message was sent says nothing of a skipped one.
        let skipped_at = if c.stamp_only_sent {
            &c.created_at
        } else {
            &c.finished_at
        };
        let sql = format!(
            "DELETE FROM {t} WHERE
               ({status} = 'sent' AND {finished} < now() - make_interval(secs => $1))
               OR ({status} = 'skipped' AND {skipped_at} < now() - make_interval(secs => $1))",
            t = self.outbox.table,
            status = c.status,
            finished = c.finished_at,
        );
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(keep.as_secs_f64())
            .execute(&pool)
            .await
            .map_db()?;
        Ok(())
    }
}

/// The `SET` items that clear the columns, each column once (the last choice for it).
fn assignments(columns: &[Clear]) -> String {
    let by_column: BTreeMap<&str, &str> = columns
        .iter()
        .map(|c| (c.column.as_str(), c.value))
        .collect();
    by_column
        .into_iter()
        .map(|(column, value)| format!(", {column} = {value}"))
        .collect()
}

// Takes the messages that are due, hands each to its handler and records what came of it.
// The SQL here is built with `format!` from the table and column names, which `identifier`
// accepted as plain identifiers when they were configured, and every value is a bind: that is
// why it is given to sqlx as `AssertSqlSafe`.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use moleculer_rs_core::{BoxFuture, Error, EventOptions, Result, Service, ServiceBroker, Value};
use moleculer_rs_cron::{Cron, Job, Shutdown};
use moleculer_rs_sqlx::{DbResultExt, retry_conflicts, sqlx};
use sqlx::Row;

use crate::{
    columns::Columns,
    delivery::{Clear, Delivery, Message},
    outbox::Outbox,
};

/// Finished messages are deleted once in this many runs of the worker.
const SWEEP_EVERY: u64 = 100;

/// How many one delete takes: a large backlog goes in pieces, so no statement runs long.
const SWEEP_BATCH: u64 = 5_000;

/// How often the worker looks for due messages that no handler takes, to say so in the log.
const UNHANDLED_CHECK_EVERY_SECS: u64 = 600;

type Handler = Arc<dyn Fn(Message, ServiceBroker) -> BoxFuture<Result<Delivery>> + Send + Sync>;

/// Delivers the messages of an [`Outbox`]. A handler that returns an error is tried again after
/// the next delay of [`retry`](Self::retry); when the delays are used up the message is `failed`.
#[derive(Clone)]
pub struct Worker {
    pub(crate) outbox: Outbox,
    handlers: HashMap<String, Handler>,
    default_handler: Option<Handler>,
    emit_events: bool,
    poll: Duration,
    batch: i64,
    pub(crate) retry: Vec<Duration>,
    stuck_after: Duration,
    keep: Option<Duration>,
    pub(crate) clear_on_skip: Vec<Clear>,
    name: Option<String>,
    claim_where: Vec<&'static str>,
    skip_where: Vec<(&'static str, String)>,
    runs: Arc<AtomicU64>,
    /// The last delete was full: the next run goes on.
    sweep_more: Arc<AtomicBool>,
    unhandled_checked: Arc<AtomicU64>,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("name", &self.name)
            .field("outbox", &self.outbox)
            .field("kinds", &self.handlers.keys())
            .field("poll", &self.poll)
            .field("batch", &self.batch)
            .finish_non_exhaustive()
    }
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
            sweep_more: Arc::default(),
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
    ///
    /// The message is `sent` once the event is handed to the listeners there are: published to the
    /// transporter for those of other nodes, and run without an error for those of this node. A
    /// failure of either is retried, so a listener can get the event again. It is not a proof that
    /// a remote listener handled it, and an event that nobody listens to (the consumer is not up
    /// yet, or was removed) is `sent` too. When the message must be processed, give the topic a
    /// handler with [`topic`](Self::topic) that makes a [`call`](ServiceBroker::call) and returns
    /// its error.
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

    /// A message left `sending` this long (its node died) is put back in the queue. Default 5 min.
    /// The time starts when the handler of the message is called, so keep it above the longest one
    /// handler can take: a slower one may be delivered again by another worker. A worker puts
    /// back only the messages it would take itself (its topics and conditions).
    #[must_use]
    pub fn stuck_after(mut self, after: Duration) -> Self {
        self.stuck_after = after;
        self
    }

    /// How long `sent` and `skipped` messages are kept. Default 7 days; `failed` ones stay.
    /// Older ones are deleted now and then, at most 5,000 in one run until none is left.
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
        Job::every_with_shutdown(name, poll, move |broker, shutdown| {
            let worker = worker.clone();
            async move { worker.run(broker, shutdown).await }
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

    async fn run(&self, broker: ServiceBroker, shutdown: Shutdown) -> Result<()> {
        self.recover().await?;
        self.skip_marked().await?;
        while !shutdown.is_stopping() {
            let (taken, full) = self.claim().await?;
            self.deliver_all(taken, &broker, &shutdown).await?;
            if !full {
                break;
            }
        }
        let runs = self.runs.fetch_add(1, Ordering::Relaxed) + 1;
        // Cleared before the delete: one that fails waits for its turn again.
        if self.sweep_more.swap(false, Ordering::Relaxed) || runs.is_multiple_of(SWEEP_EVERY) {
            self.sweep().await?;
        }
        self.warn_unhandled().await;
        Ok(())
    }

    /// Delivers a claimed batch one message at a time. When the service stops, those not started
    /// are given back at once, while the one in progress goes on.
    async fn deliver_all(
        &self,
        taken: Vec<Message>,
        broker: &ServiceBroker,
        shutdown: &Shutdown,
    ) -> Result<()> {
        let mut queue = VecDeque::from(taken);
        while let Some(message) = queue.pop_front() {
            if shutdown.is_stopping() {
                queue.push_front(message);
                return self.release(queue).await;
            }
            // The wait behind the others of the batch does not count against `stuck_after`.
            if !self.renew(&message).await? {
                continue;
            }
            let delivery = self.deliver(message, broker);
            tokio::pin!(delivery);
            tokio::select! {
                () = &mut delivery => {}
                () = shutdown.stopped() => {
                    if let Err(err) = self.release(std::mem::take(&mut queue)).await {
                        tracing::warn!("outbox: cannot give back the messages not delivered: {err}");
                    }
                    delivery.await;
                }
            }
        }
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
        let rows = retry_conflicts(|| {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&topics)
                .fetch_all(&pool)
        })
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

    /// Puts back what a dead node left `sending`, among what this worker would take or skip.
    async fn recover(&self) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        let topics: Vec<String> = self.handlers.keys().cloned().collect();
        let mut scope = String::new();
        if !self.claim_where.is_empty() {
            scope = format!(" AND ((({}))", self.claim_where.join(") AND ("));
            for (condition, _) in &self.skip_where {
                scope.push_str(&format!(" OR ({condition})"));
            }
            scope.push(')');
        }
        let sql = format!(
            "UPDATE {t} o SET {status} = 'pending', {due} = now()
             WHERE o.{status} = 'sending' AND o.{due} < now() - make_interval(secs => $1)
               AND ($2 OR o.{topic} = ANY($3)){scope}",
            t = self.outbox.table,
            status = c.status,
            due = c.next_attempt_at,
            topic = c.topic,
        );
        retry_conflicts(|| {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(self.stuck_after.as_secs_f64())
                .bind(self.takes_any_topic())
                .bind(&topics)
                .execute(&pool)
        })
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
        let any_topic = self.takes_any_topic();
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
            retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(any_topic)
                    .bind(&topics)
                    .bind(without_nul(reason))
                    .execute(&pool)
            })
            .await
            .map_db()?;
        }
        Ok(())
    }

    fn takes_any_topic(&self) -> bool {
        self.emit_events || self.default_handler.is_some()
    }

    pub(crate) fn cols(&self) -> &Columns {
        &self.outbox.cols
    }

    /// Takes the due messages, so that no other worker takes them too, in the order they are due.
    /// Also says whether the batch was full.
    async fn claim(&self) -> Result<(Vec<Message>, bool)> {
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
               SELECT o.{id}, o.{due} AS was_due FROM {t} o
               WHERE o.{status} = 'pending' AND o.{due} <= now()
                 AND ($2 OR o.{topic} = ANY($3)){extra}
               ORDER BY o.{due}, o.{id}
               LIMIT $1
               FOR UPDATE SKIP LOCKED
             ), taken AS (
               UPDATE {t} o SET {status} = 'sending',
                   {attempts} = coalesce(o.{attempts}, 0) + 1, {due} = now()
               FROM due WHERE o.{id} = due.{id}
               RETURNING o.{id}::text AS id, o.{topic} AS topic, {payload} AS payload,
                         o.{attempts}::int AS attempts, due.was_due, o.{id} AS row_id
             )
             SELECT id, topic, payload, attempts FROM taken ORDER BY was_due, row_id",
            t = self.outbox.table,
            id = c.id,
            status = c.status,
            due = c.next_attempt_at,
            topic = c.topic,
            attempts = c.attempts,
        );
        let rows = retry_conflicts(|| {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(self.batch)
                .bind(self.takes_any_topic())
                .bind(&topics)
                .fetch_all(&pool)
        })
        .await
        .map_db()?;
        let mut taken = Vec::with_capacity(rows.len());
        for row in &rows {
            let id: String = row.try_get("id").map_db()?;
            let attempt: i32 = row.try_get("attempts").map_db()?;
            let topic = row.try_get::<String, _>("topic");
            // A NULL payload of a table of your own is handed over as `null`.
            let payload = row.try_get::<Option<Value>, _>("payload");
            match topic.and_then(|topic| Ok((topic, payload?.unwrap_or_default()))) {
                Ok((topic, payload)) => taken.push(Message {
                    id,
                    topic,
                    payload,
                    attempt,
                }),
                // One row that cannot be read must not hold up the others.
                Err(err) => {
                    let err = Error::server(format!("the row cannot be read: {err}"));
                    self.failed(&id, attempt, &err).await;
                }
            }
        }
        Ok((taken, rows.len() as i64 >= self.batch))
    }

    async fn deliver(&self, message: Message, broker: &ServiceBroker) {
        let (id, attempt) = (message.id.clone(), message.attempt);
        match self.handle(message, broker).await {
            Ok(delivery) => {
                if let Err(err) = self.finish(&id, attempt, delivery).await {
                    tracing::error!("outbox: cannot record the delivery of message {id}: {err}");
                }
            }
            Err(err) => self.failed(&id, attempt, &err).await,
        }
    }

    async fn failed(&self, id: &str, attempt: i32, err: &Error) {
        tracing::warn!("outbox message {id} failed (attempt {attempt}): {err}");
        if let Err(err) = self.retry_or_fail(id, attempt, err).await {
            tracing::error!("outbox: cannot record the failure of message {id}: {err}");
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
                let options = EventOptions::default().throw_error(true);
                broker
                    .emit_with(&message.topic, message.payload, options)
                    .await?;
                Ok(Delivery::sent())
            }),
        };
        task.await
            .map_err(|err| Error::server(format!("handler panicked: {err}")))?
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
            "DELETE FROM {t} WHERE {id} = ANY(ARRAY(
               SELECT {id} FROM {t} WHERE
                 ({status} = 'sent' AND {finished} < now() - make_interval(secs => $1))
                 OR ({status} = 'skipped' AND {skipped_at} < now() - make_interval(secs => $1))
               LIMIT {SWEEP_BATCH} FOR UPDATE SKIP LOCKED))",
            t = self.outbox.table,
            id = c.id,
            status = c.status,
            finished = c.finished_at,
        );
        let deleted = retry_conflicts(|| {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(keep.as_secs_f64())
                .execute(&pool)
        })
        .await
        .map_db()?
        .rows_affected();
        self.sweep_more
            .store(deleted >= SWEEP_BATCH, Ordering::Relaxed);
        Ok(())
    }
}

/// Postgres takes no NUL character in text.
pub(crate) fn without_nul(text: &str) -> String {
    text.replace('\0', "")
}

/// The `SET` items that clear the columns, each column once (the last choice for it).
pub(crate) fn assignments(columns: &[Clear]) -> String {
    let by_column: BTreeMap<&str, &str> = columns
        .iter()
        .map(|c| (c.column.as_str(), c.value))
        .collect();
    by_column
        .into_iter()
        .map(|(column, value)| format!(", {column} = {value}"))
        .collect()
}

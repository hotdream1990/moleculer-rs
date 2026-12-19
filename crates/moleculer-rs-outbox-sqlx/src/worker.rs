// Takes the messages that are due, hands each to its handler and records what came of it.

use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use moleculer_rs_core::{BoxFuture, Error, Result, Service, ServiceBroker, Value};
use moleculer_rs_cron::{Cron, Job};
use moleculer_rs_sqlx::{DbResultExt, sqlx};
use sqlx::Row;

use crate::outbox::Outbox;

/// Finished messages are deleted once in this many runs of the worker.
const SWEEP_EVERY: u64 = 100;

/// A message the worker is delivering.
#[derive(Debug, Clone)]
pub struct Message {
    /// Its id in the table.
    pub id: i64,
    /// The topic it was enqueued with.
    pub topic: String,
    /// The payload it was enqueued with.
    pub payload: Value,
    /// How many times it is being delivered, this one included: 1 the first time.
    pub attempt: i32,
}

/// What a handler says of a message it did not fail on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery {
    /// Delivered; it is marked `sent`.
    Sent,
    /// Not to be delivered, and not an error (for example a password reset link that has
    /// expired); it is marked `skipped` with this reason, and [`Outbox::requeue`] can bring it back.
    Skip(String),
    /// Failed for good, so trying again is no use (a recipient that does not exist); it is marked
    /// `failed` with this reason and not tried again until [`Outbox::requeue`].
    Fail(String),
}

type Handler = Arc<dyn Fn(Message, ServiceBroker) -> BoxFuture<Result<Delivery>> + Send + Sync>;

/// Delivers the messages of an [`Outbox`]. A handler that returns an error is tried again after
/// the next delay of [`retry`](Self::retry); when the delays are used up the message is `failed`.
#[derive(Clone)]
pub struct Worker {
    outbox: Outbox,
    handlers: HashMap<String, Handler>,
    emit_events: bool,
    poll: Duration,
    batch: i64,
    retry: Vec<Duration>,
    stuck_after: Duration,
    keep: Duration,
    runs: Arc<AtomicU64>,
}

impl Worker {
    pub(crate) fn new(outbox: Outbox) -> Self {
        Self {
            outbox,
            handlers: HashMap::new(),
            emit_events: false,
            poll: Duration::from_secs(5),
            batch: 10,
            retry: [30, 120, 600, 3_600, 21_600]
                .map(Duration::from_secs)
                .to_vec(),
            stuck_after: Duration::from_secs(300),
            keep: Duration::from_secs(7 * 24 * 3600),
            runs: Arc::new(AtomicU64::new(0)),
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
        self.keep = keep;
        self
    }

    /// The worker as a [`Job`], to put in a [`Cron`] with other jobs; the database must then be
    /// opened by a [`Pg`](moleculer_rs_sqlx::Pg) mixin of the service.
    pub fn job(self) -> Job {
        let poll = self.poll;
        let worker = Arc::new(self);
        Job::every("outbox", poll, move |broker| {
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
        Ok(())
    }

    /// Puts back what a dead node left `sending`.
    async fn recover(&self) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let sql = format!(
            "UPDATE {} SET status = 'pending', next_attempt_at = now()
             WHERE status = 'sending' AND next_attempt_at < now() - make_interval(secs => $1)",
            self.outbox.table
        );
        sqlx::query(&sql)
            .bind(self.stuck_after.as_secs_f64())
            .execute(&pool)
            .await
            .map_db()?;
        Ok(())
    }

    /// Takes the due messages, so that no other worker takes them too.
    async fn claim(&self) -> Result<Vec<Message>> {
        let pool = self.outbox.pg.pool()?;
        let topics: Vec<String> = self.handlers.keys().cloned().collect();
        let sql = format!(
            "WITH due AS (
               SELECT id FROM {t}
               WHERE status = 'pending' AND next_attempt_at <= now()
                 AND ($2 OR topic = ANY($3))
               ORDER BY next_attempt_at, id
               LIMIT $1
               FOR UPDATE SKIP LOCKED
             )
             UPDATE {t} o SET status = 'sending', attempts = o.attempts + 1, next_attempt_at = now()
             FROM due WHERE o.id = due.id
             RETURNING o.id, o.topic, o.payload, o.attempts",
            t = self.outbox.table
        );
        let rows = sqlx::query(&sql)
            .bind(self.batch)
            .bind(self.emit_events)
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
        let (id, attempt) = (message.id, message.attempt);
        let outcome = self.handle(message, broker).await;
        match outcome {
            Ok(Delivery::Sent) => self.finish(id, "sent", None).await,
            Ok(Delivery::Skip(reason)) => self.finish(id, "skipped", Some(&reason)).await,
            Ok(Delivery::Fail(reason)) => self.finish(id, "failed", Some(&reason)).await,
            Err(err) => {
                tracing::warn!("outbox message {id} failed (attempt {attempt}): {err}");
                self.retry_or_fail(id, attempt, &err).await
            }
        }
    }

    /// Runs the handler of the message in its own task, so a panic fails the message and not
    /// the worker.
    async fn handle(&self, message: Message, broker: &ServiceBroker) -> Result<Delivery> {
        let broker = broker.clone();
        let task = match self.handlers.get(&message.topic) {
            Some(handler) => tokio::spawn(handler(message, broker)),
            None => tokio::spawn(async move {
                broker.emit(&message.topic, message.payload).await?;
                Ok(Delivery::Sent)
            }),
        };
        task.await
            .map_err(|err| Error::server(format!("handler panicked: {err}")))?
    }

    async fn finish(&self, id: i64, status: &str, note: Option<&str>) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let sql = format!(
            "UPDATE {} SET status = $2, last_error = $3, finished_at = now() WHERE id = $1",
            self.outbox.table
        );
        sqlx::query(&sql)
            .bind(id)
            .bind(status)
            .bind(note)
            .execute(&pool)
            .await
            .map_db()?;
        Ok(())
    }

    async fn retry_or_fail(&self, id: i64, attempt: i32, err: &Error) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let note: String = err.message.chars().take(500).collect();
        // No wait left: the message fails.
        let wait = usize::try_from(attempt - 1)
            .ok()
            .and_then(|i| self.retry.get(i))
            .map(Duration::as_secs_f64);
        let sql = format!(
            "UPDATE {} SET last_error = $2,
                status = CASE WHEN $3::float8 IS NULL THEN 'failed' ELSE 'pending' END,
                finished_at = CASE WHEN $3::float8 IS NULL THEN now() END,
                next_attempt_at = CASE WHEN $3::float8 IS NULL THEN next_attempt_at
                                       ELSE now() + make_interval(secs => $3) END
             WHERE id = $1",
            self.outbox.table
        );
        sqlx::query(&sql)
            .bind(id)
            .bind(note)
            .bind(wait)
            .execute(&pool)
            .await
            .map_db()?;
        Ok(())
    }

    async fn sweep(&self) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let sql = format!(
            "DELETE FROM {} WHERE status IN ('sent', 'skipped')
               AND finished_at < now() - make_interval(secs => $1)",
            self.outbox.table
        );
        sqlx::query(&sql)
            .bind(self.keep.as_secs_f64())
            .execute(&pool)
            .await
            .map_db()?;
        Ok(())
    }
}

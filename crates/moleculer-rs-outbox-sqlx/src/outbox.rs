// The table: how a message is written and how it is put back.

use std::time::Duration;

use moleculer_rs_core::{Result, Value};
use moleculer_rs_sqlx::{DbResultExt, Pg, sqlx};
use sqlx::PgExecutor;

use crate::worker::Worker;

/// The outbox table of a database. It has `id`, `topic`, `payload` (jsonb), `status`
/// (`pending`, `sending`, `sent`, `failed`, `skipped`), `attempts`, `next_attempt_at`,
/// `last_error`, `created_at` and `finished_at`; [`ensure_table`](Self::ensure_table) creates it.
#[derive(Clone)]
pub struct Outbox {
    pub(crate) pg: Pg,
    pub(crate) table: String,
}

impl Outbox {
    /// An outbox in the table `outbox` of the database of `pg`.
    pub fn new(pg: Pg) -> Self {
        Self {
            pg,
            table: "outbox".into(),
        }
    }

    /// Uses another table, e.g. `mail_outbox` or `app.outbox`.
    ///
    /// # Panics
    ///
    /// If `name` has anything but letters, digits, `_` and `.`: it is put in SQL as it is.
    #[must_use]
    pub fn table(mut self, name: impl Into<String>) -> Self {
        let name = name.into();
        let valid = !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.');
        assert!(
            valid,
            "outbox table name '{name}' is not a plain identifier"
        );
        self.table = name;
        self
    }

    /// Creates the table and its index if they are not there; call it once the pool is open, or
    /// create them in a migration.
    pub async fn ensure_table(&self) -> Result<()> {
        let pool = self.pg.pool()?;
        let t = &self.table;
        let index = t.replace('.', "_");
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {t} (
               id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
               topic text NOT NULL,
               payload jsonb NOT NULL DEFAULT '{{}}',
               status text NOT NULL DEFAULT 'pending',
               attempts int NOT NULL DEFAULT 0,
               next_attempt_at timestamptz NOT NULL DEFAULT now(),
               last_error text,
               created_at timestamptz NOT NULL DEFAULT now(),
               finished_at timestamptz
             )"
        );
        let due = format!(
            "CREATE INDEX IF NOT EXISTS {index}_due ON {t} (next_attempt_at) WHERE status = 'pending'"
        );
        // One node at a time: two `CREATE TABLE IF NOT EXISTS` at once can fail on a new database.
        let mut tx = pool.begin().await.map_db()?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("moleculer-rs:ensure:{t}"))
            .execute(&mut *tx)
            .await
            .map_db()?;
        sqlx::query(&create).execute(&mut *tx).await.map_db()?;
        sqlx::query(&due).execute(&mut *tx).await.map_db()?;
        tx.commit().await.map_db()
    }

    /// Writes a message to deliver as soon as possible. Give it the connection of your
    /// transaction (`&mut *tx`), so it is stored with your data or not at all. Returns its id.
    pub async fn enqueue<'e>(
        &self,
        db: impl PgExecutor<'e>,
        topic: &str,
        payload: impl Into<Value>,
    ) -> Result<i64> {
        self.enqueue_after(db, topic, payload, Duration::ZERO).await
    }

    /// Like [`enqueue`](Self::enqueue), delivered no sooner than `delay` from now.
    pub async fn enqueue_after<'e>(
        &self,
        db: impl PgExecutor<'e>,
        topic: &str,
        payload: impl Into<Value>,
        delay: Duration,
    ) -> Result<i64> {
        let sql = format!(
            "INSERT INTO {} (topic, payload, next_attempt_at)
             VALUES ($1, $2, now() + make_interval(secs => $3))
             RETURNING id",
            self.table
        );
        sqlx::query_scalar(&sql)
            .bind(topic)
            .bind(payload.into())
            .bind(delay.as_secs_f64())
            .fetch_one(db)
            .await
            .map_db()
    }

    /// Puts failed and skipped messages back in the queue, with their attempts counted again;
    /// returns how many. `id` and `topic` narrow it; only messages created within `within` are
    /// taken, so an old backlog is not sent by mistake.
    pub async fn requeue(
        &self,
        id: Option<i64>,
        topic: Option<&str>,
        within: Duration,
    ) -> Result<u64> {
        let pool = self.pg.pool()?;
        let sql = format!(
            "UPDATE {} SET status = 'pending', attempts = 0, next_attempt_at = now(),
                last_error = NULL, finished_at = NULL
             WHERE status IN ('failed', 'skipped')
               AND ($1::bigint IS NULL OR id = $1)
               AND ($2::text IS NULL OR topic = $2)
               AND created_at > now() - make_interval(secs => $3)",
            self.table
        );
        let done = sqlx::query(&sql)
            .bind(id)
            .bind(topic)
            .bind(within.as_secs_f64())
            .execute(&pool)
            .await
            .map_db()?;
        Ok(done.rows_affected())
    }

    /// A worker that delivers the messages of this outbox.
    pub fn worker(&self) -> Worker {
        Worker::new(self.clone())
    }
}

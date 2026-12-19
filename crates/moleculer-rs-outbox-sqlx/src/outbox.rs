// The table: how a message is written and how it is put back.

use std::time::Duration;

use moleculer_rs_core::{Error, Result, Value};
use moleculer_rs_sqlx::{DbResultExt, Pg, sqlx};
use sqlx::PgExecutor;

use crate::{
    columns::{Columns, IdType, identifier},
    worker::Worker,
};

/// The outbox table of a database. It has `id`, `topic`, `payload` (jsonb), `status`
/// (`pending`, `sending`, `sent`, `failed`, `skipped`), `attempts`, `next_attempt_at`,
/// `last_error`, `created_at` and `finished_at`; [`ensure_table`](Self::ensure_table) creates it.
/// A table that exists with other names, or with columns of its own, is used through
/// [`columns`](Self::columns).
#[derive(Clone)]
pub struct Outbox {
    pub(crate) pg: Pg,
    pub(crate) table: String,
    pub(crate) cols: Columns,
}

impl Outbox {
    /// An outbox in the table `outbox` of the database of `pg`.
    pub fn new(pg: Pg) -> Self {
        Self {
            pg,
            table: "outbox".into(),
            cols: Columns::default(),
        }
    }

    /// The names of the columns of a table that exists already, with other names than the default
    /// (see [`Columns`]).
    ///
    /// # Panics
    ///
    /// If a name has anything but letters, digits, `_` and `.`: it is put in SQL as it is.
    #[must_use]
    pub fn columns(mut self, columns: Columns) -> Self {
        self.cols = columns;
        self
    }

    /// Uses another table, e.g. `mail_outbox` or `app.outbox`.
    ///
    /// # Panics
    ///
    /// If `name` has anything but letters, digits, `_` and `.`: it is put in SQL as it is.
    #[must_use]
    pub fn table(mut self, name: impl Into<String>) -> Self {
        let name = name.into();
        self.table = identifier(&name);
        self
    }

    /// Creates the table and its index if they are not there; call it once the pool is open, or
    /// create them in a migration.
    pub async fn ensure_table(&self) -> Result<()> {
        let Some(payload) = &self.cols.payload else {
            return Err(Error::server(
                "A table with no payload column has columns of its own: create it in a migration",
            ));
        };
        let pool = self.pg.pool()?;
        let (t, c) = (&self.table, &self.cols);
        let index = t.replace('.', "_");
        let id = match c.id_type {
            IdType::Bigint => "bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY",
            IdType::Uuid => "uuid PRIMARY KEY DEFAULT gen_random_uuid()",
            IdType::Text => "text PRIMARY KEY DEFAULT gen_random_uuid()::text",
        };
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {t} (
               {id_col} {id},
               {topic} text NOT NULL,
               {payload} jsonb NOT NULL DEFAULT '{{}}',
               {status} text NOT NULL DEFAULT 'pending',
               {attempts} int NOT NULL DEFAULT 0,
               {due} timestamptz NOT NULL DEFAULT now(),
               {last_error} text,
               {created} timestamptz NOT NULL DEFAULT now(),
               {finished} timestamptz
             )",
            id_col = c.id,
            topic = c.topic,
            status = c.status,
            attempts = c.attempts,
            due = c.next_attempt_at,
            last_error = c.last_error,
            created = c.created_at,
            finished = c.finished_at,
        );
        let due = format!(
            "CREATE INDEX IF NOT EXISTS {index}_due ON {t} ({}) WHERE {} = 'pending'",
            c.next_attempt_at, c.status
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
    /// transaction (`&mut *tx`), so it is stored with your data or not at all. Returns its id as
    /// text. Needs a payload column: with [`Columns::row_as_payload`] write the row yourself.
    pub async fn enqueue<'e>(
        &self,
        db: impl PgExecutor<'e>,
        topic: &str,
        payload: impl Into<Value>,
    ) -> Result<String> {
        self.enqueue_after(db, topic, payload, Duration::ZERO).await
    }

    /// Like [`enqueue`](Self::enqueue), delivered no sooner than `delay` from now.
    pub async fn enqueue_after<'e>(
        &self,
        db: impl PgExecutor<'e>,
        topic: &str,
        payload: impl Into<Value>,
        delay: Duration,
    ) -> Result<String> {
        let c = &self.cols;
        let Some(payload_col) = &c.payload else {
            return Err(Error::server(
                "A table with no payload column is written with your own INSERT",
            ));
        };
        let sql = format!(
            "INSERT INTO {} ({}, {payload_col}, {})
             VALUES ($1, $2, now() + make_interval(secs => $3))
             RETURNING {}::text",
            self.table, c.topic, c.next_attempt_at, c.id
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
        id: Option<&str>,
        topic: Option<&str>,
        within: Duration,
    ) -> Result<u64> {
        let pool = self.pg.pool()?;
        let c = &self.cols;
        let sql = format!(
            "UPDATE {t} SET {status} = 'pending', {attempts} = 0, {due} = now(),
                {last_error} = NULL, {finished} = NULL
             WHERE {status} IN ('failed', 'skipped')
               AND ($1::text IS NULL OR {id} = $1::text::{id_type})
               AND ($2::text IS NULL OR {topic} = $2)
               AND {created} > now() - make_interval(secs => $3)",
            t = self.table,
            status = c.status,
            attempts = c.attempts,
            due = c.next_attempt_at,
            last_error = c.last_error,
            finished = c.finished_at,
            id = c.id,
            id_type = c.id_type.sql(),
            topic = c.topic,
            created = c.created_at,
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

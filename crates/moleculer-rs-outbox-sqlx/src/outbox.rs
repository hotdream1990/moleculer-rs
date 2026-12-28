// The table: how a message is written and how it is put back.
// The SQL here is built with `format!` from the table and column names, which `identifier`
// accepted as plain identifiers when they were configured, and every value is a bind: that is
// why it is given to sqlx as `AssertSqlSafe`.

use std::time::Duration;

use moleculer_rs_core::{Error, Result, Value};
use moleculer_rs_sqlx::{DbResultExt, Pg, retry_conflicts, sqlx};
use sqlx::PgExecutor;

use crate::{
    columns::{Columns, IdType, identifier},
    requeue::{Requeue, shift_placeholders},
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

impl std::fmt::Debug for Outbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Outbox")
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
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

    /// Uses another table, e.g. `notifications` or `app.outbox`.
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

    /// Creates the table and its indexes if they are not there; call it once the pool is open, or
    /// create them in a migration. On a table that has its indexes it does not block writes.
    ///
    /// An index that a newer version adds to a table already there blocks writes while it is built.
    /// On a large table create it beforehand, e.g. for the table `outbox`:
    /// `CREATE INDEX CONCURRENTLY outbox_sending ON outbox (next_attempt_at) WHERE status = 'sending'`.
    pub async fn ensure_table(&self) -> Result<()> {
        let Some(payload) = &self.cols.payload else {
            return Err(Error::server(
                "A table with no payload column has columns of its own: create it in a migration",
            ));
        };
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
        let sending = format!(
            "CREATE INDEX IF NOT EXISTS {index}_sending ON {t} ({}) WHERE {} = 'sending'",
            c.next_attempt_at, c.status
        );
        // One node at a time: two `CREATE TABLE IF NOT EXISTS` at once can fail on a new database.
        let mut tx = self.pg.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("moleculer-rs:ensure:{t}"))
            .execute(&mut *tx)
            .await
            .map_db()?;
        sqlx::query(sqlx::AssertSqlSafe(create.as_str()))
            .execute(&mut *tx)
            .await
            .map_db()?;
        // `CREATE INDEX IF NOT EXISTS` locks out writers even when the index is there.
        for (suffix, sql) in [("due", &due), ("sending", &sending)] {
            let there: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
                   WHERE i.indrelid = to_regclass($1) AND c.relname = lower($2)::name)",
            )
            .bind(t)
            .bind(format!("{index}_{suffix}"))
            .fetch_one(&mut *tx)
            .await
            .map_db()?;
            if !there {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .execute(&mut *tx)
                    .await
                    .map_db()?;
            }
        }
        tx.commit().await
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
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(topic)
            .bind(payload.into())
            .bind(delay.as_secs_f64())
            .fetch_one(db)
            .await
            .map_db()
    }

    /// Puts failed and skipped messages back in the queue, with their attempts counted again;
    /// returns how many. `id` and `topic` narrow it; only messages created within `within` are
    /// taken, so an old backlog is not sent by mistake. For more conditions, and for messages that
    /// are `pending` after a failed try, see [`requeue_where`](Self::requeue_where).
    pub async fn requeue(
        &self,
        id: Option<&str>,
        topic: Option<&str>,
        within: Duration,
    ) -> Result<u64> {
        let mut request = Requeue::within(within);
        request.id = id.map(str::to_owned);
        request.topic = topic.map(str::to_owned);
        self.requeue_where(request).await
    }

    /// Puts the messages `request` selects back in the queue, due now, with their attempts counted
    /// again; returns how many.
    pub async fn requeue_where(&self, request: Requeue) -> Result<u64> {
        let pool = self.pg.pool()?;
        let c = &self.cols;
        // $1 to $3 are the base conditions; the placeholders of each filter come after them.
        let mut next = 3;
        let mut filters = String::new();
        let mut values = Vec::new();
        for (condition, given) in &request.filters {
            let (sql, used) = shift_placeholders(condition, next);
            if used != given.len() {
                return Err(Error::server(format!(
                    "The requeue filter '{condition}' has {used} placeholder(s) and {} value(s)",
                    given.len()
                )));
            }
            filters.push_str(&format!(" AND ({sql})"));
            values.extend(given.iter().cloned());
            next += used;
        }
        let tried = if request.pending_tried {
            format!(
                " OR (o.{status} = 'pending' AND o.{} > 0)",
                c.attempts,
                status = c.status
            )
        } else {
            String::new()
        };
        let sql = format!(
            "UPDATE {t} o SET {status} = 'pending', {attempts} = 0, {due} = now(),
                {last_error} = NULL, {finished} = NULL
             WHERE (o.{status} IN ('failed', 'skipped'){tried})
               AND ($1::text IS NULL OR o.{id} = $1::text::{id_type})
               AND ($2::text IS NULL OR o.{topic} = $2)
               AND ($3::float8 IS NULL OR o.{created} > now() - make_interval(secs => $3)){filters}",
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
        let done = retry_conflicts(|| {
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&request.id)
                .bind(&request.topic)
                .bind(request.within.map(|within| within.as_secs_f64()));
            for value in &values {
                query = query.bind(value);
            }
            query.execute(&pool)
        })
        .await
        .map_db()?;
        Ok(done.rows_affected())
    }

    /// A worker that delivers the messages of this outbox.
    pub fn worker(&self) -> Worker {
        Worker::new(self.clone())
    }
}

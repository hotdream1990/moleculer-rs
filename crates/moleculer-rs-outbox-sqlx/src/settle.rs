// What is written about a message that was claimed. Every write names the attempt it belongs to,
// so a worker that was overtaken cannot change what a later delivery of the message records.
// The SQL is built from the names of the table and columns, see `worker.rs`.

use std::{collections::VecDeque, time::Duration};

use moleculer_rs_core::{Error, Result};
use moleculer_rs_sqlx::{DbResultExt, retry_conflicts, sqlx};

use crate::{
    delivery::{Delivery, Message, Outcome},
    worker::{Worker, assignments, without_nul},
};

impl Worker {
    /// Restarts the `stuck_after` time of a message. `false` when it is not ours any more.
    pub(crate) async fn renew(&self, message: &Message) -> Result<bool> {
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        let sql = format!(
            "UPDATE {t} SET {due} = now()
             WHERE {id} = $1::text::{id_type} AND {status} = 'sending' AND {attempts} = $2",
            t = self.outbox.table,
            due = c.next_attempt_at,
            id = c.id,
            id_type = c.id_type.sql(),
            status = c.status,
            attempts = c.attempts,
        );
        let done = retry_conflicts(|| {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&message.id)
                .bind(message.attempt)
                .execute(&pool)
        })
        .await
        .map_db()?;
        Ok(done.rows_affected() > 0)
    }

    /// Gives back messages that were claimed and not delivered, without counting a try.
    pub(crate) async fn release(&self, messages: VecDeque<Message>) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        let sql = format!(
            "UPDATE {t} SET {status} = 'pending', {attempts} = {attempts} - 1, {due} = now()
             WHERE {id} = $1::text::{id_type} AND {status} = 'sending' AND {attempts} = $2",
            t = self.outbox.table,
            status = c.status,
            attempts = c.attempts,
            due = c.next_attempt_at,
            id = c.id,
            id_type = c.id_type.sql(),
        );
        for message in messages {
            retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(&message.id)
                    .bind(message.attempt)
                    .execute(&pool)
            })
            .await
            .map_db()?;
        }
        Ok(())
    }

    pub(crate) async fn finish(&self, id: &str, attempt: i32, delivery: Delivery) -> Result<()> {
        let (status, note) = match delivery.outcome {
            Outcome::Sent => ("sent", None),
            Outcome::Skip(reason) => ("skipped", Some(without_nul(&reason))),
            Outcome::Fail(reason) => ("failed", Some(without_nul(&reason))),
        };
        // What the worker always clears of a skipped message, then what the handler asked for,
        // which wins for a column in both.
        let mut columns = Vec::new();
        if status == "skipped" {
            columns.extend(self.clear_on_skip.iter().cloned());
        }
        columns.extend(delivery.clear);
        let clear = assignments(&columns);
        let marked = self
            .mark(id, attempt, status, note.as_deref(), &clear)
            .await;
        match marked {
            // Left `sending`, the message would be delivered again: mark it without the columns.
            Err(err) if !clear.is_empty() => {
                tracing::error!(
                    "outbox {}: message {id} is marked {status} but its columns are not cleared: {err}",
                    self.outbox.table
                );
                self.mark(id, attempt, status, note.as_deref(), "").await
            }
            other => other,
        }
    }

    // `pending` is accepted too: put back as stuck and not taken again, the result still counts.
    async fn mark(
        &self,
        id: &str,
        attempt: i32,
        status: &str,
        note: Option<&str>,
        clear: &str,
    ) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        let stamp = if c.stamp_only_sent {
            format!("{} = CASE WHEN $2 = 'sent' THEN now() END", c.finished_at)
        } else {
            format!("{} = now()", c.finished_at)
        };
        let sql = format!(
            "UPDATE {t} SET {status} = $2, {last_error} = $3, {stamp}{clear}
             WHERE {id} = $1::text::{id_type}
               AND {status} IN ('sending', 'pending') AND {attempts} = $4",
            t = self.outbox.table,
            status = c.status,
            last_error = c.last_error,
            id = c.id,
            id_type = c.id_type.sql(),
            attempts = c.attempts,
        );
        let done = retry_conflicts(|| {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(id)
                .bind(status)
                .bind(note)
                .bind(attempt)
                .execute(&pool)
        })
        .await
        .map_db()?;
        self.check_taken_over(id, done.rows_affected());
        Ok(())
    }

    pub(crate) async fn retry_or_fail(&self, id: &str, attempt: i32, err: &Error) -> Result<()> {
        let pool = self.outbox.pg.pool()?;
        let c = self.cols();
        let note: String = without_nul(&err.message).chars().take(500).collect();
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
             WHERE {id} = $1::text::{id_type}
               AND {status} IN ('sending', 'pending') AND {attempts} = $4",
            t = self.outbox.table,
            last_error = c.last_error,
            status = c.status,
            due = c.next_attempt_at,
            id = c.id,
            id_type = c.id_type.sql(),
            attempts = c.attempts,
        );
        let done = retry_conflicts(|| {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(id)
                .bind(&note)
                .bind(wait)
                .bind(attempt)
                .execute(&pool)
        })
        .await
        .map_db()?;
        self.check_taken_over(id, done.rows_affected());
        Ok(())
    }

    fn check_taken_over(&self, id: &str, changed: u64) {
        if changed == 0 {
            tracing::warn!(
                "outbox {}: message {id} was taken over, the result of this delivery is dropped",
                self.outbox.table
            );
        }
    }
}

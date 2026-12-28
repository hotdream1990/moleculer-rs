//! Postgres [`CronLock`] for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): with
//! the same database, each scheduled run of a job goes to one node.
//!
//! It is a crate of its own: add `moleculer-rs-cron-sqlx` next to `moleculer-rs`.
//!
//! ```no_run
//! use std::sync::Arc;
//! use moleculer_rs_cron::Cron;
//! use moleculer_rs_cron_sqlx::PgCronLock;
//! use moleculer_rs_sqlx::{Pg, PgOptions};
//!
//! let pg = Pg::new(PgOptions::new("postgres://localhost/app"));
//! let cron = Cron::new().lock(Arc::new(PgCronLock::new(pg)));
//! # let _ = cron;
//! ```

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use moleculer_rs_core::Result;
use moleculer_rs_cron::{CronLock, LockFuture};
use moleculer_rs_sqlx::{DbResultExt, Pg, retry_conflicts, sqlx};

/// How long claims are kept before they are deleted. Default.
const RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
/// Old claims are deleted once in this many claims.
const SWEEP_EVERY: u64 = 100;

/// A claim is a row `(job, slot)` in `cron_claims` (or the [`table`](Self::table) given): the
/// first node to insert it runs the slot.
///
/// Job names must be unique among everything that shares the table: two services with a job
/// `cleanup` would take each other's runs. Give each its own [`table`](Self::table) or job names.
pub struct PgCronLock {
    pg: Pg,
    claims: AtomicU64,
    table: String,
    retention: Duration,
}

impl std::fmt::Debug for PgCronLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgCronLock")
            .field("table", &self.table)
            .field("retention", &self.retention)
            .finish_non_exhaustive()
    }
}

impl PgCronLock {
    /// Claims in the database of `pg`.
    pub fn new(pg: Pg) -> Self {
        Self {
            pg,
            claims: AtomicU64::new(0),
            table: "cron_claims".to_owned(),
            retention: RETENTION,
        }
    }

    /// The table of the claims. Default `cron_claims`; `schema.table` is allowed.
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
        assert!(valid, "cron table name '{name}' is not a plain identifier");
        self.table = name;
        self
    }

    /// How long a claim is kept before it is deleted. Default 24 h. The latest claim of each job
    /// is always kept, so this only has to outlive the clock differences and delays between
    /// nodes; a claim deleted too soon lets that run happen twice. Nodes that share the table
    /// should use the same value.
    #[must_use]
    pub fn retention(mut self, retention: Duration) -> Self {
        self.retention = retention;
        self
    }

    /// Creates the table if it is not there; call it once the pool is open, or create the table
    /// in a migration: `(job text, slot bigint, claimed_at timestamptz, PRIMARY KEY (job, slot))`.
    pub async fn ensure_table(&self) -> Result<()> {
        // One node at a time: two `CREATE TABLE IF NOT EXISTS` at once can fail on a new database.
        let mut tx = self.pg.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("moleculer-rs:ensure:{}", self.table))
            .execute(&mut *tx)
            .await
            .map_db()?;
        // The table name was checked by `table` as a plain identifier, and every value is a bind:
        // that is why the SQL is given to sqlx as `AssertSqlSafe`.
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {} (
               job text NOT NULL,
               slot bigint NOT NULL,
               claimed_at timestamptz NOT NULL DEFAULT now(),
               PRIMARY KEY (job, slot)
             )",
            self.table
        );
        sqlx::query(sqlx::AssertSqlSafe(create))
            .execute(&mut *tx)
            .await
            .map_db()?;
        tx.commit().await
    }
}

impl CronLock for PgCronLock {
    fn claim<'a>(&'a self, job: &'a str, slot: u64) -> LockFuture<'a, Result<bool>> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let insert = format!(
                "INSERT INTO {} (job, slot) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                self.table
            );
            let inserted = retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(insert.as_str()))
                    .bind(job)
                    .bind(slot as i64)
                    .execute(&pool)
            })
            .await
            .map_db()?
            .rows_affected();
            if (self.claims.fetch_add(1, Ordering::Relaxed) + 1).is_multiple_of(SWEEP_EVERY) {
                let delete = format!(
                    "DELETE FROM {table} AS old
                     USING (SELECT job, max(claimed_at) AS latest FROM {table} GROUP BY job) AS kept
                     WHERE old.job = kept.job AND old.claimed_at < kept.latest
                       AND old.claimed_at < now() - make_interval(secs => $1)",
                    table = self.table
                );
                let keep = self.retention.as_secs_f64();
                tokio::spawn(async move {
                    let swept = retry_conflicts(|| {
                        sqlx::query(sqlx::AssertSqlSafe(delete.as_str()))
                            .bind(keep)
                            .execute(&pool)
                    })
                    .await;
                    if let Err(err) = swept {
                        tracing::warn!("cron: cannot delete old claims: {err}");
                    }
                });
            }
            Ok(inserted == 1)
        })
    }
}

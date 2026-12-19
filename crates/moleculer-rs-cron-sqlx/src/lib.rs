//! Postgres [`CronLock`] for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): with
//! the same database, each scheduled run of a job goes to one node.
//!
//! Use it through the `moleculer-rs` crate (`cron-sqlx` feature).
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

use std::sync::atomic::{AtomicU64, Ordering};

use moleculer_rs_core::Result;
use moleculer_rs_cron::{CronLock, LockFuture};
use moleculer_rs_sqlx::{DbResultExt, Pg, sqlx};

/// Claims are kept this long (in hours) before they are deleted.
const KEEP_HOURS: i32 = 24;
/// Old claims are deleted once in this many claims.
const SWEEP_EVERY: u64 = 100;

/// A claim is a row `(job, slot)` in `cron_claims`: the first node to insert it runs the slot.
pub struct PgCronLock {
    pg: Pg,
    claims: AtomicU64,
}

impl PgCronLock {
    /// Claims in the database of `pg`.
    pub fn new(pg: Pg) -> Self {
        Self {
            pg,
            claims: AtomicU64::new(0),
        }
    }

    /// Creates the table if it is not there; call it once the pool is open, or create the table
    /// in a migration: `(job text, slot bigint, claimed_at timestamptz, PRIMARY KEY (job, slot))`.
    pub async fn ensure_table(&self) -> Result<()> {
        let pool = self.pg.pool()?;
        // One node at a time: two `CREATE TABLE IF NOT EXISTS` at once can fail on a new database.
        let mut tx = pool.begin().await.map_db()?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('moleculer-rs:ensure:cron_claims'))")
            .execute(&mut *tx)
            .await
            .map_db()?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS cron_claims (
               job text NOT NULL,
               slot bigint NOT NULL,
               claimed_at timestamptz NOT NULL DEFAULT now(),
               PRIMARY KEY (job, slot)
             )",
        )
        .execute(&mut *tx)
        .await
        .map_db()?;
        tx.commit().await.map_db()
    }
}

impl CronLock for PgCronLock {
    fn claim<'a>(&'a self, job: &'a str, slot: u64) -> LockFuture<'a, Result<bool>> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let inserted = sqlx::query(
                "INSERT INTO cron_claims (job, slot) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            )
            .bind(job)
            .bind(slot as i64)
            .execute(&pool)
            .await
            .map_db()?
            .rows_affected();
            if (self.claims.fetch_add(1, Ordering::Relaxed) + 1).is_multiple_of(SWEEP_EVERY) {
                tokio::spawn(async move {
                    let swept = sqlx::query(
                        "DELETE FROM cron_claims WHERE claimed_at < now() - make_interval(hours => $1)",
                    )
                    .bind(KEEP_HOURS)
                    .execute(&pool)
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

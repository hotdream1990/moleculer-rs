//! A Postgres [`JobStore`] for `moleculer-rs-jobs`, the tracked background tasks of
//! [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): with the same database, a job
//! started on one node can be read, cancelled and counted against the limits from every node. It
//! is a task store, not a queue.
//!
//! This is a crate of its own: add it next to `moleculer-rs-jobs` and `use moleculer_rs_jobs_sqlx`.
//!
//! ```no_run
//! use std::sync::Arc;
//! use moleculer_rs_core::Service;
//! use moleculer_rs_jobs::Jobs;
//! use moleculer_rs_jobs_sqlx::PgJobStore;
//! use moleculer_rs_sqlx::{Pg, PgOptions};
//!
//! let pg = Pg::new(PgOptions::new("postgres://localhost/app"));
//! let jobs = Jobs::new(Arc::new(PgJobStore::new(pg.clone())));
//! // The database last: it starts first and stops last, around the jobs.
//! let service = Service::new("reports").mixin(jobs.service()).mixin(pg.service());
//! # let _ = service;
//! ```

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use moleculer_rs_core::{Error, Result, Value};
use moleculer_rs_jobs::{Admission, Job, JobError, JobFuture, JobStore, Limits, NewJob, Status};
use moleculer_rs_sqlx::{DbResultExt, Pg, retry_conflicts, sqlx};
use sqlx::{Row, postgres::PgRow};

/// How long a running job whose lease ran out is kept, for `fail_node` to report it.
const ORPHAN_KEEP: &str = "interval '1 day'";

/// Expired jobs are deleted when a job is created and none was deleted for this long (and when
/// the service starts), so a result does not stay in the table for days on a quiet service.
const SWEEP_EVERY_SECS: u64 = 600;

/// Jobs in the table `jobs` (or another, with [`table`](Self::table)).
pub struct PgJobStore {
    pg: Pg,
    table: String,
    /// When expired jobs were last deleted, in epoch seconds.
    swept: AtomicU64,
}

impl std::fmt::Debug for PgJobStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgJobStore")
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

impl PgJobStore {
    /// Jobs in the table `jobs` of the database of `pg`.
    pub fn new(pg: Pg) -> Self {
        Self {
            pg,
            table: "jobs".into(),
            swept: AtomicU64::new(0),
        }
    }

    /// Uses another table, e.g. `app.jobs`.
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
        assert!(valid, "jobs table name '{name}' is not a plain identifier");
        self.table = name;
        self
    }

    /// Creates the table and its indexes if they are not there, and brings a table of an earlier
    /// version up to date (the columns `meta` and `progress` are added, `owner` may be null). The
    /// service of [`Jobs`](moleculer_rs_jobs::Jobs) does it when it starts when the table or a
    /// column is missing; call it yourself to do it at another time. A table made by a migration
    /// needs `meta jsonb`, `progress jsonb` and a nullable `owner`. A table that is up to date is
    /// not locked.
    pub async fn ensure_table(&self) -> Result<()> {
        // The SQL of this store is built with `format!` from the table name, which `table`
        // checked as a plain identifier, and every value is a bind: that is why it is given to
        // sqlx as `AssertSqlSafe`.
        let (t, index) = (&self.table, self.table.replace('.', "_"));
        let statements = [
            format!(
                "CREATE TABLE IF NOT EXISTS {t} (
                   id text PRIMARY KEY,
                   kind text NOT NULL,
                   owner text,
                   node_id text NOT NULL,
                   meta jsonb,
                   status text NOT NULL DEFAULT 'running',
                   progress jsonb,
                   result jsonb,
                   error_code text,
                   error_message text,
                   created_at timestamptz NOT NULL DEFAULT now(),
                   expires_at timestamptz NOT NULL
                 )"
            ),
            format!(
                "CREATE INDEX IF NOT EXISTS {index}_running ON {t} (kind, owner) WHERE status = 'running'"
            ),
            format!(
                "CREATE INDEX IF NOT EXISTS {index}_node ON {t} (node_id) WHERE status = 'running'"
            ),
            format!("CREATE INDEX IF NOT EXISTS {index}_expires ON {t} (expires_at)"),
            // Tables of earlier versions: 0.1 has no `meta`, up to 0.5 no `progress` and an
            // `owner` that may not be null.
            format!("ALTER TABLE {t} ADD COLUMN IF NOT EXISTS meta jsonb"),
            format!("ALTER TABLE {t} ADD COLUMN IF NOT EXISTS progress jsonb"),
            format!("ALTER TABLE {t} ALTER COLUMN owner DROP NOT NULL"),
        ];
        // One node at a time: two `CREATE TABLE IF NOT EXISTS` at once can fail on a new database.
        let mut tx = self.pg.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("moleculer-rs:ensure:{t}"))
            .execute(&mut *tx)
            .await
            .map_db()?;
        // `ALTER TABLE` and `CREATE INDEX` lock the table even when they have nothing to do.
        let complete: bool = sqlx::query_scalar(
            "SELECT
               (SELECT count(*) FROM pg_attribute WHERE attrelid = to_regclass($1)
                  AND NOT attisdropped AND (attname IN ('meta', 'progress')
                  OR (attname = 'owner' AND NOT attnotnull))) = 3
               AND (SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
                  WHERE i.indrelid = to_regclass($1) AND c.relname IN
                  (lower($2 || '_running')::name, lower($2 || '_node')::name,
                   lower($2 || '_expires')::name)) = 3",
        )
        .bind(t)
        .bind(&index)
        .fetch_one(&mut *tx)
        .await
        .map_db()?;
        if complete {
            return tx.commit().await;
        }
        for sql in statements {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .execute(&mut *tx)
                .await
                .map_db()?;
        }
        tx.commit().await
    }

    fn sweep_sql(&self) -> String {
        format!(
            "DELETE FROM {} WHERE expires_at < now()
             AND (status <> 'running' OR expires_at < now() - {ORPHAN_KEEP})",
            self.table
        )
    }

    /// Whether expired jobs should be deleted now; true once for each interval.
    fn sweep_due(&self) -> bool {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let last = self.swept.load(Ordering::Relaxed);
        now.saturating_sub(last) >= SWEEP_EVERY_SECS
            && self
                .swept
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
    }

    fn columns() -> &'static str {
        "id, kind, owner, node_id, meta, status, progress, result, error_code, error_message"
    }
}

fn job(row: &PgRow) -> Result<Job> {
    let status: String = row.try_get("status").map_db()?;
    let status = Status::parse(&status)
        .ok_or_else(|| Error::server(format!("A job has the unknown status '{status}'")))?;
    let code: Option<String> = row.try_get("error_code").map_db()?;
    let message: Option<String> = row.try_get("error_message").map_db()?;
    let id: String = row.try_get("id").map_db()?;
    let kind: String = row.try_get("kind").map_db()?;
    let node_id: String = row.try_get("node_id").map_db()?;
    let mut job = Job::new(id, kind, node_id);
    job.owner = row.try_get("owner").map_db()?;
    job.meta = row
        .try_get::<Option<Value>, _>("meta")
        .map_db()?
        .unwrap_or(Value::Null);
    job.status = status;
    job.progress = row.try_get("progress").map_db()?;
    job.result = row.try_get("result").map_db()?;
    job.error = code.map(|code| JobError {
        code,
        message: message.unwrap_or_default(),
    });
    Ok(job)
}

impl JobStore for PgJobStore {
    fn init(&self) -> JobFuture<'_, ()> {
        Box::pin(async move {
            // A table that has what is needed is left alone: the role may not be allowed to create.
            let pool = self.pg.pool()?;
            let ready: bool = retry_conflicts(|| {
                sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_attribute
                       WHERE attrelid = to_regclass($1) AND attname = 'progress'
                         AND NOT attisdropped)",
                )
                .bind(&self.table)
                .fetch_one(&pool)
            })
            .await
            .map_db()?;
            if !ready {
                self.ensure_table().await?;
            }
            if self.sweep_due() {
                retry_conflicts(|| {
                    sqlx::query(sqlx::AssertSqlSafe(self.sweep_sql())).execute(&pool)
                })
                .await
                .map_db()?;
            }
            Ok(())
        })
    }

    fn create<'a>(&'a self, new: &'a NewJob, limits: Limits) -> JobFuture<'a, Admission> {
        Box::pin(async move {
            // The work of a transaction cannot borrow from `self` or `new`: it gets copies.
            let (t, new_job) = (self.table.clone(), new.clone());
            let lock = format!("moleculer-jobs:{t}:{}", new.kind);
            let counts = format!(
                "SELECT count(*) FILTER (WHERE owner = $2)::bigint AS owner, count(*)::bigint AS kind
                 FROM {t} WHERE kind = $1 AND status = 'running' AND expires_at > now()"
            );
            let insert = format!(
                "INSERT INTO {t} (id, kind, owner, node_id, meta, expires_at)
                 VALUES ($1, $2, $3, $4, $5, now() + make_interval(secs => $6))"
            );
            let admission = self
                .pg
                .transaction(move |tx| {
                    Box::pin(async move {
                        // The count must see what the holder of the lock before committed; a
                        // stricter default of the database would count from before the wait.
                        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                            .execute(&mut **tx)
                            .await
                            .map_db()?;
                        // One writer at a time per kind, so two nodes cannot both take the last place.
                        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                            .bind(lock)
                            .execute(&mut **tx)
                            .await
                            .map_db()?;
                        let row = sqlx::query(sqlx::AssertSqlSafe(counts.as_str()))
                            .bind(&new_job.kind)
                            .bind(&new_job.owner)
                            .fetch_one(&mut **tx)
                            .await
                            .map_db()?;
                        let owner: i64 = row.try_get("owner").map_db()?;
                        let kind: i64 = row.try_get("kind").map_db()?;
                        if new_job.owner.is_some()
                            && limits.per_owner.is_some_and(|max| owner >= max as i64)
                        {
                            return Ok(Admission::OwnerBusy);
                        }
                        if limits.per_kind.is_some_and(|max| kind >= max as i64) {
                            return Ok(Admission::AtCapacity);
                        }
                        sqlx::query(sqlx::AssertSqlSafe(insert.as_str()))
                            .bind(&new_job.id)
                            .bind(&new_job.kind)
                            .bind(&new_job.owner)
                            .bind(&new_job.node_id)
                            .bind((!new_job.meta.is_null()).then_some(&new_job.meta))
                            .bind(new_job.lease.as_secs_f64())
                            .execute(&mut **tx)
                            .await
                            .map_db()?;
                        Ok(Admission::Created)
                    })
                })
                .await?;
            if admission == Admission::Created && self.sweep_due() {
                let pool = self.pg.pool()?;
                let sql = self.sweep_sql();
                tokio::spawn(async move {
                    if let Err(err) = retry_conflicts(|| {
                        sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).execute(&pool)
                    })
                    .await
                    {
                        tracing::warn!("jobs: cannot delete expired jobs: {err}");
                    }
                });
            }
            Ok(admission)
        })
    }

    fn count_running<'a>(&'a self, kind: &'a str, owner: Option<&'a str>) -> JobFuture<'a, usize> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let sql = format!(
                "SELECT count(*)::bigint FROM {} WHERE kind = $1 AND status = 'running'
                 AND expires_at > now() AND ($2::text IS NULL OR owner = $2)",
                self.table
            );
            let count: i64 = retry_conflicts(|| {
                sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(kind)
                    .bind(owner)
                    .fetch_one(&pool)
            })
            .await
            .map_db()?;
            Ok(usize::try_from(count).unwrap_or_default())
        })
    }

    fn get<'a>(&'a self, id: &'a str) -> JobFuture<'a, Option<Job>> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let sql = format!(
                "SELECT {} FROM {} WHERE id = $1 AND expires_at > now()",
                Self::columns(),
                self.table
            );
            let row = retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(id)
                    .fetch_optional(&pool)
            })
            .await
            .map_db()?;
            row.as_ref().map(job).transpose()
        })
    }

    fn heartbeat<'a>(&'a self, id: &'a str, lease: Duration) -> JobFuture<'a, bool> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let sql = format!(
                "UPDATE {} SET expires_at = now() + make_interval(secs => $2)
                 WHERE id = $1 AND status = 'running'",
                self.table
            );
            let done = retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(id)
                    .bind(lease.as_secs_f64())
                    .execute(&pool)
            })
            .await
            .map_db()?;
            Ok(done.rows_affected() > 0)
        })
    }

    fn progress<'a>(&'a self, id: &'a str, progress: Value) -> JobFuture<'a, ()> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let sql = format!(
                "UPDATE {} SET progress = $2 WHERE id = $1 AND status = 'running'",
                self.table
            );
            retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(id)
                    .bind(&progress)
                    .execute(&pool)
            })
            .await
            .map_db()?;
            Ok(())
        })
    }

    fn finish<'a>(&'a self, id: &'a str, result: Value, ttl: Duration) -> JobFuture<'a, ()> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let sql = format!(
                "UPDATE {} SET status = 'done', result = $2,
                   expires_at = now() + make_interval(secs => $3)
                 WHERE id = $1 AND status = 'running'",
                self.table
            );
            retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(id)
                    .bind(&result)
                    .bind(ttl.as_secs_f64())
                    .execute(&pool)
            })
            .await
            .map_db()?;
            Ok(())
        })
    }

    fn fail<'a>(&'a self, id: &'a str, error: JobError, ttl: Duration) -> JobFuture<'a, ()> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let sql = format!(
                "UPDATE {} SET status = 'failed', error_code = $2, error_message = $3,
                   expires_at = now() + make_interval(secs => $4)
                 WHERE id = $1 AND status = 'running'",
                self.table
            );
            retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(id)
                    .bind(&error.code)
                    .bind(&error.message)
                    .bind(ttl.as_secs_f64())
                    .execute(&pool)
            })
            .await
            .map_db()?;
            Ok(())
        })
    }

    fn cancel<'a>(&'a self, id: &'a str, ttl: Duration) -> JobFuture<'a, bool> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let sql = format!(
                "UPDATE {} SET status = 'cancelled', expires_at = now() + make_interval(secs => $2)
                 WHERE id = $1 AND status = 'running' AND expires_at > now()",
                self.table
            );
            let done = retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(id)
                    .bind(ttl.as_secs_f64())
                    .execute(&pool)
            })
            .await
            .map_db()?;
            Ok(done.rows_affected() > 0)
        })
    }

    fn fail_node<'a>(
        &'a self,
        node_id: &'a str,
        error: JobError,
        ttl: Duration,
    ) -> JobFuture<'a, Vec<Job>> {
        self.fail_node_except(node_id, &[], error, ttl)
    }

    fn fail_node_except<'a>(
        &'a self,
        node_id: &'a str,
        keep: &'a [String],
        error: JobError,
        ttl: Duration,
    ) -> JobFuture<'a, Vec<Job>> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let sql = format!(
                "UPDATE {t} SET status = 'failed', error_code = $2, error_message = $3,
                   expires_at = now() + make_interval(secs => $4)
                 WHERE node_id = $1 AND status = 'running' AND expires_at > now() - {ORPHAN_KEEP}
                   AND NOT (id = ANY($5))
                 RETURNING {columns}",
                t = self.table,
                columns = Self::columns()
            );
            let rows = retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(node_id)
                    .bind(&error.code)
                    .bind(&error.message)
                    .bind(ttl.as_secs_f64())
                    .bind(keep)
                    .fetch_all(&pool)
            })
            .await
            .map_db()?;
            rows.iter().map(job).collect()
        })
    }

    fn fail_jobs<'a>(
        &'a self,
        ids: &'a [String],
        error: JobError,
        ttl: Duration,
    ) -> JobFuture<'a, Vec<Job>> {
        Box::pin(async move {
            let pool = self.pg.pool()?;
            let sql = format!(
                "UPDATE {t} SET status = 'failed', error_code = $2, error_message = $3,
                   expires_at = now() + make_interval(secs => $4)
                 WHERE id = ANY($1) AND status = 'running'
                 RETURNING {columns}",
                t = self.table,
                columns = Self::columns()
            );
            let rows = retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(ids)
                    .bind(&error.code)
                    .bind(&error.message)
                    .bind(ttl.as_secs_f64())
                    .fetch_all(&pool)
            })
            .await
            .map_db()?;
            rows.iter().map(job).collect()
        })
    }
}

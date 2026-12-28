//! Postgres store for the rate limits of
//! [moleculer-rs](https://github.com/hotdream1990/moleculer-rs)'s gateway, so that every node
//! counts in the same place.
//!
//! It is a crate of its own: add `moleculer-rs-rate-limit-sqlx` next to `moleculer-rs`.
//!
//! ```no_run
//! use moleculer_rs_rate_limit_sqlx::PgRateLimit;
//! use moleculer_rs_sqlx::{Pg, PgOptions};
//! use moleculer_rs_web::RateLimit;
//!
//! # async fn demo() -> moleculer_rs_core::Result<()> {
//! let pg = Pg::new(PgOptions::new("postgres://localhost/app"));
//! let store = PgRateLimit::new(pg).prefix("api");
//! store.ensure_table().await?; // once the pool is open; or create the table in a migration
//! let limit = RateLimit::default().limit(5).store(store.factory());
//! # let _ = limit;
//! # Ok(())
//! # }
//! ```

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use moleculer_rs_core::{Error, Result};
use moleculer_rs_sqlx::{DbResultExt, Pg, retry_conflicts, sqlx};
use moleculer_rs_web::{RateLimitStore, StoreFactory, StoreFuture};

/// Expired counters are deleted once in this many hits of a store.
const SWEEP_EVERY: u64 = 1000;

/// Longest key kept as it is, as in the memory store; a longer one is kept as its hash.
const MAX_KEY: i32 = 128;

/// The counters in one table, `rate_limit_buckets (key, count, reset_at)` unless
/// [`table`](Self::table) names another: a window is a slice of
/// the clock (`window` long, from the epoch), so every node agrees on it and on when it ends.
/// A hit is one atomic upsert.
///
/// Keys are what the limit's key function gives; one longer than 128 bytes is kept as its hash.
/// Several limits may share the table: the `prefix`, the window and the key make the row.
/// **Two limits with the same prefix, window and key are one counter**: give each limit its own
/// [`prefix`](Self::prefix) (the name of the rule), and use the same one only where a counter
/// should be shared, such as the same rule on several routes.
///
/// A window is a slice of the clock, not "N minutes since the first hit": the first hit of a
/// 15-minute window at minute 14 has one minute left, so a burst can be counted twice around the
/// edge, and `retryAfter` is the time to the end of the slice.
#[derive(Clone)]
pub struct PgRateLimit {
    pg: Pg,
    prefix: String,
    table: String,
    fail_open: bool,
    timeout: Duration,
}

impl std::fmt::Debug for PgRateLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgRateLimit")
            .field("prefix", &self.prefix)
            .field("table", &self.table)
            .field("fail_open", &self.fail_open)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl PgRateLimit {
    /// Counters in the database of `pg`. A failing database lets the request through.
    pub fn new(pg: Pg) -> Self {
        Self {
            pg,
            prefix: String::new(),
            table: "rate_limit_buckets".to_owned(),
            fail_open: true,
            timeout: Duration::from_secs(1),
        }
    }

    /// How long a hit may take before it counts as a database failure (see
    /// [`fail_closed`](Self::fail_closed)). Default 1 s: a slow or exhausted database must not
    /// make every request wait.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Names this limit in the row keys. Give each limit (rule) its own, so two rules or two
    /// services never share a counter.
    #[must_use]
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    /// The table of the counters. Default `rate_limit_buckets`; `schema.table` is allowed.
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
            "rate limit table name '{name}' is not a plain identifier"
        );
        self.table = name;
        self
    }

    /// When the database fails, fail the request with its error instead of letting it through
    /// (the default, which logs the error): choose it where a limit guards something costly.
    #[must_use]
    pub fn fail_closed(mut self) -> Self {
        self.fail_open = false;
        self
    }

    /// Creates the table and its index if they are not there. On a table that has its index it
    /// does not block writes.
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
        let (t, index) = (&self.table, self.table.replace('.', "_"));
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {t} (
               key text PRIMARY KEY,
               count bigint NOT NULL,
               reset_at timestamptz NOT NULL
             )"
        );
        sqlx::query(sqlx::AssertSqlSafe(create))
            .execute(&mut *tx)
            .await
            .map_db()?;
        // `CREATE INDEX IF NOT EXISTS` locks out writers even when the index is there.
        let indexed: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
               WHERE i.indrelid = to_regclass($1) AND c.relname = lower($2)::name)",
        )
        .bind(t)
        .bind(format!("{index}_reset_at"))
        .fetch_one(&mut *tx)
        .await
        .map_db()?;
        if !indexed {
            let sql = format!("CREATE INDEX IF NOT EXISTS {index}_reset_at ON {t} (reset_at)");
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&mut *tx)
                .await
                .map_db()?;
        }
        tx.commit().await
    }

    /// For [`RateLimit::store`](moleculer_rs_web::RateLimit::store): makes the store of a limit
    /// from its window.
    pub fn factory(&self) -> StoreFactory {
        let base = self.clone();
        Arc::new(move |window| {
            let t = &base.table;
            Arc::new(Store {
                hit_sql: format!(
                    "INSERT INTO {t} AS b (key, count, reset_at)
                     VALUES ($1 || CASE WHEN octet_length($3) > $4
                                        THEN 'h:' || encode(sha256(convert_to($3, 'UTF8')), 'hex')
                                        ELSE $3 END,
                             1, to_timestamp($2::float8 / 1000.0))
                     ON CONFLICT (key) DO UPDATE SET count = b.count + 1
                     RETURNING b.count::bigint"
                ),
                base: base.clone(),
                window,
                hits: AtomicU64::new(0),
            })
        })
    }
}

struct Store {
    base: PgRateLimit,
    hit_sql: String,
    window: Duration,
    hits: AtomicU64,
}

impl Store {
    fn window_ms(&self) -> u64 {
        (self.window.as_millis() as u64).max(1)
    }

    /// The end of the current window, as epoch milliseconds.
    fn window_end(&self) -> u64 {
        let w = self.window_ms();
        (epoch_ms() / w + 1) * w
    }

    /// The start of the row key: the part that is the same for every key of this window.
    fn row_prefix(&self, end: u64) -> String {
        format!("{}:{}:{end}:", self.base.prefix, self.window_ms())
    }

    async fn count(&self, key: &str) -> Result<u64> {
        let pool = self.base.pg.pool()?;
        let end = self.window_end();
        // A key from a client can be long, and Postgres refuses a NUL in text.
        let key = key.replace('\0', "");
        let prefix = self.row_prefix(end);
        let hit = retry_conflicts(|| {
            sqlx::query_scalar(sqlx::AssertSqlSafe(self.hit_sql.as_str()))
                .bind(&prefix)
                .bind(end as f64)
                .bind(&key)
                .bind(MAX_KEY)
                .fetch_one(&pool)
        });
        let count: i64 = match tokio::time::timeout(self.base.timeout, hit).await {
            Ok(done) => done.map_db()?,
            Err(_) => {
                return Err(Error::retryable_error(
                    "Rate limit store timed out",
                    503,
                    "DB_TIMEOUT",
                ));
            }
        };
        if (self.hits.fetch_add(1, Ordering::Relaxed) + 1).is_multiple_of(SWEEP_EVERY) {
            let delete = format!(
                "DELETE FROM {} WHERE reset_at < now() - interval '1 minute'",
                self.base.table
            );
            tokio::spawn(async move {
                // A minute of margin: the window ends by the clock of a node, this is the database's.
                let swept = retry_conflicts(|| {
                    sqlx::query(sqlx::AssertSqlSafe(delete.as_str())).execute(&pool)
                })
                .await;
                if let Err(err) = swept {
                    tracing::warn!("rate limit: cannot delete expired counters: {err}");
                }
            });
        }
        Ok(count.max(0) as u64)
    }
}

impl RateLimitStore for Store {
    fn inc<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<u64, Error>> {
        Box::pin(async move {
            match self.count(key).await {
                Err(err) if self.base.fail_open => {
                    tracing::error!("rate limit: the database failed, the request goes on: {err}");
                    Ok(0)
                }
                other => other,
            }
        })
    }

    fn reset(&self) -> StoreFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            let pool = self.base.pg.pool()?;
            let start = format!("{}:{}:", self.base.prefix, self.window_ms());
            let delete = format!("DELETE FROM {} WHERE starts_with(key, $1)", self.base.table);
            retry_conflicts(|| {
                sqlx::query(sqlx::AssertSqlSafe(delete.as_str()))
                    .bind(&start)
                    .execute(&pool)
            })
            .await
            .map_db()?;
            Ok(())
        })
    }

    fn reset_time(&self) -> u64 {
        self.window_end()
    }
}

fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

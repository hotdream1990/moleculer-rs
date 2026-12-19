// The pool, opened and closed with the service.

use std::{
    fmt,
    sync::{
        Arc, PoisonError, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use moleculer_rs_core::{Error, Result, Service};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::sync::Mutex;

use crate::{
    error::{DbResultExt, db_error},
    tx::{Tx, TxFuture},
};

/// How the pool is opened. Build it with [`new`](Self::new) and change a field with struct
/// update: `PgOptions { max_connections: 20, ..PgOptions::new(url) }`.
#[derive(Clone)]
pub struct PgOptions {
    /// `postgres://user:password@host:5432/database`.
    pub url: String,
    /// Most connections. Default 10. For very short queries the pool is what limits throughput:
    /// in a measured service a pool of 50 gave 30 percent more requests per second than 20.
    pub max_connections: u32,
    /// Connections kept open. Default 0.
    pub min_connections: u32,
    /// How long a query waits for a free connection before it fails with 503. Default 10 s.
    pub acquire_timeout: Duration,
    /// How long a connection may sit idle before it is closed. Default 30 s.
    pub idle_timeout: Duration,
    /// `statement_timeout` of each connection: a query that runs longer is cancelled. Default:
    /// the server's.
    pub statement_timeout: Option<Duration>,
    /// `idle_in_transaction_session_timeout`: a transaction left open this long is closed.
    /// Default: the server's.
    pub idle_in_transaction_timeout: Option<Duration>,
    /// `application_name` shown in `pg_stat_activity`. Default: none.
    pub application_name: Option<String>,
    /// Extra tries when the database is not reachable yet (network error, "starting up", "too
    /// many connections"), as when it starts together with the service. A wrong password or
    /// database name fails at once. Default 30.
    pub connect_retries: u32,
    /// Wait between two tries. Default 2 s.
    pub retry_delay: Duration,
    /// Ping a connection that was idle before a query uses it, and replace it when it is dead.
    /// Default true. The ping is one more round trip to the database for every query: turning
    /// it off took a 1.5 ms query from 2.2 ms to 1.5 ms and gave 30 to 40 percent more requests
    /// per second in a measured service (the gain is smaller on a fast network). Then a query
    /// that finds a connection the server has closed (restart, failover, a firewall that drops
    /// idle connections) fails once with 503 and the next one gets a new connection; keep
    /// `idle_timeout` below the time after which the network drops idle connections.
    pub test_before_acquire: bool,
}

/// The url with the password hidden, for logs.
fn redact(url: &str) -> String {
    let mut out = url.to_owned();
    if let Some(start) = out.find("://").map(|i| i + 3) {
        let end = out[start..]
            .find(['/', '?'])
            .map_or(out.len(), |i| start + i);
        if let Some(at) = out[start..end].rfind('@').map(|i| start + i)
            && let Some(colon) = out[start..at].find(':').map(|i| start + i)
        {
            out.replace_range(colon + 1..at, "***");
        }
    }
    if let Some(i) = out.find("password=") {
        let from = i + "password=".len();
        let to = out[from..].find('&').map_or(out.len(), |j| from + j);
        out.replace_range(from..to, "***");
    }
    out
}

impl fmt::Debug for PgOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgOptions")
            .field("url", &redact(&self.url))
            .field("max_connections", &self.max_connections)
            .field("min_connections", &self.min_connections)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("idle_timeout", &self.idle_timeout)
            .field("statement_timeout", &self.statement_timeout)
            .field(
                "idle_in_transaction_timeout",
                &self.idle_in_transaction_timeout,
            )
            .field("application_name", &self.application_name)
            .field("connect_retries", &self.connect_retries)
            .field("retry_delay", &self.retry_delay)
            .field("test_before_acquire", &self.test_before_acquire)
            .finish()
    }
}

impl PgOptions {
    /// Options for `url` with the defaults.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            max_connections: 10,
            min_connections: 0,
            acquire_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(30),
            statement_timeout: None,
            idle_in_transaction_timeout: None,
            application_name: None,
            connect_retries: 30,
            retry_delay: Duration::from_secs(2),
            test_before_acquire: true,
        }
    }

    fn connect_options(&self) -> Result<PgConnectOptions> {
        let mut options: PgConnectOptions = self.url.parse().map_db()?;
        if let Some(name) = &self.application_name {
            options = options.application_name(name);
        }
        let ms = |d: Duration| d.as_millis().to_string();
        let timeouts = [
            ("statement_timeout", self.statement_timeout),
            (
                "idle_in_transaction_session_timeout",
                self.idle_in_transaction_timeout,
            ),
        ];
        let set: Vec<(&str, String)> = timeouts
            .into_iter()
            .filter_map(|(key, value)| Some((key, ms(value?))))
            .collect();
        Ok(match set.is_empty() {
            true => options,
            false => options.options(set),
        })
    }
}

/// A handle to the pool; clone it into the services that use the database. The pool is opened by
/// [`connect`](Self::connect), or by the mixin [`service`](Self::service) when the broker starts.
#[derive(Clone)]
pub struct Pg {
    shared: Arc<Shared>,
}

struct Shared {
    options: PgOptions,
    pool: RwLock<Option<PgPool>>,
    /// Services started that use the pool; the last one to stop closes it. The lock also keeps
    /// two services from opening a pool each, and a stop from closing under a start.
    users: Mutex<usize>,
}

impl Pg {
    /// A handle that is not connected yet.
    pub fn new(options: PgOptions) -> Self {
        Self {
            shared: Arc::new(Shared {
                options,
                pool: RwLock::new(None),
                users: Mutex::new(0),
            }),
        }
    }

    /// A mixin for the services that use the database: it connects when the broker starts them
    /// (retrying as [`PgOptions::connect_retries`] says) and closes the pool when it stops.
    /// Several services may mix it in; the pool opens with the first and closes with the last.
    pub fn service(&self) -> Service {
        let (start, stop) = (self.clone(), self.clone());
        // Whether this service is counted, so a stop without a start (or a second stop) does not
        // take another service's place.
        let counted = Arc::new(AtomicBool::new(false));
        let started = counted.clone();
        Service::new("$pg")
            .on_started(move |_| {
                let (pg, counted) = (start.clone(), started.clone());
                async move {
                    let mut users = pg.shared.users.lock().await;
                    pg.open().await?;
                    *users += 1;
                    counted.store(true, Ordering::Release);
                    Ok(())
                }
            })
            .on_stopped(move |_| {
                let (pg, counted) = (stop.clone(), counted.clone());
                async move {
                    if counted.swap(false, Ordering::AcqRel) {
                        let mut users = pg.shared.users.lock().await;
                        *users = users.saturating_sub(1);
                        if *users == 0 {
                            pg.shut().await;
                        }
                    }
                    Ok(())
                }
            })
    }

    /// Opens the pool if it is not open, waiting for the database as the options say.
    pub async fn connect(&self) -> Result<()> {
        let _users = self.shared.users.lock().await;
        self.open().await
    }

    /// Opens the pool when it is not open. The caller holds the `users` lock.
    async fn open(&self) -> Result<()> {
        if self.slot().is_some() {
            return Ok(());
        }
        let options = &self.shared.options;
        let connect = options.connect_options()?;
        let mut tries = 0;
        let pool = loop {
            let pool = PgPoolOptions::new()
                .max_connections(options.max_connections)
                .min_connections(options.min_connections)
                .acquire_timeout(options.acquire_timeout)
                .idle_timeout(options.idle_timeout)
                .test_before_acquire(options.test_before_acquire)
                .connect_with(connect.clone())
                .await;
            match pool {
                Ok(pool) => break pool,
                Err(err) if tries < options.connect_retries && is_starting_up(&err) => {
                    tries += 1;
                    tracing::warn!("Postgres is not reachable (try {tries}): {err}");
                    tokio::time::sleep(options.retry_delay).await;
                }
                Err(err) => return Err(db_error(err)),
            }
        };
        *self
            .shared
            .pool
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(pool);
        Ok(())
    }

    /// Closes the pool after the queries that run have finished.
    pub async fn close(&self) {
        let _users = self.shared.users.lock().await;
        self.shut().await;
    }

    async fn shut(&self) {
        let pool = self
            .shared
            .pool
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(pool) = pool {
            pool.close().await;
        }
    }

    /// The pool, to give to sqlx as an executor. A clone is cheap. Fails with 503
    /// `DB_NOT_STARTED` before the pool is open.
    pub fn pool(&self) -> Result<PgPool> {
        self.slot()
            .ok_or_else(|| Error::new("Database is not started", 503, "DB_NOT_STARTED"))
    }

    /// `SELECT 1`: whether the database answers; for a health check.
    pub async fn ping(&self) -> Result<()> {
        let pool = self.pool()?;
        sqlx::query("SELECT 1").execute(&pool).await.map_db()?;
        Ok(())
    }

    /// Starts a transaction. Take what you need from the pool before this, not while it is open:
    /// a second connection taken while holding one can exhaust the pool.
    pub async fn begin(&self) -> Result<Tx> {
        let inner = self.pool()?.begin().await.map_db()?;
        Ok(Tx::new(inner))
    }

    /// Runs `work` in a transaction: it commits (and runs the after-commit hooks) when `work`
    /// returns `Ok`, and rolls back when it returns `Err`.
    ///
    /// ```ignore
    /// let id = pg.transaction(|tx| Box::pin(async move {
    ///     let id = sqlx::query_scalar("INSERT ... RETURNING id").fetch_one(&mut **tx).await.map_db()?;
    ///     Ok(id)
    /// })).await?;
    /// ```
    pub async fn transaction<T, F>(&self, work: F) -> Result<T>
    where
        F: for<'t> FnOnce(&'t mut Tx) -> TxFuture<'t, T>,
    {
        let mut tx = self.begin().await?;
        match work(&mut tx).await {
            Ok(value) => {
                tx.commit().await?;
                Ok(value)
            }
            Err(err) => {
                // The error of the work is the one to report.
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    fn slot(&self) -> Option<PgPool> {
        self.shared
            .pool
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Whether a failed connection is worth another try: the database is not there yet, not that the
/// settings are wrong.
fn is_starting_up(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut => true,
        sqlx::Error::Database(db) => {
            // 57P03 cannot_connect_now (starting up), 53300 too_many_connections.
            matches!(db.code().as_deref(), Some("57P03" | "53300"))
        }
        _ => false,
    }
}

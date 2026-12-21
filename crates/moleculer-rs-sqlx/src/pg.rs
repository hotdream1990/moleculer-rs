// The pool, opened and closed with the service.

use std::{
    fmt,
    sync::{
        Arc, PoisonError, RwLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use moleculer_rs_core::{Error, Result, Service};
use sqlx::{
    PgPool, Postgres,
    pool::PoolConnection,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::{sync::Mutex, task::JoinHandle};

use crate::{
    error::{DbResultExt, db_error},
    fast::{FastConn, FastPool},
    tx::{Tx, TxFuture},
    watch::{Target, Watch},
};

/// How often the gauges of the pool are read, when metrics are on.
const SAMPLE_EVERY: Duration = Duration::from_secs(1);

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
    ///
    /// It also bounds [`test_after_idle`](Self::test_after_idle): the pool's upkeep takes each idle
    /// connection and puts it back every `min(idle_timeout, max_lifetime)`, which restarts its
    /// idle time, so a connection is never seen idle for longer than that.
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
    /// Default true; see [`test_after_idle`](Self::test_after_idle) for which connections it
    /// pings. A ping is one more round trip to the database. Turning it off altogether took a
    /// 1.5 ms query from 2.2 ms to 1.5 ms and gave 30 to 40 percent more requests per second in
    /// a measured service; then a query that finds a connection the server has closed (restart,
    /// failover, a firewall that drops idle connections) fails once with 503 and the next one
    /// gets a new connection. Keep `idle_timeout` below the time after which the network drops
    /// idle connections.
    pub test_before_acquire: bool,
    /// With `test_before_acquire`: ping only a connection that was idle at least this long.
    /// Default 1 s; `None` pings every idle connection.
    ///
    /// The pool of sqlx tests a connection when a query gives it back (it always pings it), so the
    /// ping of one used a moment ago only adds a round trip: skipping it gave the speed of
    /// `test_before_acquire: false` in a measured pool (twice the queries per second where a
    /// round trip takes about 1 ms; on the same host no change in speed and a fourth less CPU per
    /// query). The pool of [`Pg::fast_pool`] does not ping on release after a query that ended
    /// normally, and tests a connection that sat idle as this setting says; one that went back
    /// after an error, a cancelled query or a transaction left open is always pinged first.
    ///
    /// The price: when the server goes away just after a query used a connection (restart,
    /// failover), the next query on it fails once with 503. For 5 s after a ping fails, after a
    /// call that could not reach the database (an error made by [`db_error`]) or after the
    /// health check saw the database down or back, every idle connection is pinged again, so
    /// that is a few queries, not one per connection: while the server restarted under load
    /// about 4 more queries failed than with a ping before every query (10 against 6, most of
    /// them the queries that were running when it stopped).
    ///
    /// Keep the default for most services; use `None` for one that must not lose a query to a
    /// restart and sits next to its database. Keep `idle_timeout` below the time after which
    /// the network drops idle connections.
    ///
    /// The threshold only works below `min(idle_timeout, max_lifetime)` (30 s with the defaults;
    /// the pool's `max_lifetime` is 30 min): the pool's upkeep puts every idle connection back
    /// that often, which restarts its idle time, so a connection is never seen idle for longer.
    /// A threshold at or above that never pings, and a connection the server closed fails its
    /// query. Use 1 to 5 s; for a higher one raise `idle_timeout` above it, or use `None` to ping
    /// every time. The pool logs a warning when it opens with a threshold that cannot be reached.
    pub test_after_idle: Option<Duration>,
    /// Look at the database this often with a connection of its own, outside the pool (opened,
    /// pinged and closed), so `$pg.connected`, `$pg.disconnected` and the `moleculer.pg.*`
    /// metrics follow a service that nobody calls. Default: off. A few seconds is enough
    /// (`Some(Duration::from_secs(5))`); it costs one short connection per check. Without it a
    /// lost database is noticed by the calls that go through [`Pg::acquire`], [`Pg::begin`],
    /// [`Pg::transaction`] and [`Pg::ping`], not by a query run on [`Pg::pool`].
    pub health_interval: Option<Duration>,
}

/// The time above which the pool never sees a connection idle, when `test_after_idle` is at or
/// above it (so no ping ever happens). The upkeep of the pool takes every idle connection and puts
/// it back every `min(idle_timeout, max_lifetime)`, which restarts its idle time.
fn unreachable_idle_threshold(
    test_after_idle: Option<Duration>,
    idle_timeout: Duration,
    max_lifetime: Option<Duration>,
) -> Option<Duration> {
    let cap = max_lifetime.map_or(idle_timeout, |life| life.min(idle_timeout));
    test_after_idle.filter(|after| *after >= cap).map(|_| cap)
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
            .field("test_after_idle", &self.test_after_idle)
            .field("health_interval", &self.health_interval)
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
            test_after_idle: Some(Duration::from_secs(1)),
            health_interval: None,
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
/// The mixin also sends `$pg.connected` and `$pg.disconnected` and fills the `moleculer.pg.*`
/// metrics; see [`service`](Self::service).
#[derive(Clone)]
pub struct Pg {
    shared: Arc<Shared>,
}

struct Shared {
    options: PgOptions,
    pool: RwLock<Option<PgPool>>,
    /// The pool without a ping on release, once [`Pg::fast_pool`] has made it.
    fast: RwLock<Option<FastPool>>,
    /// Services started that use the pool; the last one to stop closes it. The lock also keeps
    /// two services from opening a pool each, and a stop from closing under a start.
    users: Mutex<usize>,
    /// Whether the database answers, with its events and metrics. Its own `Arc`, so the hooks of
    /// the pool, which the pool keeps, do not keep `Shared` (and the pool with it) alive.
    watch: Arc<Watch>,
    /// The tasks that sample the gauges and check the database, while the pool is open.
    tasks: std::sync::Mutex<Vec<JoinHandle<()>>>,
}

impl Pg {
    /// A handle that is not connected yet.
    pub fn new(options: PgOptions) -> Self {
        let target = options.connect_options().map(|o| Target::of(&o));
        Self {
            shared: Arc::new(Shared {
                watch: Arc::new(Watch::new(target.unwrap_or_default())),
                options,
                pool: RwLock::new(None),
                fast: RwLock::new(None),
                users: Mutex::new(0),
                tasks: std::sync::Mutex::default(),
            }),
        }
    }

    /// A mixin for the services that use the database: it connects when the broker starts them
    /// (retrying as [`PgOptions::connect_retries`] says) and closes the pool when it stops.
    /// Several services may mix it in; the pool opens with the first and closes with the last.
    ///
    /// It also tells the broker how the database is doing, as the transporter does.
    ///
    /// Local events, sent when the state changes (not repeated while it stays); a service
    /// listens as for `$node.disconnected`, with `Event::new("$pg.disconnected", ..)`:
    ///
    /// - `$pg.connected` `{ host, port, database, wasReconnect }`: the pool opened
    ///   (`wasReconnect` false), or the database is back after `$pg.disconnected` (true).
    /// - `$pg.disconnected` `{ host, port, database, error }`: the database cannot be reached.
    ///
    /// The password and the url are never in a payload. Without [`PgOptions::health_interval`]
    /// only [`acquire`](Self::acquire), [`begin`](Self::begin), [`transaction`](Self::transaction)
    /// and [`ping`](Self::ping) notice a lost database.
    ///
    /// With metrics on in the broker (`BrokerBuilder::metrics`), labelled `host`, `port` and
    /// `database`: gauges `moleculer.pg.connected` and `moleculer.pg.pool.{size,idle,active}`
    /// (read every second), histogram `moleculer.pg.pool.acquire.time` (ms, of
    /// [`acquire`](Self::acquire) only: a query run on [`pool`](Self::pool) is not timed), and
    /// counters `moleculer.pg.pool.acquire.timeout.total`, `moleculer.pg.ping.total`,
    /// `moleculer.pg.ping.error.total` and `moleculer.pg.connection.error.total`.
    ///
    /// A pool opened with [`connect`](Self::connect) alone has neither events nor metrics.
    ///
    /// ```no_run
    /// # use moleculer_rs_core::{Context, Event, Service};
    /// # use moleculer_rs_sqlx::{Pg, PgOptions};
    /// # let pg = Pg::new(PgOptions::new("postgres://localhost/app"));
    /// let users = Service::new("users")
    ///     .mixin(pg.service())
    ///     .event(Event::new("$pg.connected", |ctx: Context| async move {
    ///         println!("database up (again: {})", ctx.params["wasReconnect"]);
    ///         Ok(())
    ///     }));
    /// ```
    pub fn service(&self) -> Service {
        let (start, stop) = (self.clone(), self.clone());
        // Whether this service is counted, so a stop without a start (or a second stop) does not
        // take another service's place.
        let counted = Arc::new(AtomicBool::new(false));
        let started = counted.clone();
        Service::new("$pg")
            .on_started(move |broker| {
                let (pg, counted) = (start.clone(), started.clone());
                async move {
                    let mut users = pg.shared.users.lock().await;
                    pg.shared.watch.attach(&broker);
                    if let Err(err) = pg.open().await {
                        if *users == 0 {
                            pg.shared.watch.detach();
                        }
                        return Err(err);
                    }
                    pg.watch_tasks();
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
        if options.test_before_acquire {
            // `max_lifetime` is the default of the pool: `pool_options` does not change it.
            let max_lifetime = PgPoolOptions::new().get_max_lifetime();
            let cap = unreachable_idle_threshold(
                options.test_after_idle,
                options.idle_timeout,
                max_lifetime,
            );
            if let Some((after, cap)) = options.test_after_idle.zip(cap) {
                tracing::warn!(
                    "test_after_idle ({after:?}) is not below min(idle_timeout, max_lifetime) \
                     ({cap:?}), so no connection is ever pinged before a query: use 1 to 5 s, raise \
                     idle_timeout above it, or set test_after_idle to None to ping every time"
                );
            }
        }
        let mut tries = 0;
        let pool = loop {
            let pool = self.pool_options().connect_with(connect.clone()).await;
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

    /// The pool settings, with the hooks that keep the state of the database up to date.
    fn pool_options(&self) -> PgPoolOptions {
        let options = &self.shared.options;
        let watch = self.shared.watch.clone();
        let pool_options = PgPoolOptions::new()
            .max_connections(options.max_connections)
            .min_connections(options.min_connections)
            .acquire_timeout(options.acquire_timeout)
            .idle_timeout(options.idle_timeout)
            // The ping is ours, to count it and to skip it for a connection used a moment ago.
            .test_before_acquire(false)
            .after_connect({
                let watch = watch.clone();
                move |_, _| {
                    let watch = watch.clone();
                    Box::pin(async move {
                        watch.up();
                        Ok(())
                    })
                }
            });
        if !options.test_before_acquire {
            return pool_options;
        }
        let after_idle = options.test_after_idle;
        pool_options.before_acquire(move |conn, meta| {
            let watch = watch.clone();
            Box::pin(async move { watch.check(conn, meta.idle_for, after_idle).await })
        })
    }

    /// Starts the tasks that read the gauges (when the broker has metrics) and check the
    /// database (with `health_interval`), once. The caller holds the `users` lock.
    fn watch_tasks(&self) {
        let mut tasks = self
            .shared
            .tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !tasks.is_empty() {
            return;
        }
        let shared = Arc::downgrade(&self.shared);
        if self.shared.watch.has_metrics() {
            tasks.push(tokio::spawn(sample(shared.clone())));
        }
        if let Some(every) = self.shared.options.health_interval {
            tasks.push(tokio::spawn(check(shared, every)));
        }
    }

    /// Closes the pool after the queries that run have finished.
    pub async fn close(&self) {
        let _users = self.shared.users.lock().await;
        self.shut().await;
    }

    async fn shut(&self) {
        let tasks: Vec<_> = self
            .shared
            .tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
            .collect();
        for task in tasks {
            task.abort();
        }
        // The pool of sqlx leaves its slot first: `fast_pool` opens its pool only while that slot is
        // full (checked under the lock of its own), so none can open once this has begun.
        let pool = self
            .shared
            .pool
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let fast = self
            .shared
            .fast
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(fast) = fast {
            fast.close().await;
        }
        if let Some(pool) = pool {
            pool.close().await;
        }
        self.shared.watch.detach();
    }

    /// The pool, to give to sqlx as an executor. A clone is cheap. Fails with 503
    /// `DB_NOT_STARTED` before the pool is open.
    pub fn pool(&self) -> Result<PgPool> {
        self.slot()
            .ok_or_else(|| Error::new("Database is not started", 503, "DB_NOT_STARTED"))
    }

    /// A pool that does not ping a connection when it comes back, to give to sqlx as an executor
    /// where [`pool`](Self::pool) goes. A clone is cheap. Fails with 503 `DB_NOT_STARTED` before
    /// the database is open.
    ///
    /// sqlx pings every connection that returns to its pool: a round trip while the connection is
    /// still held, so a query costs two, and no option of sqlx turns it off. This pool trusts a
    /// connection whose query ended normally and only checks one that may be in a state nobody
    /// knows (see [`FastPool`]). In a measured service that doubled the queries per second of a
    /// route that reads with one short query.
    ///
    /// It is opened on the first call, with the settings of [`PgOptions`] (`max_connections`,
    /// `min_connections`, `acquire_timeout`, `idle_timeout`, `test_before_acquire`,
    /// `test_after_idle`), and from then on [`begin`](Self::begin),
    /// [`transaction`](Self::transaction) and [`ping`](Self::ping) go through it, so a service
    /// that takes it once uses this pool and not the other. [`pool`](Self::pool) and
    /// [`acquire`](Self::acquire) still give the pool of sqlx, which keeps the connection that
    /// proved the database was there until `idle_timeout`; a service that takes both has two
    /// pools, up to `max_connections` each. Take one.
    ///
    /// The events and metrics of the mixin work with it: `moleculer.pg.pool.*` count both pools.
    pub fn fast_pool(&self) -> Result<FastPool> {
        if let Some(pool) = self.fast_slot() {
            return Ok(pool);
        }
        let options = &self.shared.options;
        let connect = options.connect_options()?;
        let mut slot = self
            .shared
            .fast
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        // Under the lock, so a `close` that is taking the pools sees this one or none.
        if self.slot().is_none() {
            return Err(Error::new("Database is not started", 503, "DB_NOT_STARTED"));
        }
        let pool =
            slot.get_or_insert_with(|| FastPool::new(options, connect, self.shared.watch.clone()));
        Ok(pool.clone())
    }

    /// A connection of [`fast_pool`](Self::fast_pool), for several statements on the same one,
    /// with the wait for it in the metrics (`moleculer.pg.pool.acquire.time`, `.timeout.total`),
    /// as [`acquire`](Self::acquire) does for the pool of sqlx. When it is dropped it is pinged,
    /// in a task of its own; see [`FastPool::acquire`].
    pub async fn lease(&self) -> Result<FastConn> {
        let pool = self.fast_pool()?;
        let start = Instant::now();
        let conn = pool.acquire().await.map_err(|e| self.failed(e))?;
        self.shared.watch.acquired(start.elapsed());
        Ok(conn)
    }

    /// A connection of the pool, as `pool().acquire()` gives it, with the wait for it in the
    /// metrics (`moleculer.pg.pool.acquire.time`, `.timeout.total`). Fails with 503 as a query
    /// does when none comes within `acquire_timeout`.
    pub async fn acquire(&self) -> Result<PoolConnection<Postgres>> {
        let pool = self.pool()?;
        let start = Instant::now();
        let conn = pool.acquire().await.map_err(|e| self.failed(e))?;
        self.shared.watch.acquired(start.elapsed());
        Ok(conn)
    }

    /// `SELECT 1`: whether the database answers; for a health check.
    pub async fn ping(&self) -> Result<()> {
        let query = sqlx::query("SELECT 1");
        match self.fast_slot() {
            Some(fast) => query.execute(&fast).await,
            None => query.execute(&self.pool()?).await,
        }
        .map_err(|e| self.failed(e))?;
        self.shared.watch.alive();
        Ok(())
    }

    /// Starts a transaction. Take what you need from the pool before this, not while it is open:
    /// a second connection taken while holding one can exhaust the pool.
    pub async fn begin(&self) -> Result<Tx> {
        let tx = match self.fast_slot() {
            Some(fast) => fast.begin().await,
            None => self.pool()?.begin().await.map(Tx::new),
        }
        .map_err(|e| self.failed(e))?;
        self.shared.watch.alive();
        Ok(tx)
    }

    /// A failed call through the pool, as the error it returns.
    fn failed(&self, err: sqlx::Error) -> Error {
        self.shared.watch.failed(&err);
        db_error(err)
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

    fn fast_slot(&self) -> Option<FastPool> {
        self.shared
            .fast
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn slot(&self) -> Option<PgPool> {
        self.shared
            .pool
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Reads the gauges of the pool until the pool is closed.
async fn sample(shared: Weak<Shared>) {
    let mut tick = tokio::time::interval(SAMPLE_EVERY);
    loop {
        tick.tick().await;
        let Some(pg) = shared.upgrade().map(|shared| Pg { shared }) else {
            return;
        };
        // Nothing is sampled before the pool opens or after it closes; while it is open, a pool
        // that has shrunk to no connection says so.
        let Some(pool) = pg.slot() else {
            continue;
        };
        let (mut size, mut idle) = (pool.size() as usize, pool.num_idle());
        if let Some(pool) = pg.fast_slot() {
            size += pool.size();
            idle += pool.num_idle();
        }
        pg.shared.watch.sample(size, idle);
    }
}

/// Looks at the database every `every` until the pool is closed.
async fn check(shared: Weak<Shared>, every: Duration) {
    // A zero period would panic, and nobody wants a connection every few milliseconds.
    let every = every.max(Duration::from_millis(100));
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let Some(shared) = shared.upgrade() else {
            return;
        };
        let options = &shared.options;
        let limit = every
            .max(Duration::from_secs(1))
            .min(options.acquire_timeout);
        match options.connect_options() {
            Ok(connect) => shared.watch.probe(&connect, limit).await,
            Err(err) => tracing::warn!(%err, "health check cannot read the url"),
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn threshold_at_or_above_the_upkeep_period_is_unreachable() {
        let secs = Duration::from_secs;
        let cap = |after, idle, life| unreachable_idle_threshold(after, idle, life);
        // The defaults: 1 s against min(30 s, 30 min).
        assert_eq!(cap(Some(secs(1)), secs(30), Some(secs(1800))), None);
        // At or above idle_timeout: never pinged.
        assert_eq!(
            cap(Some(secs(30)), secs(30), Some(secs(1800))),
            Some(secs(30))
        );
        assert_eq!(cap(Some(secs(40)), secs(30), None), Some(secs(30)));
        // max_lifetime shorter than idle_timeout sets the period.
        assert_eq!(cap(Some(secs(10)), secs(30), Some(secs(5))), Some(secs(5)));
        // `None` pings every time: nothing to warn about.
        assert_eq!(cap(None, secs(30), Some(secs(1800))), None);
    }
}

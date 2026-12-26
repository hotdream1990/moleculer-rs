// The pool of the crate: a pool of Postgres connections that does not ping a connection when it
// comes back.
//
// A STOPGAP. The pool of sqlx pings every connection it gets back (`PoolConnection::return_to_pool`,
// sqlx-core/src/pool/connection.rs: `self.raw.ping()`, in sqlx 0.8.6, 0.9.1 and main), a round trip
// while the connection is still held, and no option turns that off. This pool trusts a connection
// whose last operation ended normally and only checks one that may be in a state nobody knows: an
// operation dropped half way, a result cut short, an error, a transaction that was neither committed
// nor rolled back.
//
// Upstream: https://github.com/transact-rs/sqlx/issues/4469 and the pull request
// https://github.com/transact-rs/sqlx/pull/4470 skip the ping when the connection is idle, the same
// condition as here (changes were requested on 2026-11-24 and it was reworked on 2026-11-30 as
// `on_pool_release()`; it conflicted with main on 2026-12-21). When a sqlx release has it (read
// `return_to_pool` again), delete this module, make `Pg::pool` return `sqlx::PgPool` and
// `Pg::acquire` a `PoolConnection<Postgres>`, and keep the names `Pool` and `PoolConn` as aliases
// of those two types in lib.rs, so the code of the users does not change. `Tx` and `Pg::begin` are
// types of this crate and stay.

use std::{
    fmt,
    ops::{Deref, DerefMut},
    sync::{
        Arc, Mutex, PoisonError, Weak,
        atomic::{
            AtomicBool, AtomicUsize,
            Ordering::{AcqRel, Acquire, Relaxed, Release},
        },
    },
    time::{Duration, Instant},
};

use sqlx::{
    Connection, Database, Error, Executor, PgConnection, Postgres, postgres::PgConnectOptions,
};
use sqlx_core::transaction::TransactionManager;
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore},
    time::{Instant as TokioInstant, sleep, timeout, timeout_at},
};

use crate::{pg::PgOptions, tx::Tx, watch::Watch};

mod executor;

/// How long a connection may live; sqlx's default, which `PgOptions` does not change.
pub(crate) const MAX_LIFETIME: Duration = Duration::from_secs(30 * 60);

/// The longest wait between two tries to open a connection.
const MAX_BACKOFF: Duration = Duration::from_secs(1);

/// What sqlx does for a transaction on a connection: `BEGIN` at depth 0, a savepoint below it.
type Transactions = <Postgres as Database>::TransactionManager;

/// The pool of connections, from [`Pg::pool`](crate::Pg::pool). It does not ping a connection that
/// comes back after a query that ended normally: sqlx pings every one, a round trip while the
/// connection is still held, and no option of sqlx turns that off.
///
/// It stands where `&PgPool` stands for a query: `sqlx::query(..).fetch_all(&pool)`, `fetch_one`,
/// `fetch_optional`, `fetch` and `execute` all take `&Pool`, and so do `query_as` and
/// `query_scalar`. A connection used by one of these goes back without a round trip when the
/// query ended normally. A connection whose query was dropped before it ended (a timeout, a
/// cancelled request), that ended with an error, or whose stream was not read to its end, is
/// pinged first and thrown away when that fails, as sqlx does for all of them.
///
/// What it does not offer: sqlx's `Acquire` (a `Transaction<'_, Postgres>` cannot own a connection
/// of this pool), so use [`begin`](Self::begin) and [`Pg::transaction`](crate::Pg::transaction).
/// A clone is cheap and shares the pool.
///
/// A transaction started by hand with `execute(&pool)` of `BEGIN` is not seen: that statement ended
/// normally, so the connection goes back inside the transaction. Use [`begin`](Self::begin).
///
/// A query that the caller gave up (a timeout, a cancelled request) is still running on the server,
/// and its connection is not free until the server has finished it and the pool has checked it, as
/// in the pool of sqlx. The place in the pool is held until then, so the pool never has more
/// connections on the server than `max_connections`. Set `statement_timeout`
/// ([`PgOptions::statement_timeout`]) so that a forgotten query ends. [`close`](Self::close) waits
/// for these too.
///
/// A pool dropped without [`close`](Self::close) closes its connections, but without telling the
/// server (it logs a lost client); close it to stop cleanly.
#[derive(Clone)]
pub struct Pool {
    inner: Arc<Inner>,
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("size", &self.size())
            .field("idle", &self.num_idle())
            .finish()
    }
}

struct Inner {
    connect: PgConnectOptions,
    watch: Arc<Watch>,
    min: usize,
    acquire_timeout: Duration,
    idle_timeout: Duration,
    max_lifetime: Duration,
    test_before_acquire: bool,
    test_after_idle: Option<Duration>,
    /// One permit per connection in use or being checked.
    permits: Arc<Semaphore>,
    /// Idle connections, the one used last on top.
    idle: Mutex<Vec<Slot>>,
    /// Connections that exist: idle, in use, being checked or being opened.
    size: AtomicUsize,
    closed: AtomicBool,
    gone: Notify,
}

/// An open connection and when it was opened and last used. Dropping it closes the socket and
/// takes it out of the count.
struct Slot {
    conn: PgConnection,
    born: Instant,
    used: Instant,
    _count: Counted,
}

/// One connection in the count of the pool, given back when this is dropped. It does not own the
/// pool: the pool owns the idle connections, and a loop of owners would keep a pool nobody holds.
struct Counted(Weak<Inner>);

impl Counted {
    fn new(pool: &Arc<Inner>) -> Self {
        pool.size.fetch_add(1, AcqRel);
        Self(Arc::downgrade(pool))
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        // Gone when the pool itself is being dropped: nobody left to count.
        let Some(pool) = self.0.upgrade() else {
            return;
        };
        if pool.size.fetch_sub(1, AcqRel) == 1 {
            pool.gone.notify_waiters();
        }
    }
}

impl Pool {
    /// Opens no connection yet; [`connect`](Self::connect) does.
    pub(crate) fn new(options: &PgOptions, connect: PgConnectOptions, watch: Arc<Watch>) -> Self {
        Self::build(options, connect, watch, MAX_LIFETIME)
    }

    fn build(
        options: &PgOptions,
        connect: PgConnectOptions,
        watch: Arc<Watch>,
        max_lifetime: Duration,
    ) -> Self {
        let max = options.max_connections.max(1) as usize;
        let inner = Arc::new(Inner {
            connect,
            watch,
            min: (options.min_connections as usize).min(max),
            acquire_timeout: options.acquire_timeout,
            idle_timeout: options.idle_timeout,
            max_lifetime,
            test_before_acquire: options.test_before_acquire,
            test_after_idle: options.test_after_idle,
            permits: Arc::new(Semaphore::new(max)),
            idle: Mutex::new(Vec::new()),
            size: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            gone: Notify::new(),
        });
        // Drops the connections idle for too long and keeps `min_connections`; without a runtime
        // (a pool made in a plain test) there is nobody to run it.
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(upkeep(Arc::downgrade(&inner)));
        }
        Self { inner }
    }

    /// Opens one connection to prove the database answers, and keeps it for the first query.
    pub(crate) async fn connect(&self) -> Result<(), Error> {
        let mut conn = self.inner.lease().await?;
        // Nothing was done with it, so nothing to check when it goes back.
        conn.finished();
        Ok(())
    }

    /// Connections open, in use or not.
    pub fn size(&self) -> usize {
        self.inner.size.load(Relaxed)
    }

    /// Connections open and not in use.
    pub fn num_idle(&self) -> usize {
        self.inner.idle().len()
    }

    /// Whether [`close`](Self::close) was called.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Acquire)
    }

    /// A connection of the pool, for several statements on the same one. It derefs to
    /// `PgConnection`, so `&mut *conn` goes where sqlx wants an executor.
    ///
    /// What the pool cannot know is what you did with it, so when it comes back it is pinged
    /// (in a task of its own, the caller does not wait), as the pool of sqlx does. One
    /// acquire for the several queries of a request still costs one ping, not one per query.
    /// Fails with `PoolTimedOut` when none is free within `acquire_timeout`.
    pub async fn acquire(&self) -> Result<PoolConn, Error> {
        self.inner.lease().await
    }

    /// Starts a transaction on a connection of the pool. It is committed or rolled back by
    /// [`Tx::commit`] and [`Tx::rollback`]; dropped without either, the connection rolls back
    /// and is checked in a task of its own before it is used again.
    ///
    /// As in sqlx, a `begin()` inside it makes a savepoint that commits or rolls back alone.
    pub async fn begin(&self) -> Result<Tx, Error> {
        let mut conn = self.inner.lease().await?;
        // Before the statement is sent: when this future is dropped while `BEGIN` is on its way,
        // the server may be in the transaction already, and the connection has to roll back.
        conn.in_tx = true;
        Transactions::begin(&mut conn, None).await?;
        Ok(Tx::new(conn))
    }

    /// Stops handing out connections and closes the idle ones; the ones in use close when they
    /// come back. Returns when all are closed.
    pub async fn close(&self) {
        let inner = &self.inner;
        inner.closed.store(true, Release);
        inner.permits.close();
        let idle: Vec<Slot> = std::mem::take(&mut *inner.idle());
        for slot in idle {
            // The `Terminate` message, so the server does not log a lost client.
            let _ = slot.conn.close().await;
        }
        loop {
            let gone = inner.gone.notified();
            if inner.size.load(Acquire) == 0 {
                return;
            }
            gone.await;
        }
    }
}

impl Inner {
    fn idle(&self) -> std::sync::MutexGuard<'_, Vec<Slot>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn expired(&self, slot: &Slot) -> bool {
        slot.born.elapsed() >= self.max_lifetime
    }

    /// A connection to use, `clean` false until an operation of the pool says it ended well.
    async fn lease(self: &Arc<Self>) -> Result<PoolConn, Error> {
        let deadline = TokioInstant::now() + self.acquire_timeout;
        // Why the server did not take a new connection, if that is what the wait was for.
        let mut refused = None;
        let leased = timeout_at(deadline, self.lease_by(deadline, &mut refused))
            .await
            .unwrap_or(Err(Error::PoolTimedOut));
        if let (Err(Error::PoolTimedOut), Some(why)) = (&leased, refused) {
            self.watch.down(&why);
        }
        leased
    }

    async fn lease_by(
        self: &Arc<Self>,
        deadline: TokioInstant,
        refused: &mut Option<String>,
    ) -> Result<PoolConn, Error> {
        if self.closed.load(Acquire) {
            return Err(Error::PoolClosed);
        }
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::PoolClosed)?;
        loop {
            let Some(mut slot) = self.idle().pop() else {
                break;
            };
            if self.expired(&slot) {
                continue;
            }
            if self.test_before_acquire {
                let idle_for = slot.used.elapsed();
                match self
                    .watch
                    .check(&mut slot.conn, idle_for, self.test_after_idle)
                    .await
                {
                    Ok(true) => {}
                    // Dropped: the next one, or a new connection.
                    _ => continue,
                }
            }
            return Ok(PoolConn::new(slot, permit, self.clone()));
        }
        let slot = self.open(deadline, refused).await?;
        Ok(PoolConn::new(slot, permit, self.clone()))
    }

    /// A new connection, waiting for a server that refuses connections while it starts.
    async fn open(
        self: &Arc<Self>,
        deadline: TokioInstant,
        refused: &mut Option<String>,
    ) -> Result<Slot, Error> {
        // Counted from now, and uncounted when this returns without a connection.
        let count = Counted::new(self);
        let mut wait = Duration::from_millis(10);
        loop {
            let left = deadline.saturating_duration_since(TokioInstant::now());
            if left.is_zero() {
                return Err(Error::PoolTimedOut);
            }
            match timeout(left, PgConnection::connect_with(&self.connect)).await {
                Ok(Ok(conn)) => {
                    self.watch.up();
                    let now = Instant::now();
                    return Ok(Slot {
                        conn,
                        born: now,
                        used: now,
                        _count: count,
                    });
                }
                // The same errors sqlx keeps trying on: the server is starting up.
                Ok(Err(Error::Io(e))) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                    *refused = Some(e.to_string());
                }
                Ok(Err(Error::Database(e))) if e.is_transient_in_connect_phase() => {
                    *refused = Some(e.to_string());
                }
                Ok(Err(err)) => return Err(err),
                Err(_) => return Err(Error::PoolTimedOut),
            }
            sleep(wait.min(left / 5)).await;
            wait = (wait * 2).min(MAX_BACKOFF);
        }
    }

    /// A connection that is known to be fine goes to the top of the idle stack.
    fn give_back(&self, mut slot: Slot) {
        if self.expired(&slot) {
            return;
        }
        slot.used = Instant::now();
        let mut idle = self.idle();
        // Looked at under the lock with which `close` takes the idle connections: this one is
        // either taken by it or dropped here, never left in the stack of a closed pool.
        if self.closed.load(Acquire) {
            drop(idle);
            return;
        }
        idle.push(slot);
    }
}

/// A connection of a [`Pool`], in use. It derefs to `PgConnection`.
pub struct PoolConn {
    slot: Option<Slot>,
    permit: Option<OwnedSemaphorePermit>,
    pool: Arc<Inner>,
    /// The last operation ended normally: no check when it goes back.
    clean: bool,
    /// A transaction was started and not ended.
    pub(crate) in_tx: bool,
}

impl PoolConn {
    fn new(slot: Slot, permit: OwnedSemaphorePermit, pool: Arc<Inner>) -> Self {
        Self {
            slot: Some(slot),
            permit: Some(permit),
            pool,
            clean: false,
            in_tx: false,
        }
    }

    /// The operation just ended normally: the connection goes back without a check.
    pub(crate) fn finished(&mut self) {
        self.clean = true;
    }

    /// The transaction was committed or rolled back. The connection goes back without a check when
    /// sqlx counts no transaction left open on it.
    pub(crate) fn ended(&mut self) {
        let conn: &PgConnection = self;
        self.in_tx = Transactions::get_transaction_depth(conn) > 0;
        if !self.in_tx {
            self.finished();
        }
    }

    fn conn(&mut self) -> &mut PgConnection {
        &mut self.slot.as_mut().expect("the connection is in use").conn
    }
}

impl Deref for PoolConn {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        &self.slot.as_ref().expect("the connection is in use").conn
    }
}

impl DerefMut for PoolConn {
    fn deref_mut(&mut self) -> &mut PgConnection {
        // Whatever is done with it from here on, nobody has seen it end.
        self.clean = false;
        self.conn()
    }
}

impl fmt::Debug for PoolConn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolConn")
            .field("clean", &self.clean)
            .field("in_tx", &self.in_tx)
            .finish()
    }
}

impl Drop for PoolConn {
    fn drop(&mut self) {
        let (Some(slot), Some(permit)) = (self.slot.take(), self.permit.take()) else {
            return;
        };
        let pool = self.pool.clone();
        if self.clean && !self.in_tx {
            pool.give_back(slot);
            drop(permit);
            return;
        }
        // Not known to be fine: check it in a task of its own, the caller does not wait. With no
        // runtime (the program is ending) or a closed pool the connection is just closed. The
        // connection goes before its place in the pool, so the pool never counts more than it has.
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) if !pool.closed.load(Acquire) => {
                runtime.spawn(recycle(pool, slot, permit, self.in_tx));
            }
            _ => {
                drop(slot);
                drop(permit);
            }
        }
    }
}

/// Makes a connection fit to go back: ends its transaction, reads what is left of its last
/// operation and asks the server whether it is there. One that fails is closed.
///
/// There is no time limit: the server may still be running a query the caller gave up, and the
/// connection is not free while it does (the pool of sqlx waits for it the same way). Its place in
/// the pool is held until it is, which keeps the connections on the server at `max_connections`.
async fn recycle(pool: Arc<Inner>, mut slot: Slot, permit: OwnedSemaphorePermit, in_tx: bool) {
    let check = async {
        if in_tx {
            // As sqlx counted it: one `ROLLBACK` for the transaction, one `ROLLBACK TO SAVEPOINT`
            // for each savepoint above it. When it counted none, a `BEGIN` that nobody saw end may
            // still have started one on the server: one `ROLLBACK`, a warning if there is none.
            if Transactions::get_transaction_depth(&slot.conn) == 0 {
                (&mut slot.conn).execute("ROLLBACK").await?;
            }
            while Transactions::get_transaction_depth(&slot.conn) > 0 {
                Transactions::rollback(&mut slot.conn).await?;
            }
        }
        slot.conn.ping().await
    };
    let ok = check.await.is_ok();
    pool.watch.pinged(ok);
    if ok {
        pool.give_back(slot);
    } else {
        pool.watch.suspect();
        drop(slot);
    }
    drop(permit);
}

/// Closes the connections idle for longer than `idle_timeout` or older than the lifetime, and
/// opens connections up to `min_connections`, until the pool is dropped or closed.
async fn upkeep(pool: Weak<Inner>) {
    let Some(period) = pool.upgrade().map(|p| p.idle_timeout.min(p.max_lifetime)) else {
        return;
    };
    let mut tick = tokio::time::interval(period.max(Duration::from_millis(100)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let Some(pool) = pool.upgrade() else {
            return;
        };
        if pool.closed.load(Acquire) {
            return;
        }
        let stale: Vec<Slot> = {
            let mut idle = pool.idle();
            let (keep, stale) = std::mem::take(&mut *idle)
                .into_iter()
                .partition(|s| s.used.elapsed() < pool.idle_timeout && !pool.expired(s));
            *idle = keep;
            stale
        };
        drop(stale);
        while pool.size.load(Relaxed) < pool.min {
            let Ok(permit) = pool.permits.clone().try_acquire_owned() else {
                break;
            };
            let deadline = TokioInstant::now() + pool.acquire_timeout;
            match pool.open(deadline, &mut None).await {
                Ok(slot) => {
                    pool.give_back(slot);
                    drop(permit);
                }
                Err(_) => break,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::watch::Target;

    #[tokio::test]
    #[ignore = "needs Postgres, see tests/README.md"]
    async fn a_connection_older_than_the_lifetime_is_replaced() {
        let url = std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL");
        let connect: PgConnectOptions = url.parse().unwrap();
        let options = PgOptions::new(url).max_connections(1);
        let watch = Arc::new(Watch::new(Target::default()));
        let pool = Pool::build(&options, connect, watch, Duration::from_millis(400));
        let pid = || async {
            sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()")
                .fetch_one(&pool)
                .await
                .unwrap()
        };
        let first = pid().await;
        assert_eq!(pid().await, first, "a young connection is reused");
        sleep(Duration::from_millis(600)).await;
        assert_ne!(pid().await, first, "an old connection was handed out");
        pool.close().await;
        assert_eq!(pool.size(), 0);
    }
}

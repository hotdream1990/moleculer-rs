// What the pool knows about its database: whether it answers, the events and metrics that follow
// from that, and when every idle connection is pinged.

use std::{
    sync::{
        Arc, Mutex, PoisonError, RwLock,
        atomic::{
            AtomicU8, AtomicU64,
            Ordering::{AcqRel, Relaxed},
        },
    },
    time::{Duration, Instant},
};

use moleculer_rs_core::{
    ServiceBroker,
    serde_json::{Value, json},
};
use sqlx::{Connection, PgConnection, PgPool, postgres::PgConnectOptions};

use crate::{
    error::{is_unreachable, unreachable_within},
    metrics::PoolMetrics,
};

const UNKNOWN: u8 = 0;
const UP: u8 = 1;
const DOWN: u8 = 2;

/// After a connection turned out dead, or the database came back, every idle connection is
/// pinged for this long: the rest of the pool probably died with it.
const SUSPECT_FOR: Duration = Duration::from_secs(5);

/// Where the pool connects: the parts of the url that are safe to show.
#[derive(Clone, Default)]
pub(crate) struct Target {
    pub host: String,
    pub port: u16,
    pub database: String,
}

impl Target {
    pub fn of(options: &PgConnectOptions) -> Self {
        Self {
            host: options.get_host().to_owned(),
            port: options.get_port(),
            database: options.get_database().unwrap_or_default().to_owned(),
        }
    }

    fn json(&self) -> Value {
        json!({ "host": self.host, "port": self.port, "database": self.database })
    }
}

pub(crate) struct Watch {
    target: Target,
    state: AtomicU8,
    start: Instant,
    /// Milliseconds since `start` until which every idle connection is pinged; 0 for never.
    suspect_until: AtomicU64,
    broker: Mutex<Option<ServiceBroker>>,
    metrics: RwLock<Option<Arc<PoolMetrics>>>,
}

impl Watch {
    pub fn new(target: Target) -> Self {
        Self {
            target,
            state: AtomicU8::new(UNKNOWN),
            start: Instant::now(),
            suspect_until: AtomicU64::new(0),
            broker: Mutex::new(None),
            metrics: RwLock::new(None),
        }
    }

    /// Events go to the broker's services and metrics to its registry from now on.
    pub fn attach(&self, broker: &ServiceBroker) {
        let first = lock(&self.broker).replace(broker.clone()).is_none();
        let up = self.state.load(Relaxed) == UP;
        if let Some(registry) = broker.metrics() {
            let metrics = Arc::new(PoolMetrics::new(registry, &self.target));
            metrics.connected.set(f64::from(u8::from(up)));
            *self.metrics.write().unwrap_or_else(PoisonError::into_inner) = Some(metrics);
        }
        // A pool opened before the broker started has told nobody yet.
        if first && up {
            self.emit_connected(false);
        }
    }

    /// The pool is closed: no more events, and the broker is let go.
    pub fn detach(&self) {
        *lock(&self.broker) = None;
        self.state.store(UNKNOWN, Relaxed);
        let metrics = self
            .metrics
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(m) = metrics {
            for gauge in [&m.connected, &m.size, &m.idle, &m.active] {
                gauge.set(0.0);
            }
        }
    }

    fn metrics(&self) -> Option<Arc<PoolMetrics>> {
        self.metrics
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn has_metrics(&self) -> bool {
        self.metrics().is_some()
    }

    /// Something proved the database answers: the first time, or after it was down, that is
    /// `$pg.connected`.
    pub fn up(&self) {
        let before = self.state.swap(UP, AcqRel);
        if before == UP {
            return;
        }
        if before == DOWN {
            self.suspect();
        }
        if let Some(m) = self.metrics() {
            m.connected.set(1.0);
        }
        self.emit_connected(before == DOWN);
    }

    /// A call that went through the pool worked.
    pub fn alive(&self) {
        if self.state.load(Relaxed) != UP {
            self.up();
        }
    }

    /// The database could not be reached: the first time since it answered, that is
    /// `$pg.disconnected`.
    pub fn down(&self, why: &str) {
        if let Some(m) = self.metrics() {
            m.connection_error.add(1.0);
        }
        self.suspect();
        if self
            .state
            .compare_exchange(UP, DOWN, AcqRel, Relaxed)
            .is_err()
        {
            return;
        }
        if let Some(m) = self.metrics() {
            m.connected.set(0.0);
        }
        tracing::warn!(
            "Postgres at {}:{} is not reachable: {why}",
            self.target.host,
            self.target.port
        );
        let mut payload = self.target.json();
        payload["error"] = why.into();
        self.emit("$pg.disconnected", payload);
    }

    /// A call through the pool failed with `err`.
    pub fn failed(&self, err: &sqlx::Error) {
        if matches!(err, sqlx::Error::PoolTimedOut) {
            if let Some(m) = self.metrics() {
                m.acquire_timeout.add(1.0);
            }
        } else if is_unreachable(err) {
            self.down(&err.to_string());
        }
    }

    pub fn acquired(&self, took: Duration) {
        self.alive();
        if let Some(m) = self.metrics() {
            m.acquire_time.observe(took.as_secs_f64() * 1000.0);
        }
    }

    pub fn pinged(&self, ok: bool) {
        if let Some(m) = self.metrics() {
            m.ping.add(1.0);
            if !ok {
                m.ping_error.add(1.0);
            }
        }
    }

    /// Sets the gauges of the pool.
    pub fn sample(&self, pool: &PgPool) {
        if let Some(m) = self.metrics() {
            let (size, idle) = (pool.size() as f64, pool.num_idle() as f64);
            m.size.set(size);
            m.idle.set(idle);
            m.active.set((size - idle).max(0.0));
        }
    }

    /// Connects on its own, outside the pool (a busy pool is not a down database), and pings.
    pub async fn probe(&self, connect: &PgConnectOptions, limit: Duration) {
        let check = async {
            let mut conn = PgConnection::connect_with(connect).await?;
            conn.ping().await?;
            let _ = conn.close().await;
            Ok::<_, sqlx::Error>(())
        };
        let result = match tokio::time::timeout(limit, check).await {
            Ok(result) => result.map_err(|err| err.to_string()),
            Err(_) => Err(format!("no answer in {limit:?}")),
        };
        self.pinged(result.is_ok());
        match result {
            Ok(()) => self.up(),
            Err(why) => self.down(&why),
        }
    }

    /// The pool tests an idle connection before it is used, unless it was idle for less than
    /// `after` and nothing made the pool doubt the database. `Ok(false)` drops the connection.
    pub async fn check(
        &self,
        conn: &mut PgConnection,
        idle: Duration,
        after: Option<Duration>,
    ) -> Result<bool, sqlx::Error> {
        if after.is_some_and(|after| idle < after) && !self.is_suspect() {
            return Ok(true);
        }
        let ping = conn.ping().await;
        self.pinged(ping.is_ok());
        if let Err(error) = ping {
            tracing::info!(%error, "ping on idle connection returned error");
            self.suspect();
            return Ok(false);
        }
        Ok(true)
    }

    fn now(&self) -> u64 {
        // Never 0, which is how `suspect_until` says never.
        self.start.elapsed().as_millis() as u64 + 1
    }

    pub fn suspect(&self) {
        let until = self.now() + SUSPECT_FOR.as_millis() as u64;
        self.suspect_until.store(until, Relaxed);
    }

    fn is_suspect(&self) -> bool {
        self.now() < self.suspect_until.load(Relaxed) || unreachable_within(SUSPECT_FOR)
    }

    fn emit_connected(&self, was_reconnect: bool) {
        let mut payload = self.target.json();
        payload["wasReconnect"] = was_reconnect.into();
        self.emit("$pg.connected", payload);
    }

    fn emit(&self, event: &'static str, payload: Value) {
        let Some(broker) = lock(&self.broker).clone() else {
            return;
        };
        tokio::spawn(async move {
            if let Err(err) = broker.broadcast_local(event, payload).await {
                tracing::warn!(event, %err, "event failed");
            }
        });
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

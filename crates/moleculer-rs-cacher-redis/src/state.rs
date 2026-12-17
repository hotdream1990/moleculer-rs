// Ported from moleculerjs/moleculer src/cachers/redis.js (connected flag, ping, $cacher.error)

use std::{
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};

use moleculer_rs_core::{Error, ServiceBroker, serde_json::json};
use redis::{RedisError, cmd};
use tokio::task::JoinHandle;

use crate::{Conn, fail};

/// Pause between two pings that look for the server after a connection error.
const RECOVER_POLL: Duration = Duration::from_secs(1);
const CLIENT_ERROR: &str = "clientError";
const FAILED_SEND_PING: &str = "failedSendPing";

/// Whether the cacher can reach Redis, as the `connected` flag of Moleculer's Redis cacher.
/// It turns `false` on a connection error or a failed ping; the cache is skipped meanwhile.
/// ioredis marks itself ready again by reconnecting; here a task pings until Redis answers.
pub(crate) struct State {
    connected: AtomicBool,
    recovering: AtomicBool,
    closed: AtomicBool,
    broker: Mutex<Option<ServiceBroker>>,
    ping: Mutex<Option<JoinHandle<()>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl State {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            connected: AtomicBool::new(true),
            recovering: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            broker: Mutex::default(),
            ping: Mutex::default(),
        })
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(SeqCst)
    }

    /// The error of a failed command; a connection problem also marks the cacher down.
    pub fn failed(self: &Arc<Self>, err: RedisError, conn: &Conn) -> Error {
        if is_connection_error(&err) {
            self.down(&err, CLIENT_ERROR, conn);
        }
        fail(err)
    }

    /// The broker started: keeps it for `$cacher.error` and starts the ping, if any.
    pub fn start(self: &Arc<Self>, broker: &ServiceBroker, ping: Option<Duration>, conn: Conn) {
        *lock(&self.broker) = Some(broker.clone());
        self.closed.store(false, SeqCst);
        let Some(interval) = ping.filter(|d| !d.is_zero()) else {
            return;
        };
        let state = self.clone();
        let task = tokio::spawn(async move {
            let (mut conn, mut ticks) = (conn, tokio::time::interval(interval));
            ticks.tick().await;
            loop {
                ticks.tick().await;
                match cmd("PING").query_async::<String>(&mut conn).await {
                    Ok(_) => state.connected.store(true, SeqCst),
                    Err(err) => state.down(&err, FAILED_SEND_PING, &conn),
                }
            }
        });
        if let Some(old) = lock(&self.ping).replace(task) {
            old.abort();
        }
    }

    /// The broker stopped: ends the ping and lets the broker go. Quits a single server.
    pub async fn close(&self, mut conn: Conn) {
        self.closed.store(true, SeqCst);
        if let Some(task) = lock(&self.ping).take() {
            task.abort();
        }
        *lock(&self.broker) = None;
        if matches!(conn, Conn::Single(_)) {
            let _ = cmd("QUIT").query_async::<()>(&mut conn).await;
        }
    }

    /// Marks the cacher down. The first time, and for every failed ping, it broadcasts
    /// `$cacher.error`.
    fn down(self: &Arc<Self>, err: &RedisError, kind: &'static str, conn: &Conn) {
        let was_up = self.connected.swap(false, SeqCst);
        if was_up || kind == FAILED_SEND_PING {
            self.broadcast(err, kind);
        }
        self.recover(conn.clone());
    }

    fn broadcast(&self, err: &RedisError, kind: &'static str) {
        let Some(broker) = lock(&self.broker).clone() else {
            return;
        };
        let error = moleculer_rs_core::serde_json::to_value(fail(err)).unwrap_or_default();
        let payload = json!({ "error": error, "module": "cacher", "type": kind });
        tokio::spawn(async move {
            let _ = broker.broadcast_local("$cacher.error", payload).await;
        });
    }

    /// Pings until Redis answers, then marks the cacher up again.
    fn recover(self: &Arc<Self>, mut conn: Conn) {
        if self.recovering.swap(true, SeqCst) {
            return;
        }
        let state = self.clone();
        tokio::spawn(async move {
            while !state.closed.load(SeqCst) {
                tokio::time::sleep(RECOVER_POLL).await;
                if cmd("PING").query_async::<String>(&mut conn).await.is_ok() {
                    state.connected.store(true, SeqCst);
                    break;
                }
            }
            state.recovering.store(false, SeqCst);
        });
    }
}

/// Errors of the connection, not of one command: those mark the cacher down.
fn is_connection_error(err: &RedisError) -> bool {
    err.is_connection_dropped()
        || err.is_connection_refusal()
        || err.is_io_error()
        || err.is_timeout()
}

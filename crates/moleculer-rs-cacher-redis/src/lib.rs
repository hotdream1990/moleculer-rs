//! Redis cacher for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Use it through the `moleculer-rs` crate (`redis-cacher` feature).

// Ported from moleculerjs/moleculer src/cachers/redis.js

use std::{sync::OnceLock, time::Duration};

use moleculer_rs_core::{BoxFuture, Cacher, Error, Result, Value, serde_json};
use redis::{Client, aio::ConnectionManager, cmd};

const SCAN_COUNT: usize = 100;

/// Cache in Redis. Values are stored as JSON, keys get the prefix `MOL-<namespace>-`,
/// so Moleculer nodes with the same namespace share the cache.
#[derive(Clone)]
pub struct RedisCacher {
    conn: ConnectionManager,
    prefix: std::sync::Arc<OnceLock<String>>,
    custom_prefix: Option<String>,
    ttl: Option<Duration>,
    max_params_length: Option<usize>,
}

impl RedisCacher {
    /// Connects to Redis, e.g. `redis://127.0.0.1:6379`. Reconnects by itself later.
    pub async fn connect(url: &str) -> Result<Self> {
        let client = Client::open(url).map_err(fail)?;
        let conn = ConnectionManager::new(client).await.map_err(fail)?;
        Ok(Self {
            conn,
            prefix: Default::default(),
            custom_prefix: None,
            ttl: None,
            max_params_length: None,
        })
    }

    /// Sets the default time to live. Default: no expiry.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = Some(ttl);
        self
    }

    /// Replaces `MOL-<namespace>` as key prefix; `-` is appended.
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.custom_prefix = Some(prefix.into());
        self
    }

    /// Cuts keys longer than this and ends them with a hash. See [`Cacher::max_params_length`].
    pub fn max_params_length(mut self, len: usize) -> Self {
        self.max_params_length = Some(len);
        self
    }

    fn prefix_str(&self) -> String {
        self.prefix.get().cloned().unwrap_or_else(|| "MOL-".into())
    }
}

impl Cacher for RedisCacher {
    fn init(&self, namespace: &str) {
        let prefix = match (&self.custom_prefix, namespace) {
            (Some(p), _) => format!("{p}-"),
            (None, "") => "MOL-".into(),
            (None, ns) => format!("MOL-{ns}-"),
        };
        let _ = self.prefix.set(prefix);
    }

    fn max_params_length(&self) -> Option<usize> {
        self.max_params_length
    }

    fn get(&self, key: &str) -> BoxFuture<Result<Option<Value>>> {
        let (mut conn, key) = (self.conn.clone(), self.prefix_str() + key);
        Box::pin(async move {
            let data: Option<Vec<u8>> = cmd("GET")
                .arg(&key)
                .query_async(&mut conn)
                .await
                .map_err(fail)?;
            // unparsable data counts as a miss
            Ok(data.and_then(|d| serde_json::from_slice(&d).ok()))
        })
    }

    fn set(&self, key: &str, value: Value, ttl: Option<Duration>) -> BoxFuture<Result<()>> {
        let (mut conn, key) = (self.conn.clone(), self.prefix_str() + key);
        let ttl = ttl.or(self.ttl).filter(|t| !t.is_zero());
        Box::pin(async move {
            let mut set = cmd("SET");
            set.arg(&key).arg(serde_json::to_vec(&value)?);
            if let Some(ttl) = ttl {
                set.arg("PX").arg(ttl.as_millis().max(1) as u64);
            }
            set.query_async::<()>(&mut conn).await.map_err(fail)
        })
    }

    fn del(&self, keys: &[&str]) -> BoxFuture<Result<()>> {
        let prefix = self.prefix_str();
        let keys: Vec<String> = keys.iter().map(|k| format!("{prefix}{k}")).collect();
        let mut conn = self.conn.clone();
        Box::pin(async move {
            if keys.is_empty() {
                return Ok(());
            }
            cmd("DEL")
                .arg(&keys)
                .query_async::<()>(&mut conn)
                .await
                .map_err(fail)
        })
    }

    fn clean(&self, patterns: &[&str]) -> BoxFuture<Result<()>> {
        let prefix = self.prefix_str();
        let patterns: Vec<String> = (patterns.iter())
            .map(|p| format!("{prefix}{}", p.replace("**", "*")))
            .collect();
        let mut conn = self.conn.clone();
        Box::pin(async move {
            for pattern in patterns {
                scan_del(&mut conn, &pattern).await?;
            }
            Ok(())
        })
    }
}

/// SCAN with MATCH, deleting each batch of keys found.
async fn scan_del(conn: &mut ConnectionManager, pattern: &str) -> Result<()> {
    let mut cursor = 0u64;
    loop {
        let (next, keys): (u64, Vec<String>) = cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(pattern)
            .arg("COUNT")
            .arg(SCAN_COUNT)
            .query_async(conn)
            .await
            .map_err(fail)?;
        if !keys.is_empty() {
            cmd("DEL")
                .arg(&keys)
                .query_async::<()>(conn)
                .await
                .map_err(fail)?;
        }
        if next == 0 {
            return Ok(());
        }
        cursor = next;
    }
}

fn fail(err: redis::RedisError) -> Error {
    Error::server(format!("Redis cacher: {err}"))
}

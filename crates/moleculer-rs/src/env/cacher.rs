//! `cacher` and its `cacher.options`.

use moleculer_rs_core::{BrokerBuilder, MemoryCacher, MemoryLruCacher, Result};

use super::{Env, invalid};

const OPTIONS: [&str; 6] = [
    "cacher.options.ttl",
    "cacher.options.maxParamsLength",
    "cacher.options.max",
    "cacher.options.redis",
    "cacher.options.prefix",
    "cacher.options.pingInterval",
];

const TYPES: &str = "true, Memory, MemoryLRU, Redis or a redis:// URL";

pub(super) fn apply(b: BrokerBuilder, env: &mut Env) -> Result<BrokerBuilder> {
    // A name or a URL, or the object form of Moleculer: `{ type, options }`.
    let (plain, kind) = (env.find("cacher"), env.find("cacher.type"));
    let ttl = env.seconds("cacher.options.ttl")?.filter(|t| !t.is_zero());
    let max_params_length = env.number("cacher.options.maxParamsLength")?;
    let max = env.number("cacher.options.max")?;
    let redis_options = RedisOptions {
        url: env.text("cacher.options.redis"),
        prefix: env.text("cacher.options.prefix"),
        ping_interval: env.millis("cacher.options.pingInterval")?,
    };
    let Some((var, name)) = plain.or(kind) else {
        for option in OPTIONS {
            if let Some((variable, _)) = env.find(option) {
                tracing::warn!(%variable, "has no effect without CACHER, ignored");
            }
        }
        return Ok(b);
    };
    // Memory and Redis cachers take the same two options.
    macro_rules! common {
        ($cacher:expr) => {{
            let mut cacher = $cacher;
            if let Some(ttl) = ttl {
                cacher = cacher.ttl(ttl);
            }
            if let Some(len) = max_params_length {
                cacher = cacher.max_params_length(len);
            }
            cacher
        }};
    }
    Ok(match name.to_ascii_lowercase().as_str() {
        "false" => b,
        "true" | "memory" => b.cacher(common!(MemoryCacher::new())),
        "memorylru" => b.cacher(common!(MemoryLruCacher::new(max.unwrap_or(1000)))),
        lower
            if lower == "redis"
                || lower.starts_with("redis://")
                || lower.starts_with("rediss://") =>
        {
            #[cfg(feature = "redis-cacher")]
            {
                let url = match lower {
                    "redis" => redis_options.url.as_deref(),
                    _ => Some(name.as_str()),
                };
                let url = url.unwrap_or("redis://127.0.0.1:6379");
                let mut cacher = common!(moleculer_rs_cacher_redis::RedisCacher::lazy(url)?);
                if let Some(prefix) = redis_options.prefix {
                    cacher = cacher.prefix(prefix);
                }
                if let Some(interval) = redis_options.ping_interval {
                    cacher = cacher.ping_interval(interval);
                }
                b.cacher(cacher)
            }
            #[cfg(not(feature = "redis-cacher"))]
            {
                let _ = redis_options;
                return Err(super::feature_off(&var, "cacher", "redis-cacher"));
            }
        }
        _ => return Err(invalid(&var, &name, TYPES)),
    })
}

/// Options that only the Redis cacher takes.
#[cfg_attr(not(feature = "redis-cacher"), allow(dead_code))]
struct RedisOptions {
    url: Option<String>,
    prefix: Option<String>,
    ping_interval: Option<std::time::Duration>,
}

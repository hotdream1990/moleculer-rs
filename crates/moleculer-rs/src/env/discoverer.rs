//! `registry.discoverer`: the discoverers that wrap a transporter.

use moleculer_rs_core::{Error, Result};

use super::{Env, invalid};
use crate::AnyTransporter;

const TYPES: &str = "Local, Redis, Etcd3 or a redis:// or etcd3:// URL";

/// Wraps `transporter` in the discoverer the variables name; without one it is returned as is.
pub(super) fn apply(
    transporter: Option<AnyTransporter>,
    env: &mut Env,
) -> Result<Option<AnyTransporter>> {
    let (plain, kind) = (
        env.find("registry.discoverer"),
        env.find("registry.discoverer.type"),
    );
    let redis = env.text("registry.discoverer.options.redis");
    let etcd = env.text("registry.discoverer.options.etcd");
    let full_check: Option<u32> = env.number("registry.discoverer.options.fullCheck")?;
    let Some((var, name)) = plain.or(kind) else {
        return Ok(transporter);
    };
    let lower = name.to_ascii_lowercase();
    if lower == "local" {
        return Ok(transporter);
    }
    let is_redis =
        lower == "redis" || lower.starts_with("redis://") || lower.starts_with("rediss://");
    let is_etcd = lower == "etcd3" || lower.starts_with("etcd3://");
    if !is_redis && !is_etcd {
        return Err(invalid(&var, &name, TYPES));
    }
    let Some(transporter) = transporter else {
        let message = format!("{var} needs the transporter in the variable TRANSPORTER as well.");
        return Err(Error::new(message, 500, "INVALID_CONFIG"));
    };
    // The value itself is the address when it is a URL.
    let url = name.contains("://").then_some(name.as_str());
    if is_redis {
        let url = url.or(redis.as_deref()).unwrap_or("redis://127.0.0.1:6379");
        redis_discoverer(&var, transporter, url, full_check)
    } else {
        let endpoints = url.or(etcd.as_deref()).unwrap_or("127.0.0.1:2379");
        etcd_discoverer(&var, transporter, endpoints, full_check)
    }
    .map(Some)
}

#[cfg(feature = "redis")]
fn redis_discoverer(
    _: &str,
    transporter: AnyTransporter,
    url: &str,
    full_check: Option<u32>,
) -> Result<AnyTransporter> {
    let mut discoverer = crate::redis::RedisDiscoverer::new(transporter, url);
    if let Some(rounds) = full_check {
        discoverer = discoverer.full_check(rounds);
    }
    Ok(AnyTransporter::new(discoverer))
}

#[cfg(not(feature = "redis"))]
fn redis_discoverer(
    var: &str,
    _: AnyTransporter,
    _: &str,
    _: Option<u32>,
) -> Result<AnyTransporter> {
    Err(super::feature_off(var, "discoverer", "redis"))
}

#[cfg(feature = "etcd")]
fn etcd_discoverer(
    _: &str,
    transporter: AnyTransporter,
    endpoints: &str,
    full_check: Option<u32>,
) -> Result<AnyTransporter> {
    let mut discoverer = moleculer_rs_discoverer_etcd::EtcdDiscoverer::new(transporter, endpoints);
    if let Some(rounds) = full_check {
        discoverer = discoverer.full_check(rounds);
    }
    Ok(AnyTransporter::new(discoverer))
}

#[cfg(not(feature = "etcd"))]
fn etcd_discoverer(
    var: &str,
    _: AnyTransporter,
    _: &str,
    _: Option<u32>,
) -> Result<AnyTransporter> {
    Err(super::feature_off(var, "discoverer", "etcd"))
}

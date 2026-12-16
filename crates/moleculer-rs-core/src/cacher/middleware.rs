// Ported from moleculerjs/moleculer src/cachers/base.js (middleware)

use std::{sync::Arc, time::Duration};

use serde_json::Value;

use super::{Cacher, LockOptions, keygen::cache_key, lock::DEFAULT_LOCK_TTL};
use crate::{ActionDef, ActionHandler, Context, Middleware, Result};

/// Serves cached results of local actions that have a cache option, as Moleculer does.
pub(crate) struct CacherMiddleware(pub Arc<dyn Cacher>);

impl Middleware for CacherMiddleware {
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        let Some(opts) = action.cache.clone().filter(|o| o.enabled) else {
            return next;
        };
        let (cacher, name) = (self.0.clone(), action.name.clone());
        let keygen = opts.keygen.clone().or_else(|| cacher.keygen());
        let lock = opts.lock.filter(|l| l.enabled);
        Arc::new(move |ctx: Context| {
            // `meta.$cache = false` turns caching off for the call
            if ctx.meta.get("$cache") == Some(Value::Bool(false)) {
                return next(ctx);
            }
            let key = match &keygen {
                Some(keygen) => keygen.call(&name, &opts, &ctx),
                None => cache_key(&name, &opts, &ctx, cacher.max_params_length()),
            };
            let (cacher, next, ttl) = (cacher.clone(), next.clone(), opts.ttl);
            Box::pin(async move {
                match lock {
                    None => plain(cacher, next, ctx, key, ttl).await,
                    Some(lock) => locked(cacher, next, ctx, key, ttl, lock).await,
                }
            })
        })
    }
}

async fn plain(
    cacher: Arc<dyn Cacher>,
    next: ActionHandler,
    ctx: Context,
    key: String,
    ttl: Option<Duration>,
) -> Result<Value> {
    match cacher.get(&key).await {
        Ok(Some(hit)) => return Ok(hit),
        Ok(None) => {}
        Err(err) => tracing::warn!(%key, %err, "cache get failed"),
    }
    let result = next(ctx).await?;
    if let Err(err) = cacher.set(&key, result.clone(), ttl).await {
        tracing::warn!(%key, %err, "cache set failed");
    }
    Ok(result)
}

/// `middlewareWithLock`: one caller fills a missing entry, the others wait for it.
async fn locked(
    cacher: Arc<dyn Cacher>,
    next: ActionHandler,
    ctx: Context,
    key: String,
    ttl: Option<Duration>,
    lock: LockOptions,
) -> Result<Value> {
    let lock_ttl = lock.ttl.unwrap_or(DEFAULT_LOCK_TTL);
    let found = match lock.stale_time {
        Some(stale) => cacher.get_with_ttl(&key).await.map(|(data, left)| {
            if data.is_some() && left.is_some_and(|l| l < stale) {
                tokio::spawn(refresh(
                    cacher.clone(),
                    next.clone(),
                    ctx.clone(),
                    key.clone(),
                    ttl,
                    lock_ttl,
                ));
            }
            data
        }),
        None => cacher.get(&key).await,
    };
    match found {
        Ok(Some(hit)) => return Ok(hit),
        Ok(None) => {}
        Err(err) => tracing::warn!(%key, %err, "cache get failed"),
    }
    // Not found: wait for the lock; if the cacher cannot lock, call the handler alone.
    let unlock = match cacher.lock(&key, Some(lock_ttl)).await {
        Ok(unlock) => unlock,
        Err(err) => {
            tracing::warn!(%key, %err, "cache lock failed");
            return plain(cacher, next, ctx, key, ttl).await;
        }
    };
    if let Ok(Some(hit)) = cacher.get(&key).await {
        return Ok(hit);
    }
    let result = next(ctx).await?;
    if let Err(err) = cacher.set(&key, result.clone(), ttl).await {
        tracing::warn!(%key, %err, "cache set failed");
    }
    drop(unlock);
    Ok(result)
}

/// Background refresh of a stale entry; does nothing if somebody else holds the lock.
async fn refresh(
    cacher: Arc<dyn Cacher>,
    next: ActionHandler,
    ctx: Context,
    key: String,
    ttl: Option<Duration>,
    lock_ttl: Duration,
) {
    let Ok(unlock) = cacher.try_lock(&key, Some(lock_ttl)).await else {
        return;
    };
    match next(ctx).await {
        Ok(result) => {
            if let Err(err) = cacher.set(&key, result, ttl).await {
                tracing::warn!(%key, %err, "cache refresh failed");
            }
        }
        Err(_) => {
            let _ = cacher.del(&[&key]).await;
        }
    }
    drop(unlock);
}

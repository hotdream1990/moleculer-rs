// Ported from moleculerjs/moleculer src/cachers/base.js (middleware)

use std::sync::Arc;

use serde_json::Value;

use super::{Cacher, keygen::cache_key};
use crate::{ActionDef, ActionHandler, Context, Middleware};

/// Serves cached results of local actions that have a cache option, as Moleculer does.
pub(crate) struct CacherMiddleware(pub Arc<dyn Cacher>);

impl Middleware for CacherMiddleware {
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        let Some(opts) = action.cache.clone().filter(|o| o.enabled) else {
            return next;
        };
        let (cacher, name) = (self.0.clone(), action.name.clone());
        Arc::new(move |ctx: Context| {
            // `meta.$cache = false` turns caching off for the call
            if ctx.meta.get("$cache") == Some(Value::Bool(false)) {
                return next(ctx);
            }
            let key = cache_key(&name, &opts, &ctx, cacher.max_params_length());
            let (cacher, next, ttl) = (cacher.clone(), next.clone(), opts.ttl);
            Box::pin(async move {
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
            })
        })
    }
}

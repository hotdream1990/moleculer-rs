// Ported from moleculerjs/moleculer src/middlewares/action-hook.js

use std::{future::Future, sync::Arc};

use serde_json::Value;

use crate::{ActionHandler, BoxFuture, Context, Error, Result, pattern::matches};

/// Runs before an action handler and returns the context to go on with.
pub(crate) type BeforeHook = Arc<dyn Fn(Context) -> BoxFuture<Result<Context>> + Send + Sync>;
/// Runs after a successful handler and returns the response to send.
pub(crate) type AfterHook = Arc<dyn Fn(Context, Value) -> BoxFuture<Result<Value>> + Send + Sync>;
/// Runs when the handler or a hook fails: return a response to recover, or an error.
pub(crate) type ErrorHook = Arc<dyn Fn(Context, Error) -> BoxFuture<Result<Value>> + Send + Sync>;

/// Hooks of one name pattern: the pattern, and its hooks in the order they run.
type Group<T> = Vec<(String, Vec<T>)>;

/// Action hooks grouped by the action name pattern they apply to (`*`, `add`, `add|sub`), in
/// the order of the keys of Moleculer's `hooks` object.
#[derive(Clone, Default)]
pub(crate) struct Hooks {
    before: Group<BeforeHook>,
    after: Group<AfterHook>,
    error: Group<ErrorHook>,
}

fn push<T>(group: &mut Group<T>, pattern: &str, hook: T) {
    match group.iter_mut().find(|(p, _)| p == pattern) {
        Some((_, hooks)) => hooks.push(hook),
        None => group.push((pattern.into(), vec![hook])),
    }
}

impl Hooks {
    pub fn add_before<F, Fut>(&mut self, pattern: &str, hook: F)
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Context>> + Send + 'static,
    {
        let hook: BeforeHook = Arc::new(move |ctx| Box::pin(hook(ctx)));
        push(&mut self.before, pattern, hook);
    }

    pub fn add_after<F, Fut, R>(&mut self, pattern: &str, hook: F)
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        let hook: AfterHook = Arc::new(move |ctx, res| {
            let fut = hook(ctx, res);
            Box::pin(async move { fut.await.map(Into::into) })
        });
        push(&mut self.after, pattern, hook);
    }

    pub fn add_error<F, Fut, R>(&mut self, pattern: &str, hook: F)
    where
        F: Fn(Context, Error) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        let hook: ErrorHook = Arc::new(move |ctx, err| {
            let fut = hook(ctx, err);
            Box::pin(async move { fut.await.map(Into::into) })
        });
        push(&mut self.error, pattern, hook);
    }

    /// Mixin merge as Moleculer's `mergeSchemaHooks`: the keys of the mixin come first, and in
    /// a key the mixin's `before` hooks run first, its `after` and `error` hooks last.
    pub fn merge(&mut self, mixin: Hooks) {
        let own = std::mem::replace(self, mixin);
        merge_group(&mut self.before, own.before, true);
        merge_group(&mut self.after, own.after, false);
        merge_group(&mut self.error, own.error, false);
    }
}

/// Adds the keys of `own` to `base`; in a shared key `base` runs first if `base_first`.
fn merge_group<T>(base: &mut Group<T>, own: Group<T>, base_first: bool) {
    for (pattern, mut hooks) in own {
        match base.iter_mut().find(|(p, _)| *p == pattern) {
            Some((_, list)) if base_first => list.append(&mut hooks),
            Some((_, list)) => {
                hooks.append(list);
                *list = hooks;
            }
            None => base.push((pattern, hooks)),
        }
    }
}

/// Hooks in the order Moleculer runs them for one action.
struct Chain {
    before: Vec<BeforeHook>,
    after: Vec<AfterHook>,
    error: Vec<ErrorHook>,
}

/// The hooks of the keys that `hit`, in key order.
fn picked<T: Clone>(group: &Group<T>, hit: impl Fn(&str) -> bool) -> Vec<T> {
    let keys = group.iter().filter(|(pattern, _)| hit(pattern));
    keys.flat_map(|(_, hooks)| hooks.iter().cloned()).collect()
}

/// Wraps a handler with the service hooks matching `raw_name` and the action's own hooks.
pub(crate) fn wrap(
    handler: ActionHandler,
    raw_name: &str,
    service: &Hooks,
    action: &Hooks,
) -> ActionHandler {
    let all = |p: &str| p == "*";
    let named = |p: &str| p != "*" && p.split('|').any(|p| matches(raw_name, p));
    // The hooks of an action have no pattern: all of them apply.
    let own = |_: &str| true;
    let chain = Chain {
        before: [
            picked(&service.before, all),
            picked(&service.before, named),
            picked(&action.before, own),
        ]
        .concat(),
        after: [
            picked(&action.after, own),
            picked(&service.after, named),
            picked(&service.after, all),
        ]
        .concat(),
        error: [
            picked(&action.error, own),
            picked(&service.error, named),
            picked(&service.error, all),
        ]
        .concat(),
    };
    if chain.before.is_empty() && chain.after.is_empty() && chain.error.is_empty() {
        return handler;
    }
    let chain = Arc::new(chain);
    Arc::new(move |ctx| Box::pin(run(chain.clone(), handler.clone(), ctx)))
}

async fn run(chain: Arc<Chain>, handler: ActionHandler, ctx: Context) -> Result<Value> {
    let keep = !chain.after.is_empty() || !chain.error.is_empty();
    let mut saved = keep.then(|| ctx.clone());
    let result = async {
        let mut ctx = ctx;
        for (i, hook) in chain.before.iter().enumerate() {
            // The error hooks see what the earlier `before` hooks changed.
            if i > 0 && !chain.error.is_empty() {
                saved = Some(ctx.clone());
            }
            ctx = hook(ctx).await?;
        }
        if keep {
            saved = Some(ctx.clone());
        }
        let mut res = handler(ctx).await?;
        for hook in &chain.after {
            res = hook(saved.clone().expect("kept"), res).await?;
        }
        Ok(res)
    }
    .await;
    let Err(mut err) = result else { return result };
    for hook in &chain.error {
        match hook(saved.clone().expect("kept"), err).await {
            Ok(res) => return Ok(res),
            Err(next) => err = next,
        }
    }
    Err(err)
}

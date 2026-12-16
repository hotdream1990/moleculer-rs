// Ported from moleculerjs/moleculer src/middlewares/action-hook.js

use std::{future::Future, sync::Arc};

use serde_json::Value;

use crate::{ActionHandler, BoxFuture, Context, Error, Result, pattern::matches};

/// Runs before an action handler and returns the context to go on with.
pub type BeforeHook = Arc<dyn Fn(Context) -> BoxFuture<Result<Context>> + Send + Sync>;
/// Runs after a successful handler and returns the response to send.
pub type AfterHook = Arc<dyn Fn(Context, Value) -> BoxFuture<Result<Value>> + Send + Sync>;
/// Runs when the handler or a hook fails: return a response to recover, or an error.
pub type ErrorHook = Arc<dyn Fn(Context, Error) -> BoxFuture<Result<Value>> + Send + Sync>;

/// Action hooks, each with the action name pattern it applies to (`*`, `add`, `add|sub`).
#[derive(Clone, Default)]
pub(crate) struct Hooks {
    pub before: Vec<(String, BeforeHook)>,
    pub after: Vec<(String, AfterHook)>,
    pub error: Vec<(String, ErrorHook)>,
}

impl Hooks {
    pub fn add_before<F, Fut>(&mut self, pattern: &str, hook: F)
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Context>> + Send + 'static,
    {
        let hook: BeforeHook = Arc::new(move |ctx| Box::pin(hook(ctx)));
        self.before.push((pattern.into(), hook));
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
        self.after.push((pattern.into(), hook));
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
        self.error.push((pattern.into(), hook));
    }

    /// Mixin merge: `before` runs the mixin's first, `after` and `error` run them last.
    pub fn merge(&mut self, mixin: Hooks) {
        let own_before = std::mem::replace(&mut self.before, mixin.before);
        self.before.extend(own_before);
        self.after.extend(mixin.after);
        self.error.extend(mixin.error);
    }
}

/// Hooks in the order Moleculer runs them for one action.
struct Chain {
    before: Vec<BeforeHook>,
    after: Vec<AfterHook>,
    error: Vec<ErrorHook>,
}

/// Wraps a handler with the service hooks matching `raw_name` and the action's own hooks.
pub(crate) fn wrap(
    handler: ActionHandler,
    raw_name: &str,
    service: &Hooks,
    action: &Hooks,
) -> ActionHandler {
    let pick = |patterns: Vec<&str>, all: bool| -> Vec<usize> {
        let hit = |p: &str| match all {
            true => p == "*",
            false => p != "*" && p.split('|').any(|p| matches(raw_name, p)),
        };
        (0..patterns.len()).filter(|i| hit(patterns[*i])).collect()
    };
    let mut chain = Chain {
        before: Vec::new(),
        after: Vec::new(),
        error: Vec::new(),
    };
    for i in pick(names(&service.before), true)
        .into_iter()
        .chain(pick(names(&service.before), false))
    {
        chain.before.push(service.before[i].1.clone());
    }
    chain
        .before
        .extend(action.before.iter().map(|(_, h)| h.clone()));
    chain
        .after
        .extend(action.after.iter().map(|(_, h)| h.clone()));
    for i in pick(names(&service.after), false)
        .into_iter()
        .chain(pick(names(&service.after), true))
    {
        chain.after.push(service.after[i].1.clone());
    }
    chain
        .error
        .extend(action.error.iter().map(|(_, h)| h.clone()));
    for i in pick(names(&service.error), false)
        .into_iter()
        .chain(pick(names(&service.error), true))
    {
        chain.error.push(service.error[i].1.clone());
    }
    if chain.before.is_empty() && chain.after.is_empty() && chain.error.is_empty() {
        return handler;
    }
    let chain = Arc::new(chain);
    Arc::new(move |ctx| Box::pin(run(chain.clone(), handler.clone(), ctx)))
}

fn names<T>(list: &[(String, T)]) -> Vec<&str> {
    list.iter().map(|(p, _)| p.as_str()).collect()
}

async fn run(chain: Arc<Chain>, handler: ActionHandler, ctx: Context) -> Result<Value> {
    let keep = !chain.after.is_empty() || !chain.error.is_empty();
    let mut saved = keep.then(|| ctx.clone());
    let result = async {
        let mut ctx = ctx;
        for hook in &chain.before {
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

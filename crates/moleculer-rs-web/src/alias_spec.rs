// The object and array forms of an alias in moleculer-web, built in Rust.

use std::{future::Future, sync::Arc};

use moleculer_rs_core::{Context, Result, Value};

use crate::{
    alias::AliasKind,
    multipart::BusboyConfig,
    settings::{AliasFn, Flow, Middleware, MiddlewareCall, Request},
};

/// An alias with options, for [`RouteConfig::alias_spec`](crate::RouteConfig::alias_spec):
/// the object form `{ action, type, busboyConfig, path, method }`, the `REST` form
/// `{ action, only, except }` and the array form `[middleware, middleware, "svc.action"]`.
///
/// ```ignore
/// RouteConfig::new("/api")
///     .alias_spec(
///         "POST upload",
///         AliasSpec::action("file.save")
///             .kind(AliasKind::Multipart)
///             .busboy_config(config),
///     )
///     .alias_spec("REST users", AliasSpec::rest("users").only(["list", "get"]))
///     .alias_spec("GET secret", AliasSpec::action("svc.secret").hook(check));
/// ```
#[derive(Clone, Default)]
pub struct AliasSpec {
    pub(crate) action: Option<String>,
    pub(crate) handler: Option<AliasFn>,
    pub(crate) kind: Option<AliasKind>,
    pub(crate) hooks: Vec<Middleware>,
    pub(crate) busboy: Option<BusboyConfig>,
    pub(crate) method: Option<String>,
    pub(crate) path: Option<String>,
    pub(crate) full_path: Option<String>,
    pub(crate) only: Option<Vec<String>>,
    pub(crate) except: Option<Vec<String>>,
}

impl AliasSpec {
    /// An alias that calls `action`; `stream:` and `multipart:` prefixes work as in a string
    /// alias.
    pub fn action(action: impl Into<String>) -> Self {
        Self {
            action: Some(action.into()),
            ..Self::default()
        }
    }

    /// For a `"REST path"` key: the service `action` the `list`, `get`, `create`, `update`,
    /// `patch` and `remove` actions belong to. Only `only` and `except` apply to it.
    pub fn rest(action: impl Into<String>) -> Self {
        Self::action(action)
    }

    /// A function alias, as `RouteConfig::alias_fn`.
    pub(crate) fn func<F, Fut>(handler: F) -> Self
    where
        F: Fn(Context, Arc<Request>, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        Self {
            handler: Some(Arc::new(move |c, r, p| Box::pin(handler(c, r, p)))),
            ..Self::default()
        }
    }

    /// How the request reaches the action (the `type` of the object form).
    pub fn kind(mut self, kind: AliasKind) -> Self {
        self.kind = Some(kind);
        self
    }

    /// Busboy config of this alias, over the route's: what it sets wins.
    pub fn busboy_config(mut self, config: BusboyConfig) -> Self {
        self.busboy = Some(config);
        self
    }

    /// Adds a hook, run in order after authorization and before the call: it may go on with
    /// `next()`, answer with `reply(..)` or fail (the middlewares of the array form). A change
    /// of `req.params` is what the action gets.
    pub fn hook<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(MiddlewareCall) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Flow>> + Send + 'static,
    {
        self.hooks.push(Arc::new(move |c| Box::pin(hook(c))));
        self
    }

    /// Replaces the method of the key, as `method` of the object form.
    pub fn method(mut self, method: impl Into<String>) -> Self {
        self.method = Some(method.into());
        self
    }

    /// Replaces the path of the key, as `path` of the object form.
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = Some(path.into());
        self
    }

    /// The whole path, without the route's, as `fullPath` of the object form.
    pub fn full_path(mut self, path: impl Into<String>) -> Self {
        self.full_path = Some(path.into());
        self
    }

    /// For a `REST` alias: only these of `list`, `get`, `create`, `update`, `patch`, `remove`.
    pub fn only<I: IntoIterator<Item = S>, S: Into<String>>(mut self, names: I) -> Self {
        self.only = Some(names.into_iter().map(Into::into).collect());
        self
    }

    /// For a `REST` alias: all but these.
    pub fn except<I: IntoIterator<Item = S>, S: Into<String>>(mut self, names: I) -> Self {
        self.except = Some(names.into_iter().map(Into::into).collect());
        self
    }
}

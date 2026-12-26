// The routes of a gateway as they change: `addRoute`, `removeRoute` and the auto aliases.

use std::sync::{Arc, RwLockReadGuard};

use moleculer_rs_core::{Error, Value};

use super::Gateway;
use crate::{
    router::{Config, Register, Router, full_path},
    settings::RouteConfig,
};

impl Gateway {
    /// The routes and aliases in use.
    pub(crate) fn router(&self) -> Arc<Router> {
        self.router
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Whether any route builds its aliases from the actions' `rest` property.
    pub(crate) fn has_auto_aliases(&self) -> bool {
        self.configs().iter().any(|c| c.route.auto_aliases)
    }

    /// The error that stopped the routes of the settings from being compiled, if any.
    pub(crate) fn init_error(&self) -> Option<&Error> {
        self.init_error.as_ref()
    }

    fn configs(&self) -> RwLockReadGuard<'_, Vec<Config>> {
        self.configs.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Rebuilds the routes with the auto aliases of a `$node.services` list.
    pub(crate) fn rebuild(&self, services: &Value) {
        *self.services.write().unwrap_or_else(|e| e.into_inner()) = services.clone();
        // The configs stay locked until the router is set, so a route added meanwhile is not lost.
        let configs = self.configs();
        let built = Router::build(&self.settings, &configs, services, Register::Nothing);
        // The configs compiled before: only the auto aliases change.
        if let Ok(router) = built {
            *self.router.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(router);
        }
    }

    /// `addRoute`: replaces the route of the same name or path, else adds it. Fails, changing
    /// nothing, for a route with a path path-to-regexp rejects.
    pub(crate) fn add_route(&self, cfg: RouteConfig, to_bottom: bool) -> Result<(), Error> {
        let mut configs = self.configs.write().unwrap_or_else(|e| e.into_inner());
        let mut next = configs.clone();
        // A route that is added or replaced starts its counters over; the others keep theirs.
        let new = Config::new(cfg, &self.settings);
        let cfg = &new.route;
        // As the router compares them, so that `a`, `/a` and `//a` are one route.
        let path_of = |path: &str| full_path(&self.settings, path);
        let same = |c: &Config| match (&c.route.name, &cfg.name) {
            (Some(a), Some(b)) => a == b,
            _ => path_of(&c.route.path) == path_of(&cfg.path),
        };
        let at = match next.iter().position(same) {
            Some(i) => {
                next[i] = new;
                i
            }
            None if to_bottom => {
                next.push(new);
                next.len() - 1
            }
            None => {
                next.insert(0, new);
                0
            }
        };
        let services = self.services.read().unwrap_or_else(|e| e.into_inner());
        let router = Router::build(&self.settings, &next, &services, Register::One(at))?;
        *configs = next;
        *self.router.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(router);
        Ok(())
    }

    /// `removeRoute`: by name when given, else by path. Tells whether a route was removed.
    pub(crate) fn remove_route(&self, name: Option<&str>, path: Option<&str>) -> bool {
        let mut configs = self.configs.write().unwrap_or_else(|e| e.into_inner());
        let path = path.map(|p| full_path(&self.settings, p));
        let found = configs.iter().position(|c| match name {
            Some(n) => c.route.name.as_deref() == Some(n),
            None => path == Some(full_path(&self.settings, &c.route.path)),
        });
        let Some(i) = found else { return false };
        configs.remove(i);
        let services = self.services.read().unwrap_or_else(|e| e.into_inner());
        if let Ok(router) = Router::build(&self.settings, &configs, &services, Register::Nothing) {
            *self.router.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(router);
        }
        true
    }
}

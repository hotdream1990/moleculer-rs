//! `Debug` of the public types. It names things and counts them: bodies, headers, closures and
//! TLS keys are left out, as they can hold secrets.

use std::fmt::{Debug, Formatter, Result};

use crate::{
    AliasSpec, ApiGateway, Etag, Flow, GatewayHandle, MemoryStore, MiddlewareCall, RateLimit,
    RateLimiter, RouteConfig, Settings,
};

impl Debug for ApiGateway {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("ApiGateway")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl Debug for GatewayHandle {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("GatewayHandle").finish_non_exhaustive()
    }
}

impl Debug for Settings {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("Settings")
            .field("name", &self.name)
            .field("ip", &self.ip)
            .field("port", &self.port)
            .field("path", &self.path)
            .field("routes", &self.routes)
            .field("http2", &self.http2)
            .field("https", &self.https.is_some())
            .finish_non_exhaustive()
    }
}

impl Debug for RouteConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("RouteConfig")
            .field("name", &self.name)
            .field("path", &self.path)
            .field("aliases", &self.aliases)
            .field("auto_aliases", &self.auto_aliases)
            .field("mapping_policy", &self.mapping_policy)
            .finish_non_exhaustive()
    }
}

impl Debug for AliasSpec {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("AliasSpec")
            .field("action", &self.action)
            .field("kind", &self.kind)
            .field("method", &self.method)
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl Debug for MiddlewareCall {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("MiddlewareCall")
            .field("ctx", &self.ctx)
            .finish_non_exhaustive()
    }
}

impl Debug for Flow {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.write_str(match self {
            Self::Next(_) => "Next(..)",
            Self::Reply(..) => "Reply(..)",
        })
    }
}

impl Debug for Etag {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.write_str(match self {
            Self::Off => "Off",
            Self::Weak => "Weak",
            Self::Strong => "Strong",
            Self::Custom(_) => "Custom(..)",
        })
    }
}

impl Debug for RateLimit {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("RateLimit")
            .field("window", &self.window)
            .field("limit", &self.limit)
            .field("trust_forwarded_for", &self.trust_forwarded_for)
            .finish_non_exhaustive()
    }
}

impl Debug for RateLimiter {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("RateLimiter")
            .field("opts", &self.opts)
            .finish_non_exhaustive()
    }
}

impl Debug for MemoryStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("MemoryStore")
            .field("window", &self.window)
            .finish_non_exhaustive()
    }
}

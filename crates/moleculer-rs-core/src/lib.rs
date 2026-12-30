//! Core of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): broker, services, registry and transit.
//!
//! Use it through the `moleculer-rs` crate.

mod action;
mod broker;
mod builder;
mod cacher;
mod call;
#[cfg(feature = "cbor")]
mod cbor;
mod client;
mod context;
mod debug;
mod debugging;
mod dispatch;
mod error;
mod error_handler;
mod fake;
mod fault;
mod fxhash;
mod health;
mod hooks;
mod internal;
mod jsonext;
mod lifecycle;
mod meta;
pub mod metrics;
mod middleware;
mod object;
mod outgoing;
mod packets;
mod param;
mod pattern;
mod payload;
mod prepare;
mod registry;
mod serializer;
mod service;
mod services;
mod strategy;
mod stream;
mod tracer;
mod tracker;
mod transit;
mod transporter;
mod validator;
mod wire;

pub use action::{
    Action, ActionHandler, BoxFuture, BulkheadOptions, CircuitBreakerOptions, Event, EventHandler,
    FallbackHandler, Reply, ReplyValue, RetryOptions,
};
pub use broker::{BrokerOptions, EventListener, ServiceBroker};
pub use builder::BrokerBuilder;
pub use cacher::{
    CacheOptions, Cacher, EnabledIf, Keygen, LockOptions, MemoryCacher, MemoryLruCacher, Unlock,
};
pub use client::ActionClient;
#[doc(hidden)]
pub use client::ClientParams;
pub use context::{
    CallOptions, Context, EventInfo, EventOptions, EventType, Fallback, ServiceInfo,
};
pub use debugging::{ActionLogger, TransitLogger};
pub use dispatch::McallDef;
pub use error::{Error, ErrorDetails, Result};
pub use error_handler::ErrorInfo;
pub use fake::Fake;
pub use fault::{Bulkhead, CircuitBreaker, RetryPolicy};
pub use lifecycle::ServiceStatus;
pub use meta::Meta;
pub use middleware::{
    ActionDef, CallHandler, CallRequest, EmitHandler, EventDef, EventRequest, Middleware,
    ServiceDef, Visibility,
};
pub use packets::{PacketType, ProtocolVersion};
pub use pattern::matches as match_pattern;
pub use serde_json::{self, Map, Value, json};
pub use serializer::Serializer;
pub use service::{Service, Version};
pub use strategy::{CpuUsageOptions, CustomStrategy, LatencyOptions, ShardOptions, Strategy};
pub use stream::{Chunk, Stream, StreamSender, TrySendError};
pub use tracer::{
    ConsoleExporter, EventExporter, EventExporterOptions, Exporter, Fields, HandlerTracing,
    Sampling, Span, SpanConverter, SpanData, SpanLog, SpanOptions, SpanService, TagFields, Tracer,
    Tracing,
};
#[doc(hidden)]
pub use transit::set_package_version;
pub use transit::{Cluster, ClusterNode};
pub use transporter::{BalancedSubscription, Incoming, Subscription, Transporter, receive_tracked};

#![doc = include_str!("../README.md")]

pub use moleculer_rs_core::*;

#[cfg(feature = "macros")]
pub use moleculer_rs_macros::service;

/// NATS transporter.
#[cfg(feature = "nats")]
pub use moleculer_rs_transporter_nats as nats;

/// Common imports.
pub mod prelude {
    pub use moleculer_rs_core::{
        Action, CallOptions, Context, Error, Event, EventOptions, Map, Result, Service,
        ServiceBroker, Value, json,
    };

    #[cfg(feature = "macros")]
    pub use moleculer_rs_macros::service;
}

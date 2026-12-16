#![doc = include_str!("../README.md")]

/// NATS transporter.
#[cfg(feature = "nats")]
pub use moleculer_rs_transporter_nats as nats;

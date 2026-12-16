// Ported from moleculerjs/moleculer src/serializers/json.js

use serde::{Serialize, de::DeserializeOwned};

use crate::{Error, Result};

/// Wire format of packets. Every node of a cluster must use the same one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Serializer {
    /// JSON, the Moleculer default.
    #[default]
    Json,
}

impl Serializer {
    pub(crate) fn encode<T: Serialize>(self, value: &T) -> Result<Vec<u8>> {
        match self {
            Self::Json => Ok(serde_json::to_vec(value)?),
        }
    }

    pub(crate) fn decode<T: DeserializeOwned>(self, data: &[u8]) -> Result<T> {
        match self {
            Self::Json => serde_json::from_slice(data)
                .map_err(|err| Error::new(err.to_string(), 500, "INVALID_PACKET_DATA")),
        }
    }
}

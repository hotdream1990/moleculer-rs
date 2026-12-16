use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard},
};

use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::{Map, Value};

use crate::Stream;

/// Context meta. Shared by clones, so a handler's changes flow back to the caller.
#[derive(Clone, Default)]
pub struct Meta(Arc<Shared>);

/// State one call shares between caller and handler, in a single allocation.
#[derive(Default)]
struct Shared {
    map: Mutex<Map<String, Value>>,
    /// Stream the handler answers with; the flag spares a lock on every call.
    reply: Mutex<Option<Stream>>,
    has_reply: AtomicBool,
}

impl Meta {
    pub(crate) fn from_map(map: Map<String, Value>) -> Self {
        Self(Arc::new(Shared {
            map: Mutex::new(map),
            ..Shared::default()
        }))
    }

    fn lock(&self) -> MutexGuard<'_, Map<String, Value>> {
        self.0.map.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn set_reply(&self, stream: Stream) {
        *self.0.reply.lock().unwrap_or_else(|e| e.into_inner()) = Some(stream);
        self.0.has_reply.store(true, Ordering::Release);
    }

    pub(crate) fn take_reply(&self) -> Option<Stream> {
        if !self.0.has_reply.swap(false, Ordering::Acquire) {
            return None;
        }
        self.0
            .reply
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    /// Returns a copy of the value.
    pub fn get(&self, key: &str) -> Option<Value> {
        self.lock().get(key).cloned()
    }

    /// Sets a value, returning the previous one.
    pub fn insert(&self, key: impl Into<String>, value: impl Into<Value>) -> Option<Value> {
        self.lock().insert(key.into(), value.into())
    }

    /// Removes a value.
    pub fn remove(&self, key: &str) -> Option<Value> {
        self.lock().remove(key)
    }

    /// Copies every entry of `map` over this meta.
    pub fn extend(&self, map: Map<String, Value>) {
        self.lock().extend(map);
    }

    /// Snapshot of all entries.
    pub fn to_map(&self) -> Map<String, Value> {
        self.lock().clone()
    }
}

impl fmt::Debug for Meta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.lock().fmt(f)
    }
}

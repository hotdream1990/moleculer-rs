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
    /// Locals and response headers, allocated on first use: most calls have neither.
    extras: Mutex<Option<Box<Extras>>>,
    /// Request and response headers were set; each spares a lock per call.
    has_headers: AtomicBool,
    has_response_headers: AtomicBool,
}

#[derive(Default)]
struct Extras {
    /// `ctx.headers`: headers of the request or event.
    headers: Map<String, Value>,
    /// `ctx.locals`: values hooks hand to the handler; never sent.
    locals: Map<String, Value>,
    /// `ctx.responseHeaders`, sent with a remote answer.
    response_headers: Map<String, Value>,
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

    /// Whether a reply stream is waiting to be taken.
    pub(crate) fn has_reply(&self) -> bool {
        self.0.has_reply.load(Ordering::Acquire)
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

    /// Sets the request headers; nothing is allocated for none.
    pub(crate) fn set_headers(&self, headers: Map<String, Value>) {
        if headers.is_empty() {
            return;
        }
        lock(&self.0.extras).get_or_insert_default().headers = headers;
        self.0.has_headers.store(true, Ordering::Release);
    }

    pub(crate) fn header(&self, key: &str) -> Option<Value> {
        if !self.0.has_headers.load(Ordering::Acquire) {
            return None;
        }
        lock(&self.0.extras).as_ref()?.headers.get(key).cloned()
    }

    pub(crate) fn headers(&self) -> Map<String, Value> {
        if !self.0.has_headers.load(Ordering::Acquire) {
            return Map::new();
        }
        let extras = lock(&self.0.extras);
        extras
            .as_ref()
            .map(|e| e.headers.clone())
            .unwrap_or_default()
    }

    pub(crate) fn local(&self, key: &str) -> Option<Value> {
        lock(&self.0.extras).as_ref()?.locals.get(key).cloned()
    }

    pub(crate) fn set_local(&self, key: String, value: Value) {
        let mut extras = lock(&self.0.extras);
        extras.get_or_insert_default().locals.insert(key, value);
    }

    pub(crate) fn set_response_header(&self, key: String, value: Value) {
        let mut extras = lock(&self.0.extras);
        extras
            .get_or_insert_default()
            .response_headers
            .insert(key, value);
        self.0.has_response_headers.store(true, Ordering::Release);
    }

    pub(crate) fn response_headers(&self) -> Map<String, Value> {
        let extras = lock(&self.0.extras);
        extras
            .as_ref()
            .map(|e| e.response_headers.clone())
            .unwrap_or_default()
    }

    pub(crate) fn take_response_headers(&self) -> Map<String, Value> {
        if !self.0.has_response_headers.swap(false, Ordering::Acquire) {
            return Map::new();
        }
        let mut extras = lock(&self.0.extras);
        extras
            .as_mut()
            .map(|e| std::mem::take(&mut e.response_headers))
            .unwrap_or_default()
    }

    /// Returns a copy of the value. A `null` is `Some(Value::Null)`, not `None` (the web
    /// gateway sets `user` so when `authentication` returns no user): test with
    /// `meta.get("user").filter(|user| !user.is_null())`.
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

fn lock<T>(cell: &Mutex<T>) -> MutexGuard<'_, T> {
    cell.lock().unwrap_or_else(|e| e.into_inner())
}

impl fmt::Debug for Meta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.lock().fmt(f)
    }
}

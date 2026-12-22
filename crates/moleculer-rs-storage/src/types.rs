use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// How an object is stored and served. A bucket keeps these with the object and sends them back;
/// a directory keeps none of them (the file server decides from the name).
///
/// ```
/// # use moleculer_rs_storage::ObjectOptions;
/// let options = ObjectOptions::new()
///     .content_type("image/png")
///     .cache_control("public, max-age=60");
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ObjectOptions {
    /// `Content-Type`.
    pub content_type: Option<String>,
    /// `Content-Disposition`, for example from [`inline_disposition`](crate::inline_disposition).
    pub content_disposition: Option<String>,
    /// `Cache-Control`.
    pub cache_control: Option<String>,
}

impl ObjectOptions {
    /// Nothing set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets `Content-Type`.
    #[must_use]
    pub fn content_type(mut self, value: impl Into<String>) -> Self {
        self.content_type = Some(value.into());
        self
    }

    /// Sets `Content-Disposition`.
    #[must_use]
    pub fn content_disposition(mut self, value: impl Into<String>) -> Self {
        self.content_disposition = Some(value.into());
        self
    }

    /// Sets `Cache-Control`.
    #[must_use]
    pub fn cache_control(mut self, value: impl Into<String>) -> Self {
        self.cache_control = Some(value.into());
        self
    }
}

/// What [`Storage::head`](crate::Storage::head) found.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ObjectHead {
    /// Size of the object in bytes.
    pub size: u64,
    /// Its first bytes, as many as asked for (fewer when the object is shorter): enough to check
    /// the signature of the content.
    pub start: Vec<u8>,
}

impl ObjectHead {
    /// For a [`Storage`](crate::Storage) of your own.
    pub fn new(size: u64, start: Vec<u8>) -> Self {
        Self { size, start }
    }
}

/// Which page [`Storage::list`](crate::Storage::list) returns.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ListOptions {
    /// Most objects in the page, from 1 to 1000; `None` is 1000.
    pub limit: Option<usize>,
    /// [`ObjectList::next`] of the page before; `None` for the first page. Only the storage that
    /// gave it knows what it means.
    pub cursor: Option<String>,
}

impl ListOptions {
    /// The first page, of at most 1000 objects.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the most objects in the page.
    #[must_use]
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Continues after the page that gave this cursor.
    #[must_use]
    pub fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.cursor = Some(cursor.into());
        self
    }

    /// The limit to use: [`limit`](Self::limit) brought within 1 to 1000.
    pub fn page_size(&self) -> usize {
        self.limit.unwrap_or(1000).clamp(1, 1000)
    }
}

/// An object in a list.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ObjectInfo {
    /// Its key.
    pub key: String,
    /// Its size in bytes.
    pub size: u64,
}

impl ObjectInfo {
    /// For a [`Storage`](crate::Storage) of your own.
    pub fn new(key: impl Into<String>, size: u64) -> Self {
        Self {
            key: key.into(),
            size,
        }
    }
}

/// A page of [`Storage::list`](crate::Storage::list).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ObjectList {
    /// The objects of the page.
    pub objects: Vec<ObjectInfo>,
    /// The cursor of the next page; `None` when this is the last.
    pub next: Option<String>,
}

impl ObjectList {
    /// For a [`Storage`](crate::Storage) of your own.
    pub fn new(objects: Vec<ObjectInfo>, next: Option<String>) -> Self {
        Self { objects, next }
    }
}

/// A request that a browser can send to upload an object without the service in between.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedRequest {
    /// Where to send it (`PUT`).
    pub url: String,
    /// Headers it must carry.
    pub headers: BTreeMap<String, String>,
}

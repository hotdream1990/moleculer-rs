use std::{collections::BTreeMap, future::Future, path::Path, pin::Pin, time::Duration};

use moleculer_rs_core::{Error, Result};
use serde::{Deserialize, Serialize};

/// The future of a [`Storage`] call.
pub type StorageFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// How an object is stored and served. A bucket keeps these with the object and sends them back;
/// a directory keeps none of them (the file server decides from the name).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjectOptions {
    /// `Content-Type`.
    pub content_type: Option<String>,
    /// `Content-Disposition`, for example from [`inline_disposition`].
    pub content_disposition: Option<String>,
    /// `Cache-Control`.
    pub cache_control: Option<String>,
}

/// What [`Storage::head`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectHead {
    /// Size of the object in bytes.
    pub size: u64,
    /// Its first bytes, as many as asked for (fewer when the object is shorter): enough to check
    /// the signature of the content.
    pub start: Vec<u8>,
}

/// A request that a browser can send to upload an object without the service in between.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedRequest {
    /// Where to send it (`PUT`).
    pub url: String,
    /// Headers it must carry.
    pub headers: BTreeMap<String, String>,
}

/// Where files are kept. Every method takes the key of the object; see the crate docs for what
/// a key is.
pub trait Storage: Send + Sync {
    /// Stores `body` under `key`, replacing what is there.
    fn put<'a>(
        &'a self,
        key: &'a str,
        body: Vec<u8>,
        options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()>;

    /// The whole object, in memory: for small ones.
    fn get<'a>(&'a self, key: &'a str) -> StorageFuture<'a, Vec<u8>>;

    /// Copies the object to the file `dest`, as a stream, so a large object is not in memory.
    fn download_to<'a>(&'a self, key: &'a str, dest: &'a Path) -> StorageFuture<'a, ()>;

    /// The size and the first `bytes` bytes of the object; `None` when there is no such object.
    fn head<'a>(&'a self, key: &'a str, bytes: usize) -> StorageFuture<'a, Option<ObjectHead>>;

    /// Stores the file at `path` under `key`, replacing what is there. The file is read as a
    /// stream, so a large one is not in memory.
    fn put_file<'a>(
        &'a self,
        key: &'a str,
        path: &'a Path,
        options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()>;

    /// Copies the object to a new key and keeps the source, with the `options` it is stored with
    /// there (those it had are replaced when any is set).
    fn copy<'a>(
        &'a self,
        from: &'a str,
        to: &'a str,
        options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()>;

    /// Moves the object to a new key, with the `options` it is stored with there (those it had
    /// are replaced when any is set). Here it is a copy and a delete; the source is gone only
    /// when the copy is done, so a failed move leaves it where it was.
    fn rename<'a>(
        &'a self,
        from: &'a str,
        to: &'a str,
        options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            self.copy(from, to, options).await?;
            self.delete(from).await
        })
    }

    /// Deletes the object; it is not an error when there is none.
    fn delete<'a>(&'a self, key: &'a str) -> StorageFuture<'a, ()>;

    /// The public address of the object.
    fn url(&self, key: &str) -> String;

    /// A request for a browser to upload the object under `key` within `ttl`, or `None` when this
    /// storage cannot take a direct upload and the bytes must go through the service.
    fn sign_put<'a>(
        &'a self,
        key: &'a str,
        content_type: &'a str,
        ttl: Duration,
    ) -> StorageFuture<'a, Option<SignedRequest>>;
}

/// Longest key, in bytes (the limit of S3).
const MAX_KEY: usize = 1024;

/// Checks a key: not empty, at most 1024 bytes, no empty, `.` or `..` segment, no leading `/`, no
/// control character or `\`.
pub fn check_key(key: &str) -> Result<()> {
    let bad = key.is_empty()
        || key.len() > MAX_KEY
        || key.chars().any(|c| c.is_control() || c == '\\')
        || key
            .split('/')
            .any(|s| s.is_empty() || s == "." || s == "..");
    if bad {
        return Err(Error::new(
            format!("'{key}' is not a valid storage key"),
            400,
            "STORAGE_INVALID_KEY",
        ));
    }
    Ok(())
}

/// The error for an object that is not there.
pub fn not_found(key: &str) -> Error {
    Error::new(format!("No object '{key}'"), 404, "STORAGE_NOT_FOUND")
}

/// The error for a failure of the storage that trying again does not fix.
pub fn storage_error(message: impl Into<String>) -> Error {
    Error::new(message, 500, "STORAGE_ERROR")
}

/// The error for a storage that cannot be reached or is busy: a retry can help.
pub fn unavailable(message: impl Into<String>) -> Error {
    Error::retryable_error(message, 503, "STORAGE_UNAVAILABLE")
}

/// A `Content-Disposition` value that shows the object inline under the name `name`: an ASCII
/// fallback and the real name in the form of RFC 5987, so any browser saves it under the right
/// name. For [`ObjectOptions::content_disposition`].
pub fn inline_disposition(name: &str) -> String {
    let ascii: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "-._ ".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect();
    let mut encoded = String::new();
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    format!("inline; filename=\"{ascii}\"; filename*=UTF-8''{encoded}")
}

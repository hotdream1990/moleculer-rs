use std::{future::Future, path::Path, pin::Pin, time::Duration};

use moleculer_rs_core::{Error, Result};
use tokio::io::AsyncRead;

use crate::types::{ListOptions, ObjectHead, ObjectList, ObjectOptions, SignedRequest};

/// The future of a [`Storage`] call.
pub type StorageFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// The content of an object, read as it arrives.
pub type ObjectReader = Pin<Box<dyn AsyncRead + Send>>;

/// Where files are kept. Every method takes the key of the object; see the crate docs for what
/// a key is.
///
/// [`list`](Self::list), [`get_range`](Self::get_range), [`get_reader`](Self::get_reader) and
/// [`sign_get`](Self::sign_get) have a default that fails with `STORAGE_UNSUPPORTED` (501), for
/// a storage that cannot do them.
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

    /// Up to `length` bytes of the object from byte `offset`: fewer when the object ends first,
    /// none when `offset` is at or past its end.
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        length: u64,
    ) -> StorageFuture<'a, Vec<u8>> {
        let _ = (key, offset, length);
        Box::pin(async { Err(unsupported("a ranged read")) })
    }

    /// The whole object as a stream, so a large one is not in memory.
    fn get_reader<'a>(&'a self, key: &'a str) -> StorageFuture<'a, ObjectReader> {
        let _ = key;
        Box::pin(async { Err(unsupported("a streamed read")) })
    }

    /// One page of the objects whose key starts with `prefix` (empty for all), in the byte order
    /// of the keys. The prefix is plain text, not a directory: `a/b` also matches `a/bc`.
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        options: &'a ListOptions,
    ) -> StorageFuture<'a, ObjectList> {
        let _ = (prefix, options);
        Box::pin(async { Err(unsupported("listing")) })
    }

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
    /// when the copy is done, so a failed move leaves it where it was. Moving a key to itself
    /// keeps the object, and replaces its options when any is set.
    fn rename<'a>(
        &'a self,
        from: &'a str,
        to: &'a str,
        options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            if from != to {
                self.copy(from, to, options).await?;
                return self.delete(from).await;
            }
            // There is nothing to delete, and a server may refuse a copy that changes nothing.
            if options != &ObjectOptions::default() {
                return self.copy(from, to, options).await;
            }
            match self.head(from, 0).await? {
                Some(_) => Ok(()),
                None => Err(not_found(from)),
            }
        })
    }

    /// Deletes the object; it is not an error when there is none.
    fn delete<'a>(&'a self, key: &'a str) -> StorageFuture<'a, ()>;

    /// The public address of the object, with the key percent-encoded
    /// ([`encode_key`]), so pass the key as it is, not encoded.
    fn url(&self, key: &str) -> String;

    /// An address that lets anyone who has it download the object for `ttl`, for a storage that
    /// is not public.
    fn sign_get<'a>(&'a self, key: &'a str, ttl: Duration) -> StorageFuture<'a, String> {
        let _ = (key, ttl);
        Box::pin(async { Err(unsupported("a signed download address")) })
    }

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

/// A key as part of a URL: every byte is percent-encoded but the unreserved ones of RFC 3986 and
/// the `/` between segments. For the [`url`](Storage::url) of a [`Storage`] of your own.
pub fn encode_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for byte in key.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~/".contains(&byte) {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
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

/// The error for an operation that this storage does not have.
pub fn unsupported(operation: &str) -> Error {
    Error::new(
        format!("This storage does not support {operation}"),
        501,
        "STORAGE_UNSUPPORTED",
    )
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

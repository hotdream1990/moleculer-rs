//! File storage for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): one [`Storage`]
//! trait, with a directory on disk ([`LocalStorage`]) here and an S3 or R2 bucket in
//! `moleculer-rs-storage-s3`, so a service picks one at start-up and the rest of the code does
//! not care which.
//!
//! This is a crate of its own: add `moleculer-rs-storage` to your dependencies, next to
//! `moleculer-rs`, and `use moleculer_rs_storage`.
//!
//! ```no_run
//! use std::{sync::Arc, time::Duration};
//! use moleculer_rs_storage::{ListOptions, LocalStorage, ObjectOptions, Storage};
//!
//! # async fn demo() -> moleculer_rs_core::Result<()> {
//! // Keys that end with `.upload` are kept from the file server until they are renamed.
//! let local = LocalStorage::new("public/media", "/media").staging_suffixes([".upload"]);
//! let storage: Arc<dyn Storage> = Arc::new(local);
//! storage.put("library/a.png.upload", b"...".to_vec(), &ObjectOptions::default()).await?;
//! storage.rename("library/a.png.upload", "library/a.png", &ObjectOptions::default()).await?;
//! let url = storage.url("library/a.png");   // "/media/library/a.png"
//! // A bucket can take the upload straight from the browser; a directory cannot (None).
//! let signed = storage.sign_put("library/b.png.upload", "image/png", Duration::from_secs(600)).await?;
//! // Pages of the objects below a prefix.
//! let page = storage.list("library/", &ListOptions::new().limit(100)).await?;
//! let first = storage.get_range("library/a.png", 0, 16).await?;
//! # let _ = (url, signed, page, first);
//! # Ok(())
//! # }
//! ```
//!
//! Keys are the same on every storage: segments separated by `/`, no empty segment, no `.` or
//! `..`, no leading `/`. A key that is not valid is a `STORAGE_INVALID_KEY` error (400), a missing
//! object a `STORAGE_NOT_FOUND` error (404), a failure of the storage itself `STORAGE_ERROR`
//! (500) or, for a connection that fails or a server that is busy, a retryable
//! `STORAGE_UNAVAILABLE` (503). An operation that a storage does not have is
//! `STORAGE_UNSUPPORTED` (501).

mod local;
mod local_list;
mod storage;
mod types;

pub use local::LocalStorage;
pub use storage::{
    ObjectReader, Storage, StorageFuture, check_key, encode_key, inline_disposition, not_found,
    storage_error, unavailable, unsupported,
};
pub use types::{ListOptions, ObjectHead, ObjectInfo, ObjectList, ObjectOptions, SignedRequest};

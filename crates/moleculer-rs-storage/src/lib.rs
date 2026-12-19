//! File storage for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): one [`Storage`]
//! trait, with a directory on disk ([`LocalStorage`]) here and an S3 or R2 bucket in
//! `moleculer-rs-storage-s3`, so a service picks one at start-up and the rest of the code does
//! not care which.
//!
//! Use it through the `moleculer-rs` crate (`storage` feature).
//!
//! ```no_run
//! use std::{sync::Arc, time::Duration};
//! use moleculer_rs_storage::{LocalStorage, ObjectOptions, Storage};
//!
//! # async fn demo() -> moleculer_rs_core::Result<()> {
//! let storage: Arc<dyn Storage> = Arc::new(LocalStorage::new("public/media", "/media"));
//! // A new upload waits under a key that ends with `.upload`; it is promoted when it is complete.
//! storage.put("library/a.png.upload", b"...".to_vec(), &ObjectOptions::default()).await?;
//! storage.rename("library/a.png.upload", "library/a.png", &ObjectOptions::default()).await?;
//! let url = storage.url("library/a.png");   // "/media/library/a.png"
//! // A bucket can take the upload straight from the browser; a directory cannot (None).
//! let signed = storage.sign_put("library/b.png.upload", "image/png", Duration::from_secs(600)).await?;
//! # let _ = (url, signed);
//! # Ok(())
//! # }
//! ```
//!
//! Keys are the same on every storage: segments separated by `/`, no empty segment, no `.` or
//! `..`, no leading `/`. A key that is not valid is a `STORAGE_INVALID_KEY` error (400), a missing
//! object a `STORAGE_NOT_FOUND` error (404), a failure of the storage itself `STORAGE_ERROR`
//! (500) or, for a connection that fails or a server that is busy, a retryable
//! `STORAGE_UNAVAILABLE` (503).

mod local;
mod storage;

pub use local::LocalStorage;
pub use storage::{
    ObjectHead, ObjectOptions, SignedRequest, Storage, StorageFuture, check_key,
    inline_disposition, not_found, storage_error, unavailable,
};

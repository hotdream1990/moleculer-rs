//! A bucket on S3, Cloudflare R2 or another S3-compatible server, as a
//! [`Storage`](moleculer_rs_storage::Storage) for
//! [moleculer-rs](https://github.com/hotdream1990/moleculer-rs), with the signed and multipart
//! uploads that let a browser send a large file straight to the bucket.
//!
//! This is a crate of its own: add `moleculer-rs-storage-s3` and `moleculer-rs-storage` to your
//! dependencies, next to `moleculer-rs`, and `use moleculer_rs_storage_s3`. It needs Rust 1.94.1,
//! as the AWS SDK does.
//!
//! [`put_file`](moleculer_rs_storage::Storage::put_file),
//! [`copy`](moleculer_rs_storage::Storage::copy) and
//! [`rename`](moleculer_rs_storage::Storage::rename) are one request each, and S3 takes at most
//! 5 GB that way: a larger object, sent with a multipart upload, cannot be copied or renamed by
//! this crate, so upload it to the key it is to keep.
//!
//! [`S3Storage::new`] takes an endpoint and an access key. For an IAM role, a session token or
//! the rest of the AWS credential chain, build a client (with `aws-config`) and give it to
//! [`S3Storage::from_client`].
//!
//! ```no_run
//! use std::{sync::Arc, time::Duration};
//! use moleculer_rs_storage::Storage;
//! use moleculer_rs_storage_s3::{S3Options, S3Storage};
//!
//! # async fn demo() -> moleculer_rs_core::Result<()> {
//! let s3 = S3Storage::new(
//!     S3Options::new("https://abc.r2.cloudflarestorage.com", "files", "key id", "secret")
//!         .region("auto")
//!         .public_url("https://files.example.com"),
//! )?;
//! // A large file: the service opens the upload and signs each part; the browser sends them.
//! let upload = s3.create_multipart("library/big.mp4.upload", "video/mp4").await?;
//! let part = s3.sign_part("library/big.mp4.upload", &upload, 1, Duration::from_secs(600)).await?;
//! # let _ = part;
//! let storage: Arc<dyn Storage> = Arc::new(s3);
//! # Ok(())
//! # }
//! ```

pub use aws_sdk_s3;

mod error;
mod options;
mod s3;

pub use options::S3Options;
pub use s3::{CompletedPart, S3Storage};

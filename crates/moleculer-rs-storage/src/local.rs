use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use moleculer_rs_core::Result;
use tokio::io::AsyncReadExt;

use crate::storage::{
    ObjectHead, ObjectOptions, SignedRequest, Storage, StorageFuture, check_key, not_found,
    storage_error,
};

/// Where the files of unfinished uploads go, below the root.
const STAGING: &str = ".staging";

/// Files in a directory. The file server (for example the `Assets` of `moleculer-rs-web`) serves
/// the directory at `base_url`; it does not serve names that start with a dot.
///
/// The directory does not keep [`ObjectOptions`]: the file server decides the type and the
/// headers from the name.
pub struct LocalStorage {
    root: PathBuf,
    base_url: String,
    staging: Vec<String>,
    counter: AtomicU64,
}

impl LocalStorage {
    /// Files below `root`, served at `base_url`. The directory is created when the first file is
    /// stored.
    pub fn new(root: impl Into<PathBuf>, base_url: impl Into<String>) -> Self {
        Self {
            root: root.into(),
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            staging: vec![".upload".into(), ".part".into()],
            counter: AtomicU64::new(0),
        }
    }

    /// The key suffixes of unfinished uploads, default `.upload` and `.part`. A key that ends with
    /// one is stored below `.staging/`, out of reach of the file server, until
    /// [`rename`](Storage::rename) moves it to its final key.
    #[must_use]
    pub fn staging_suffixes<I, S>(mut self, suffixes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.staging = suffixes.into_iter().map(Into::into).collect();
        self
    }

    /// Where the object of `key` is on the disk.
    pub fn path(&self, key: &str) -> Result<PathBuf> {
        check_key(key)?;
        if self
            .staging
            .iter()
            .any(|suffix| key.ends_with(suffix.as_str()))
        {
            Ok(self.root.join(STAGING).join(key))
        } else {
            Ok(self.root.join(key))
        }
    }

    /// Puts a copy of the file `source` at `target` the way `put` does: written beside it and
    /// renamed, so a reader never sees half a file. A missing source is `missing_key`.
    async fn place(&self, source: &Path, target: &Path, missing_key: Option<&str>) -> Result<()> {
        Self::ensure_parent(target).await?;
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let tmp = target.with_file_name(format!(".tmp-{}-{n}", std::process::id()));
        if let Err(err) = tokio::fs::copy(source, &tmp).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(match missing_key {
                Some(key) if missing(&err) => not_found(key),
                _ => io(err),
            });
        }
        tokio::fs::rename(&tmp, target).await.map_err(|err| {
            let _ = std::fs::remove_file(&tmp);
            io(err)
        })
    }

    async fn ensure_parent(path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(io)?;
        }
        Ok(())
    }
}

fn io(err: std::io::Error) -> moleculer_rs_core::Error {
    storage_error(format!("Cannot use the storage directory: {err}"))
}

fn missing(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::NotFound
}

impl Storage for LocalStorage {
    fn put<'a>(
        &'a self,
        key: &'a str,
        body: Vec<u8>,
        _options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            let path = self.path(key)?;
            Self::ensure_parent(&path).await?;
            // Written beside the file and renamed, so a reader never sees half a file.
            let n = self.counter.fetch_add(1, Ordering::Relaxed);
            let tmp = path.with_file_name(format!(".tmp-{}-{n}", std::process::id()));
            tokio::fs::write(&tmp, body).await.map_err(io)?;
            tokio::fs::rename(&tmp, &path).await.map_err(|err| {
                let _ = std::fs::remove_file(&tmp);
                io(err)
            })
        })
    }

    fn put_file<'a>(
        &'a self,
        key: &'a str,
        path: &'a Path,
        _options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()> {
        Box::pin(async move { self.place(path, &self.path(key)?, None).await })
    }

    fn copy<'a>(
        &'a self,
        from: &'a str,
        to: &'a str,
        _options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            let (source, target) = (self.path(from)?, self.path(to)?);
            self.place(&source, &target, Some(from)).await
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> StorageFuture<'a, Vec<u8>> {
        Box::pin(async move {
            let path = self.path(key)?;
            tokio::fs::read(path).await.map_err(|err| {
                if missing(&err) {
                    not_found(key)
                } else {
                    io(err)
                }
            })
        })
    }

    fn download_to<'a>(&'a self, key: &'a str, dest: &'a Path) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            let path = self.path(key)?;
            tokio::fs::copy(path, dest).await.map(drop).map_err(|err| {
                if missing(&err) {
                    not_found(key)
                } else {
                    io(err)
                }
            })
        })
    }

    fn head<'a>(&'a self, key: &'a str, bytes: usize) -> StorageFuture<'a, Option<ObjectHead>> {
        Box::pin(async move {
            let path = self.path(key)?;
            let mut file = match tokio::fs::File::open(path).await {
                Ok(file) => file,
                Err(err) if missing(&err) => return Ok(None),
                Err(err) => return Err(io(err)),
            };
            let size = file.metadata().await.map_err(io)?.len();
            let mut start = Vec::new();
            (&mut file)
                .take(bytes as u64)
                .read_to_end(&mut start)
                .await
                .map_err(io)?;
            Ok(Some(ObjectHead { size, start }))
        })
    }

    fn rename<'a>(
        &'a self,
        from: &'a str,
        to: &'a str,
        _options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            let (source, target) = (self.path(from)?, self.path(to)?);
            Self::ensure_parent(&target).await?;
            tokio::fs::rename(source, target).await.map_err(|err| {
                if missing(&err) {
                    not_found(from)
                } else {
                    io(err)
                }
            })
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            match tokio::fs::remove_file(self.path(key)?).await {
                Err(err) if !missing(&err) => Err(io(err)),
                _ => Ok(()),
            }
        })
    }

    fn url(&self, key: &str) -> String {
        format!("{}/{key}", self.base_url)
    }

    fn sign_put<'a>(
        &'a self,
        key: &'a str,
        _content_type: &'a str,
        _ttl: Duration,
    ) -> StorageFuture<'a, Option<SignedRequest>> {
        Box::pin(async move {
            check_key(key)?;
            Ok(None)
        })
    }
}

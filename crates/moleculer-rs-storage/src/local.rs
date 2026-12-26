use std::{
    collections::hash_map::RandomState,
    hash::BuildHasher,
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use moleculer_rs_core::Result;
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};

use crate::{
    storage::{
        ObjectReader, Storage, StorageFuture, check_key, encode_key, not_found, storage_error,
    },
    types::{ListOptions, ObjectHead, ObjectList, ObjectOptions, SignedRequest},
};

/// Where the files with a staging suffix go, below the root.
pub(crate) const STAGING: &str = ".staging";

/// Files in a directory. The file server (for example the `Assets` of `moleculer-rs-web`) serves
/// the directory at `base_url`; it does not serve names that start with a dot.
///
/// The directory does not keep [`ObjectOptions`]: the file server decides the type and the
/// headers from the name. It cannot sign addresses, so [`sign_put`](Storage::sign_put) gives
/// `None` and [`sign_get`](Storage::sign_get) fails with `STORAGE_UNSUPPORTED`.
pub struct LocalStorage {
    root: PathBuf,
    base_url: String,
    staging: Vec<String>,
    counter: AtomicU64,
}

impl std::fmt::Debug for LocalStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalStorage")
            .field("root", &self.root)
            .field("base_url", &self.base_url)
            .finish_non_exhaustive()
    }
}

impl LocalStorage {
    /// Files below `root`, served at `base_url`. The directory is created when the first file is
    /// stored.
    pub fn new(root: impl Into<PathBuf>, base_url: impl Into<String>) -> Self {
        Self {
            root: root.into(),
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            staging: Vec::new(),
            counter: AtomicU64::new(0),
        }
    }

    /// Keeps unfinished uploads away from the file server; off by default. A key that ends with
    /// one of these suffixes (for example `.upload`) is stored below `.staging/` until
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
        if self.is_staged(key) {
            Ok(self.root.join(STAGING).join(key))
        } else {
            Ok(self.root.join(key))
        }
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn has_staging(&self) -> bool {
        !self.staging.is_empty()
    }

    pub(crate) fn is_staged(&self, key: &str) -> bool {
        self.staging
            .iter()
            .any(|suffix| key.ends_with(suffix.as_str()))
    }

    /// The file of the object; a directory is not an object.
    async fn open(&self, key: &str) -> Result<tokio::fs::File> {
        let file = tokio::fs::File::open(self.path(key)?)
            .await
            .map_err(|err| {
                if missing(&err) {
                    not_found(key)
                } else {
                    io(err)
                }
            })?;
        if file.metadata().await.map_err(io)?.is_dir() {
            return Err(not_found(key));
        }
        Ok(file)
    }

    /// A name beside `target` that no other process or storage on the same directory picks.
    fn temporary(&self, target: &Path) -> Temporary {
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let random = RandomState::new().hash_one(n);
        Temporary(target.with_file_name(format!(".tmp-{}-{random}", std::process::id())))
    }

    /// Writes the object beside `target` with `write`, then renames it there, so a reader never
    /// sees half a file. Nothing is left when it fails or the caller gives up.
    async fn staged<W>(&self, target: &Path, write: W) -> std::io::Result<()>
    where
        W: FnOnce(&Path) -> std::io::Result<()> + Send + 'static,
    {
        let tmp = self.temporary(target);
        // The task owns the name: if nobody waits for it any more, its output is dropped when it
        // ends and the file goes with it.
        let tmp = tokio::task::spawn_blocking(move || write(&tmp.0).map(|()| tmp))
            .await
            .map_err(std::io::Error::other)??;
        tokio::fs::rename(&tmp.0, target).await
    }

    /// Puts a copy of the file `source` at `target` the way `put` does. A missing source is
    /// `missing_key`.
    async fn place(&self, source: &Path, target: &Path, missing_key: Option<&str>) -> Result<()> {
        if let Some(key) = missing_key
            && tokio::fs::metadata(source).await.is_ok_and(|m| m.is_dir())
        {
            return Err(not_found(key));
        }
        Self::ensure_parent(target).await?;
        let from = source.to_path_buf();
        self.staged(target, move |tmp| std::fs::copy(from, tmp).map(drop))
            .await
            .map_err(|err| match missing_key {
                Some(key) if source_missing(&err) => not_found(key),
                _ => io(err),
            })
    }

    async fn ensure_parent(path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(io)?;
        }
        Ok(())
    }
}

pub(crate) fn io(err: std::io::Error) -> moleculer_rs_core::Error {
    storage_error(format!("Cannot use the storage directory: {err}"))
}

/// Nothing that can be an object is there: no file, a file where a directory of the key should
/// be, or a directory.
pub(crate) fn missing(err: &std::io::Error) -> bool {
    use std::io::ErrorKind::{IsADirectory, NotADirectory, NotFound};
    matches!(err.kind(), NotFound | NotADirectory | IsADirectory)
}

/// [`missing`] for a copy or a rename whose source is known not to be a directory: then it is the
/// target that is one, and the source is not what is missing.
fn source_missing(err: &std::io::Error) -> bool {
    missing(err) && err.kind() != std::io::ErrorKind::IsADirectory
}

/// A file being written, removed unless it was renamed to its place.
struct Temporary(PathBuf);

impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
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
            self.staged(&path, move |tmp| {
                std::fs::File::create_new(tmp)?.write_all(&body)
            })
            .await
            .map_err(io)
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

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        length: u64,
    ) -> StorageFuture<'a, Vec<u8>> {
        Box::pin(async move {
            let mut file = self.open(key).await?;
            let mut bytes = Vec::new();
            if offset < file.metadata().await.map_err(io)?.len() {
                file.seek(SeekFrom::Start(offset)).await.map_err(io)?;
                file.take(length)
                    .read_to_end(&mut bytes)
                    .await
                    .map_err(io)?;
            }
            Ok(bytes)
        })
    }

    fn get_reader<'a>(&'a self, key: &'a str) -> StorageFuture<'a, ObjectReader> {
        Box::pin(async move { Ok(Box::pin(self.open(key).await?) as ObjectReader) })
    }

    fn list<'a>(
        &'a self,
        prefix: &'a str,
        options: &'a ListOptions,
    ) -> StorageFuture<'a, ObjectList> {
        Box::pin(self.list_page(prefix, options))
    }

    fn download_to<'a>(&'a self, key: &'a str, dest: &'a Path) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            // A missing object is told apart from a `dest` that cannot be written.
            self.open(key).await?;
            tokio::fs::copy(self.path(key)?, dest)
                .await
                .map(drop)
                .map_err(io)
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
            let meta = file.metadata().await.map_err(io)?;
            if meta.is_dir() {
                return Ok(None);
            }
            let size = meta.len();
            let mut start = Vec::new();
            (&mut file)
                .take(bytes as u64)
                .read_to_end(&mut start)
                .await
                .map_err(io)?;
            Ok(Some(ObjectHead::new(size, start)))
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
            if tokio::fs::metadata(&source).await.is_ok_and(|m| m.is_dir()) {
                return Err(not_found(from));
            }
            Self::ensure_parent(&target).await?;
            tokio::fs::rename(source, target).await.map_err(|err| {
                if source_missing(&err) {
                    not_found(from)
                } else {
                    io(err)
                }
            })
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            let path = self.path(key)?;
            match tokio::fs::remove_file(&path).await {
                // Removing a directory fails in a way that differs between systems.
                Err(err)
                    if !missing(&err)
                        && !tokio::fs::metadata(&path).await.is_ok_and(|m| m.is_dir()) =>
                {
                    Err(io(err))
                }
                _ => Ok(()),
            }
        })
    }

    fn url(&self, key: &str) -> String {
        format!("{}/{}", self.base_url, encode_key(key))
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

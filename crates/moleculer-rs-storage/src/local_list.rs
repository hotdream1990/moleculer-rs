//! Listing of a directory storage.
use std::path::Path;

use moleculer_rs_core::Result;

use crate::{
    local::{LocalStorage, STAGING, io, missing},
    storage::check_key,
    types::{ListOptions, ObjectInfo, ObjectList},
};

impl LocalStorage {
    /// Reads the whole directory and sorts it, for every page: meant for directories of modest
    /// size. Symbolic links are not listed.
    pub(crate) async fn list_page(
        &self,
        prefix: &str,
        options: &ListOptions,
    ) -> Result<ObjectList> {
        let mut found = Vec::new();
        self.walk(self.root(), prefix, false, &mut found).await?;
        if self.has_staging() {
            let staging = self.root().join(STAGING);
            self.walk(&staging, prefix, true, &mut found).await?;
        }
        if let Some(cursor) = &options.cursor {
            found.retain(|object| object.key.as_str() > cursor.as_str());
        }
        found.sort_by(|a, b| a.key.cmp(&b.key));
        let size = options.page_size();
        let more = found.len() > size;
        found.truncate(size);
        let next = found
            .last()
            .filter(|_| more)
            .map(|object| object.key.clone());
        Ok(ObjectList::new(found, next))
    }

    /// Adds the objects below `base` that match. The prefix is only compared with the names that
    /// are read, never joined to a path, so it cannot lead out of the directory.
    async fn walk(
        &self,
        base: &Path,
        prefix: &str,
        staged: bool,
        found: &mut Vec<ObjectInfo>,
    ) -> Result<()> {
        let mut pending = vec![(base.to_path_buf(), String::new())];
        while let Some((dir, parent)) = pending.pop() {
            let mut entries = match tokio::fs::read_dir(&dir).await {
                Ok(entries) => entries,
                Err(err) if missing(&err) => continue,
                Err(err) => return Err(io(err)),
            };
            while let Some(entry) = entries.next_entry().await.map_err(io)? {
                let Ok(name) = entry.file_name().into_string() else {
                    continue;
                };
                let kind = match entry.file_type().await {
                    Ok(kind) => kind,
                    Err(err) if missing(&err) => continue,
                    Err(err) => return Err(io(err)),
                };
                let key = format!("{parent}{name}");
                if kind.is_dir() {
                    let below = format!("{key}/");
                    let own = !staged && self.has_staging() && key == STAGING;
                    if !own && (below.starts_with(prefix) || prefix.starts_with(&below)) {
                        pending.push((entry.path(), below));
                    }
                } else if kind.is_file()
                    && key.starts_with(prefix)
                    && !temporary(&name)
                    && self.is_staged(&key) == staged
                    && check_key(&key).is_ok()
                {
                    match entry.metadata().await {
                        Ok(meta) => found.push(ObjectInfo::new(key, meta.len())),
                        Err(err) if missing(&err) => {}
                        Err(err) => return Err(io(err)),
                    }
                }
            }
        }
        Ok(())
    }
}

/// Whether this is a file that a `put` is still writing (`.tmp-<process>-<number>`).
fn temporary(name: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    name.strip_prefix(".tmp-")
        .and_then(|rest| rest.split_once('-'))
        .is_some_and(|(process, n)| digits(process) && digits(n))
}

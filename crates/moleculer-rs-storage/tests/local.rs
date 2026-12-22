//! `LocalStorage` on a temporary directory. No service is needed.
use std::{path::PathBuf, time::Duration};

use moleculer_rs_storage::{LocalStorage, ObjectOptions, Storage};

/// A directory that is removed when the test ends.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("mrs-storage-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        Self(path.join("root"))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.0.parent().unwrap());
    }
}

fn storage(dir: &Dir) -> LocalStorage {
    LocalStorage::new(&dir.0, "/media/").staging_suffixes([".upload", ".part"])
}

fn none() -> ObjectOptions {
    ObjectOptions::default()
}

#[tokio::test]
async fn an_upload_waits_in_staging_until_it_is_renamed() {
    let dir = Dir::new("rename");
    let local = storage(&dir);
    local
        .put("library/a/b.png.upload", b"hello".to_vec(), &none())
        .await
        .unwrap();
    assert!(dir.0.join(".staging/library/a/b.png.upload").exists());
    assert!(!dir.0.join("library").exists());
    local
        .rename("library/a/b.png.upload", "library/a/b.png", &none())
        .await
        .unwrap();
    assert!(dir.0.join("library/a/b.png").exists());
    assert!(!dir.0.join(".staging/library/a/b.png.upload").exists());
    assert_eq!(local.get("library/a/b.png").await.unwrap(), b"hello");
    assert_eq!(local.url("library/a/b.png"), "/media/library/a/b.png");
    let e = local
        .rename("missing.upload", "x.png", &none())
        .await
        .unwrap_err();
    assert_eq!(e.kind, "STORAGE_NOT_FOUND");
}

#[tokio::test]
async fn head_get_and_delete() {
    let dir = Dir::new("head");
    let local = storage(&dir);
    local
        .put("a/b.png", b"hello".to_vec(), &none())
        .await
        .unwrap();
    let head = local.head("a/b.png", 3).await.unwrap().unwrap();
    assert_eq!((head.size, head.start.as_slice()), (5, &b"hel"[..]));
    assert!(local.head("nope.png", 3).await.unwrap().is_none());
    let e = local.get("nope.png").await.unwrap_err();
    assert_eq!((e.kind.as_str(), e.code), ("STORAGE_NOT_FOUND", 404));
    local
        .put("a/b.png", b"second".to_vec(), &none())
        .await
        .unwrap();
    assert_eq!(local.get("a/b.png").await.unwrap(), b"second");
    let temp_files = std::fs::read_dir(dir.0.join("a"))
        .unwrap()
        .filter(|f| {
            f.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .contains(".tmp-")
        })
        .count();
    assert_eq!(temp_files, 0, "a put leaves no temporary file");
    local.delete("a/b.png").await.unwrap();
    local.delete("a/b.png").await.unwrap();
    assert!(local.head("a/b.png", 1).await.unwrap().is_none());
    assert!(
        local
            .sign_put("k", "image/png", Duration::from_secs(60))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_key_that_leaves_the_root_is_refused() {
    let dir = Dir::new("keys");
    let local = storage(&dir);
    for bad in [
        "../x",
        "a/../../x",
        "/abs",
        "a//b",
        "a/./b",
        "",
        "a\\b",
        "a/\u{0}b",
    ] {
        let e = local.put(bad, vec![1], &none()).await.unwrap_err();
        assert_eq!(
            (e.kind.as_str(), e.code),
            ("STORAGE_INVALID_KEY", 400),
            "key {bad:?}"
        );
    }
    assert!(
        !dir.0.parent().unwrap().join("x").exists(),
        "nothing was written outside the root"
    );
}

#[tokio::test]
async fn copy_put_file_and_download_to_work_on_files() {
    let dir = Dir::new("files");
    let local = storage(&dir);
    let data: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::create_dir_all(&dir.0).unwrap();
    let source = dir.0.join("source.bin");
    std::fs::write(&source, &data).unwrap();
    local
        .put_file("pf/a.mp4.upload", &source, &none())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(dir.0.join(".staging/pf/a.mp4.upload")).unwrap(),
        data
    );
    local
        .copy("pf/a.mp4.upload", "pf/a.mp4", &none())
        .await
        .unwrap();
    assert_eq!(std::fs::read(dir.0.join("pf/a.mp4")).unwrap(), data);
    assert!(
        dir.0.join(".staging/pf/a.mp4.upload").exists(),
        "copy keeps the source"
    );
    let copy = dir.0.join("copy.bin");
    local.download_to("pf/a.mp4", &copy).await.unwrap();
    assert_eq!(std::fs::read(&copy).unwrap(), data);
    let e = local
        .copy("pf/none.upload", "pf/n.mp4", &none())
        .await
        .unwrap_err();
    assert_eq!(e.kind, "STORAGE_NOT_FOUND");
    let leftovers = std::fs::read_dir(dir.0.join("pf"))
        .unwrap()
        .filter(|f| {
            f.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".tmp")
        })
        .count();
    assert_eq!(leftovers, 0, "a failed copy leaves no temporary file");
    let e = local
        .put_file("pf/z.bin", &dir.0.join("no-such-file"), &none())
        .await
        .unwrap_err();
    assert_eq!(e.kind, "STORAGE_ERROR");
}

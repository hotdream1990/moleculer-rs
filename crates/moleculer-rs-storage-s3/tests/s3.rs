//! `S3Storage` against a real S3 server. Ignored until `TEST_S3_ENDPOINT`, `TEST_S3_ACCESS_KEY`
//! and `TEST_S3_SECRET_KEY` are set (and `curl` is installed, which sends the signed uploads
//! the way a browser would); see `tests/README.md`.
use std::{path::Path, process::Command, time::Duration};

use moleculer_rs_storage::{ObjectOptions, SignedRequest, Storage};
use moleculer_rs_storage_s3::{CompletedPart, S3Options, S3Storage};

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}, see tests/README.md"))
}

fn bucket() -> String {
    std::env::var("TEST_S3_BUCKET").unwrap_or_else(|_| "mrs-test".into())
}

async fn s3() -> S3Storage {
    let s3 = S3Storage::new(S3Options::new(
        env("TEST_S3_ENDPOINT"),
        bucket(),
        env("TEST_S3_ACCESS_KEY"),
        env("TEST_S3_SECRET_KEY"),
    ))
    .unwrap();
    let _ = s3.client().create_bucket().bucket(bucket()).send().await;
    s3
}

/// A key prefix no other run has used.
fn run(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("test-{name}-{nanos}")
}

fn bytes(n: usize, seed: u64) -> Vec<u8> {
    let mut x = seed;
    (0..n)
        .map(|_| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (x >> 33) as u8
        })
        .collect()
}

/// Sends a signed upload with `curl`, as a browser would: its status and the `ETag` it got.
fn curl_put(request: &SignedRequest, body: &[u8], scratch: &Path) -> (String, String) {
    std::fs::write(scratch, body).unwrap();
    let mut curl = Command::new("curl");
    curl.args([
        "-s",
        "-D",
        "-",
        "-o",
        "/dev/null",
        "-w",
        "HTTP %{http_code}",
        "-X",
        "PUT",
        "--data-binary",
        &format!("@{}", scratch.display()),
    ]);
    for (name, value) in &request.headers {
        curl.args(["-H", &format!("{name}: {value}")]);
    }
    curl.arg(&request.url);
    let out = String::from_utf8_lossy(&curl.output().expect("curl is needed").stdout).to_string();
    let etag = out
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("etag:"))
        .map(|l| l.split_once(':').unwrap().1.trim().to_string())
        .unwrap_or_default();
    (
        out.rsplit("HTTP ").next().unwrap_or("").trim().to_string(),
        etag,
    )
}

fn none() -> ObjectOptions {
    ObjectOptions::default()
}

#[tokio::test]
#[ignore = "needs an S3 server, see tests/README.md"]
async fn put_head_get_rename_and_delete_work_with_odd_keys_and_keep_or_replace_metadata() {
    let (s3, dir) = (s3().await, run("odd"));
    let (upload, done) = (
        format!("{dir}/a b/ü.png.upload"),
        format!("{dir}/a b/ü.png"),
    );
    let png = bytes(300_000, 1);
    s3.put(
        &upload,
        png.clone(),
        &ObjectOptions {
            content_type: Some("application/octet-stream".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let head = s3.head(&upload, 4096).await.unwrap().unwrap();
    assert_eq!((head.size, head.start.as_slice()), (300_000, &png[..4096]));
    assert!(
        s3.head(&format!("{dir}/nope.png"), 10)
            .await
            .unwrap()
            .is_none()
    );
    let e = s3.get(&format!("{dir}/nope.png")).await.unwrap_err();
    assert_eq!((e.kind.as_str(), e.code), ("STORAGE_NOT_FOUND", 404));

    let options = ObjectOptions {
        content_type: Some("image/png".into()),
        cache_control: Some("public, max-age=60".into()),
        content_disposition: Some("inline; filename=\"ü.png\"".into()),
    };
    s3.rename(&upload, &done, &options).await.unwrap();
    assert!(
        s3.head(&upload, 1).await.unwrap().is_none(),
        "the source is gone"
    );
    assert_eq!(s3.get(&done).await.unwrap(), png);
    let meta = s3
        .client()
        .head_object()
        .bucket(bucket())
        .key(&done)
        .send()
        .await
        .unwrap();
    assert_eq!(
        meta.content_type(),
        Some("image/png"),
        "a rename replaces the content type"
    );

    // Cache-Control and Content-Disposition are stored by a put. (Some servers, SeaweedFS among
    // them, drop them from a copy that replaces the metadata, so a rename is not checked for them.)
    let styled = format!("{dir}/styled.png");
    s3.put(&styled, png.clone(), &options).await.unwrap();
    let meta = s3
        .client()
        .head_object()
        .bucket(bucket())
        .key(&styled)
        .send()
        .await
        .unwrap();
    assert_eq!(meta.cache_control(), Some("public, max-age=60"));
    assert!(
        meta.content_disposition()
            .is_some_and(|d| d.contains("inline"))
    );

    let (text, kept) = (format!("{dir}/keep.txt"), format!("{dir}/kept.txt"));
    s3.put(
        &text,
        b"x".to_vec(),
        &ObjectOptions {
            content_type: Some("text/plain".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    s3.rename(&text, &kept, &none()).await.unwrap();
    let meta = s3
        .client()
        .head_object()
        .bucket(bucket())
        .key(&kept)
        .send()
        .await
        .unwrap();
    assert_eq!(
        meta.content_type(),
        Some("text/plain"),
        "a rename with no options keeps the metadata"
    );

    s3.delete(&done).await.unwrap();
    s3.delete(&done).await.unwrap();
    assert!(s3.head(&done, 1).await.unwrap().is_none());
    s3.delete(&kept).await.unwrap();
    s3.delete(&styled).await.unwrap();
}

#[tokio::test]
#[ignore = "needs an S3 server, see tests/README.md"]
async fn big_files_are_streamed_by_put_file_download_to_and_copy() {
    let (s3, dir) = (s3().await, run("files"));
    let big = bytes(6 * 1024 * 1024, 2);
    let scratch = std::env::temp_dir().join(format!("{dir}.bin"));
    std::fs::write(&scratch, &big).unwrap();
    let source = format!("{dir}/a.mp4.upload");
    s3.put_file(
        &source,
        &scratch,
        &ObjectOptions {
            content_type: Some("video/mp4".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let head = s3.head(&source, 4).await.unwrap().unwrap();
    assert_eq!(
        (head.size, head.start.as_slice()),
        (big.len() as u64, &big[..4])
    );
    let target = format!("{dir}/a.mp4");
    s3.copy(&source, &target, &none()).await.unwrap();
    s3.copy(&source, &target, &none()).await.unwrap();
    assert!(
        s3.head(&source, 1).await.unwrap().is_some(),
        "copy keeps the source, so a promotion can be retried"
    );
    let back = std::env::temp_dir().join(format!("{dir}-back.bin"));
    s3.download_to(&target, &back).await.unwrap();
    assert_eq!(std::fs::read(&back).unwrap(), big);
    let moved = format!("{dir}/c.mp4");
    s3.rename(&source, &moved, &none()).await.unwrap();
    assert!(
        s3.head(&moved, 1).await.unwrap().is_some() && s3.head(&source, 1).await.unwrap().is_none()
    );
    // S3 and MinIO answer 404 for a missing source and SeaweedFS 4 answers 400, so only the error is checked.
    s3.copy(&format!("{dir}/none"), &format!("{dir}/n"), &none())
        .await
        .unwrap_err();
    let e = s3
        .put_file(
            &format!("{dir}/z"),
            &scratch.with_extension("missing"),
            &none(),
        )
        .await
        .unwrap_err();
    assert_eq!(e.kind, "STORAGE_ERROR");
    for key in [&target, &moved] {
        s3.delete(key).await.unwrap();
    }
    let _ = (std::fs::remove_file(&scratch), std::fs::remove_file(&back));
}

#[tokio::test]
#[ignore = "needs an S3 server, see tests/README.md"]
async fn a_signed_upload_is_accepted_for_its_key_only() {
    let (s3, dir) = (s3().await, run("signed"));
    let png = bytes(100_000, 3);
    let scratch = std::env::temp_dir().join(format!("{dir}.bin"));
    let key = format!("{dir}/x.png");
    let signed = s3
        .sign_put(&key, "image/png", Duration::from_secs(120))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(curl_put(&signed, &png, &scratch).0, "200");
    assert_eq!(s3.get(&key).await.unwrap(), png);
    let meta = s3
        .client()
        .head_object()
        .bucket(bucket())
        .key(&key)
        .send()
        .await
        .unwrap();
    assert_eq!(
        meta.content_type(),
        Some("image/png"),
        "the stored type is the signed one"
    );
    let other = SignedRequest {
        url: signed.url.replace("x.png", "other.png"),
        headers: signed.headers.clone(),
    };
    assert_ne!(
        curl_put(&other, &png, &scratch).0,
        "200",
        "the signature does not work for another key"
    );
    s3.delete(&key).await.unwrap();
    let _ = std::fs::remove_file(&scratch);
}

#[tokio::test]
#[ignore = "needs an S3 server, see tests/README.md"]
async fn a_multipart_upload_joins_its_parts_and_can_be_aborted() {
    let (s3, dir) = (s3().await, run("multi"));
    let scratch = std::env::temp_dir().join(format!("{dir}.bin"));
    let key = format!("{dir}/video.mp4.upload");
    let id = s3.create_multipart(&key, "video/mp4").await.unwrap();
    let parts = [bytes(5 * 1024 * 1024 + 1000, 4), bytes(777_777, 5)];
    let mut done = vec![];
    for (index, data) in parts.iter().enumerate() {
        let number = index as u32 + 1;
        let request = s3
            .sign_part(&key, &id, number, Duration::from_secs(300))
            .await
            .unwrap();
        let (status, etag) = curl_put(&request, data, &scratch);
        assert!(
            status == "200" && !etag.is_empty(),
            "part {number}: HTTP {status}, etag {etag:?}"
        );
        done.push(CompletedPart { number, etag });
    }
    s3.complete_multipart(&key, &id, &done).await.unwrap();
    assert_eq!(
        s3.get(&key).await.unwrap(),
        parts.concat(),
        "the object is the parts joined"
    );
    let e = s3
        .sign_part(&key, &id, 0, Duration::from_secs(60))
        .await
        .unwrap_err();
    assert_eq!(e.kind, "STORAGE_INVALID_PART");
    let abandoned = format!("{dir}/gone.upload");
    let id = s3.create_multipart(&abandoned, "video/mp4").await.unwrap();
    s3.abort_multipart(&abandoned, &id).await.unwrap();
    s3.abort_multipart(&abandoned, &id).await.unwrap();
    s3.delete(&key).await.unwrap();
    let _ = std::fs::remove_file(&scratch);
}

#[tokio::test]
#[ignore = "needs an S3 server, see tests/README.md"]
async fn a_wrong_secret_is_an_error_that_is_not_retried() {
    let wrong = S3Storage::new(S3Options::new(
        env("TEST_S3_ENDPOINT"),
        bucket(),
        env("TEST_S3_ACCESS_KEY"),
        "WRONG",
    ))
    .unwrap();
    let e = wrong.put("a.txt", vec![1], &none()).await.unwrap_err();
    assert_eq!((e.kind.as_str(), e.retryable), ("STORAGE_ERROR", false));
}

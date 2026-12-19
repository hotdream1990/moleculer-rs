//! `S3Storage` without a server.
use moleculer_rs_storage::{ObjectOptions, Storage};
use moleculer_rs_storage_s3::{S3Options, S3Storage};

#[test]
fn the_public_url_is_used_for_links() {
    let s3 = S3Storage::new(
        S3Options::new("http://127.0.0.1:1", "bucket", "key", "secret")
            .public_url("https://cdn.example.com/"),
    )
    .unwrap();
    assert_eq!(s3.url("a/b.png"), "https://cdn.example.com/a/b.png");
}

#[test]
fn a_bad_endpoint_or_bucket_is_refused_when_the_storage_is_made() {
    assert!(S3Storage::new(S3Options::new("ftp://x", "b", "k", "s")).is_err());
    assert!(S3Storage::new(S3Options::new("http://x", "", "k", "s")).is_err());
}

#[tokio::test]
async fn an_invalid_key_is_refused_before_any_call() {
    let s3 = S3Storage::new(S3Options::new(
        "http://127.0.0.1:1",
        "bucket",
        "key",
        "secret",
    ))
    .unwrap();
    let e = s3
        .put("../x", vec![], &ObjectOptions::default())
        .await
        .unwrap_err();
    assert_eq!((e.kind.as_str(), e.code), ("STORAGE_INVALID_KEY", 400));
}

#[tokio::test]
async fn an_unreachable_server_is_unavailable_and_can_be_retried() {
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = closed.local_addr().unwrap().port();
    drop(closed);
    let s3 = S3Storage::new(S3Options::new(
        format!("http://127.0.0.1:{port}"),
        "bucket",
        "key",
        "secret",
    ))
    .unwrap();
    let e = s3
        .put("a.txt", vec![1], &ObjectOptions::default())
        .await
        .unwrap_err();
    assert_eq!(
        (e.kind.as_str(), e.retryable),
        ("STORAGE_UNAVAILABLE", true)
    );
}

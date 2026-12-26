use std::{collections::BTreeMap, path::Path, time::Duration};

use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Credentials, Region, RequestChecksumCalculation},
    error::SdkError,
    presigning::PresigningConfig,
    primitives::ByteStream,
    types::{CompletedMultipartUpload, MetadataDirective},
};
use moleculer_rs_core::{Error, Result};
use moleculer_rs_storage::{
    ListOptions, ObjectHead, ObjectInfo, ObjectList, ObjectOptions, ObjectReader, SignedRequest,
    Storage, StorageFuture, check_key, encode_key, storage_error,
};

use crate::{error::map, options::S3Options};

/// A part of a multipart upload that the browser has sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedPart {
    /// Its number, from 1.
    pub number: u32,
    /// The `ETag` header of the answer to its upload.
    pub etag: String,
}

/// A bucket, as a [`Storage`].
#[derive(Clone)]
pub struct S3Storage {
    client: Client,
    bucket: String,
    base: String,
}

impl std::fmt::Debug for S3Storage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Storage")
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

impl S3Storage {
    /// Prepares the client; nothing connects until the first call. Fails with a 400 when an
    /// address or a name is empty or the endpoint is not an `http` or `https` address.
    pub fn new(options: S3Options) -> Result<Self> {
        let endpoint = address("endpoint", &options.endpoint)?;
        let base = match &options.public_url {
            Some(url) => address("public URL", url)?,
            None => format!("{endpoint}/{}", options.bucket),
        };
        for (what, value) in [
            ("bucket", &options.bucket),
            ("access key id", &options.access_key_id),
            ("secret access key", &options.secret_access_key),
        ] {
            not_empty(what, value)?;
        }
        let config = aws_sdk_s3::config::Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(options.region))
            .endpoint_url(endpoint)
            .credentials_provider(Credentials::new(
                options.access_key_id,
                options.secret_access_key,
                None,
                None,
                "moleculer-rs-storage-s3",
            ))
            .force_path_style(options.path_style)
            // Only when the call needs it, as R2 and other servers than AWS expect.
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .build();
        Ok(Self {
            client: Client::from_conf(config),
            bucket: options.bucket,
            base,
        })
    }

    /// The bucket `bucket` with a client of your own, for example one that gets its credentials
    /// from an IAM role or uses a session token. Region, endpoint, addressing and checksum
    /// settings are those of the client.
    ///
    /// [`url`](Storage::url) gives the AWS address of the bucket in the region of the client; for
    /// another server or a CDN, set [`public_url`](Self::public_url). Fails with a 400 when the
    /// bucket name is empty.
    pub fn from_client(client: Client, bucket: impl Into<String>) -> Result<Self> {
        let bucket = bucket.into();
        not_empty("bucket", &bucket)?;
        let host = match client.config().region() {
            Some(region) => format!("s3.{region}.amazonaws.com"),
            None => "s3.amazonaws.com".to_owned(),
        };
        // A dot in the name would not match the certificate of a `bucket.host` address.
        let base = if bucket.contains('.') {
            format!("https://{host}/{bucket}")
        } else {
            format!("https://{bucket}.{host}")
        };
        Ok(Self {
            client,
            bucket,
            base,
        })
    }

    /// The address the objects are served at, which [`url`](Storage::url) gives out. Fails with a
    /// 400 when it is not an `http` or `https` address.
    pub fn public_url(mut self, url: impl AsRef<str>) -> Result<Self> {
        self.base = address("public URL", url.as_ref())?;
        Ok(self)
    }

    /// The client, for what this crate does not wrap.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// The name of the bucket.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Opens a multipart upload of `key` and returns its id. Sign each part with
    /// [`sign_part`](Self::sign_part), then [`complete_multipart`](Self::complete_multipart), or
    /// [`abort_multipart`](Self::abort_multipart) when it is given up (parts that stay unfinished
    /// are billed).
    pub async fn create_multipart(&self, key: &str, content_type: &str) -> Result<String> {
        check_key(key)?;
        let created = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .content_type(content_type)
            .send()
            .await
            .map_err(|err| map(err, key))?;
        created
            .upload_id()
            .map(str::to_owned)
            .ok_or_else(|| storage_error("The server gave no id for the multipart upload"))
    }

    /// A request for the browser to upload part `part` (from 1) of a multipart upload within
    /// `ttl`. The answer to it has an `ETag` header to keep for
    /// [`complete_multipart`](Self::complete_multipart).
    pub async fn sign_part(
        &self,
        key: &str,
        upload_id: &str,
        part: u32,
        ttl: Duration,
    ) -> Result<SignedRequest> {
        check_key(key)?;
        let number = i32::try_from(part)
            .ok()
            .filter(|n| (1..=10_000).contains(n))
            .ok_or_else(|| {
                Error::new(
                    "A part number is from 1 to 10000",
                    400,
                    "STORAGE_INVALID_PART",
                )
            })?;
        let request = self
            .client
            .upload_part()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(upload_id)
            .part_number(number)
            .presigned(presigning(ttl)?)
            .await
            .map_err(|err| map(err, key))?;
        Ok(signed(&request))
    }

    /// Joins the parts into the object; `parts` can be in any order.
    pub async fn complete_multipart(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<()> {
        check_key(key)?;
        // The server wants them by number; parts sent side by side end in any order.
        let mut parts: Vec<&CompletedPart> = parts.iter().collect();
        parts.sort_by_key(|part| part.number);
        let parts = parts
            .into_iter()
            .map(|part| {
                let number = i32::try_from(part.number).map_err(|_| {
                    Error::new("A part number is too large", 400, "STORAGE_INVALID_PART")
                })?;
                Ok(aws_sdk_s3::types::CompletedPart::builder()
                    .part_number(number)
                    .e_tag(&part.etag)
                    .build())
            })
            .collect::<Result<Vec<_>>>()?;
        self.client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            )
            .send()
            .await
            .map(drop)
            .map_err(|err| map(err, key))
    }

    /// Gives up a multipart upload and drops the parts sent. An upload that is not there is not an
    /// error.
    pub async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        check_key(key)?;
        match self
            .client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(upload_id)
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(err) => match map(err, key) {
                err if err.kind == "STORAGE_NOT_FOUND" => Ok(()),
                err => Err(err),
            },
        }
    }
}

fn address(what: &str, value: &str) -> Result<String> {
    if value.starts_with("http://") || value.starts_with("https://") {
        Ok(value.trim_end_matches('/').to_owned())
    } else {
        Err(Error::new(
            format!("The {what} '{value}' is not an http or https address"),
            400,
            "STORAGE_CONFIG",
        ))
    }
}

fn not_empty(what: &str, value: &str) -> Result<()> {
    if value.is_empty() {
        return Err(Error::new(
            format!("The {what} is empty"),
            400,
            "STORAGE_CONFIG",
        ));
    }
    Ok(())
}

/// Removes a download that did not end. Only a plain file, never a device or a link.
struct Partial<'a>(Option<&'a Path>);

impl Drop for Partial<'_> {
    fn drop(&mut self) {
        if let Some(path) = self.0
            && std::fs::symlink_metadata(path).is_ok_and(|m| m.is_file())
        {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn presigning(ttl: Duration) -> Result<PresigningConfig> {
    PresigningConfig::expires_in(ttl).map_err(|err| {
        Error::new(
            format!("Not a valid lifetime: {err}"),
            400,
            "STORAGE_CONFIG",
        )
    })
}

fn signed(request: &aws_sdk_s3::presigning::PresignedRequest) -> SignedRequest {
    let headers: BTreeMap<String, String> = request
        .headers()
        .filter(|(name, _)| !name.eq_ignore_ascii_case("host"))
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
    SignedRequest {
        url: request.uri().to_owned(),
        headers,
    }
}

impl Storage for S3Storage {
    fn put<'a>(
        &'a self,
        key: &'a str,
        body: Vec<u8>,
        options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            check_key(key)?;
            self.client
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .set_content_type(options.content_type.clone())
                .set_content_disposition(options.content_disposition.clone())
                .set_cache_control(options.cache_control.clone())
                .body(ByteStream::from(body))
                .send()
                .await
                .map(drop)
                .map_err(|err| map(err, key))
        })
    }

    fn put_file<'a>(
        &'a self,
        key: &'a str,
        path: &'a Path,
        options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            check_key(key)?;
            let body = ByteStream::from_path(path)
                .await
                .map_err(|err| storage_error(format!("Cannot read '{}': {err}", path.display())))?;
            self.client
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .set_content_type(options.content_type.clone())
                .set_content_disposition(options.content_disposition.clone())
                .set_cache_control(options.cache_control.clone())
                .body(body)
                .send()
                .await
                .map(drop)
                .map_err(|err| map(err, key))
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> StorageFuture<'a, Vec<u8>> {
        Box::pin(async move {
            check_key(key)?;
            let object = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
                .map_err(|err| map(err, key))?;
            let bytes = object.body.collect().await.map_err(|err| {
                moleculer_rs_storage::unavailable(format!("Cannot read '{key}': {err}"))
            })?;
            Ok(bytes.to_vec())
        })
    }

    fn download_to<'a>(&'a self, key: &'a str, dest: &'a Path) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            check_key(key)?;
            let object = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
                .map_err(|err| map(err, key))?;
            let io = |err: std::io::Error| {
                storage_error(format!("Cannot write '{}': {err}", dest.display()))
            };
            let mut file = tokio::fs::File::create(dest).await.map_err(io)?;
            let mut partial = Partial(Some(dest));
            let mut body = object.body.into_async_read();
            tokio::io::copy(&mut body, &mut file).await.map_err(|err| {
                moleculer_rs_storage::unavailable(format!("Cannot download '{key}': {err}"))
            })?;
            partial.0 = None;
            Ok(())
        })
    }

    fn head<'a>(&'a self, key: &'a str, bytes: usize) -> StorageFuture<'a, Option<ObjectHead>> {
        Box::pin(async move {
            check_key(key)?;
            let head = match self
                .client
                .head_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
            {
                Ok(head) => head,
                Err(err) => {
                    return match map(err, key) {
                        err if err.kind == "STORAGE_NOT_FOUND" => Ok(None),
                        err => Err(err),
                    };
                }
            };
            let size = u64::try_from(head.content_length().unwrap_or(0)).unwrap_or(0);
            let start = if size == 0 || bytes == 0 {
                Vec::new()
            } else {
                self.get_range(key, 0, bytes as u64).await?
            };
            Ok(Some(ObjectHead::new(size, start)))
        })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        length: u64,
    ) -> StorageFuture<'a, Vec<u8>> {
        Box::pin(async move {
            check_key(key)?;
            if length == 0 {
                // A range cannot be empty; a missing object is still an error.
                self.client
                    .head_object()
                    .bucket(&self.bucket)
                    .key(key)
                    .send()
                    .await
                    .map_err(|err| map(err, key))?;
                return Ok(Vec::new());
            }
            let last = offset.saturating_add(length - 1);
            let object = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .range(format!("bytes={offset}-{last}"))
                .send()
                .await;
            let object = match object {
                Ok(object) => object,
                // The range starts at or past the end of the object.
                Err(SdkError::ServiceError(e)) if e.raw().status().as_u16() == 416 => {
                    return Ok(Vec::new());
                }
                Err(err) => return Err(map(err, key)),
            };
            let bytes = object.body.collect().await.map_err(|err| {
                moleculer_rs_storage::unavailable(format!("Cannot read '{key}': {err}"))
            })?;
            Ok(bytes.to_vec())
        })
    }

    fn get_reader<'a>(&'a self, key: &'a str) -> StorageFuture<'a, ObjectReader> {
        Box::pin(async move {
            check_key(key)?;
            let object = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
                .map_err(|err| map(err, key))?;
            Ok(Box::pin(object.body.into_async_read()) as ObjectReader)
        })
    }

    fn list<'a>(
        &'a self,
        prefix: &'a str,
        options: &'a ListOptions,
    ) -> StorageFuture<'a, ObjectList> {
        Box::pin(async move {
            let page = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix)
                // At most 1000, so it fits.
                .max_keys(options.page_size() as i32)
                .set_continuation_token(options.cursor.clone())
                .send()
                .await
                .map_err(|err| map(err, prefix))?;
            let objects = page
                .contents()
                .iter()
                .filter_map(|object| {
                    let size = u64::try_from(object.size().unwrap_or(0)).unwrap_or(0);
                    object.key().map(|key| ObjectInfo::new(key, size))
                })
                .collect();
            let next = page
                .next_continuation_token()
                .filter(|_| page.is_truncated() == Some(true))
                .map(str::to_owned);
            Ok(ObjectList::new(objects, next))
        })
    }

    fn sign_get<'a>(&'a self, key: &'a str, ttl: Duration) -> StorageFuture<'a, String> {
        Box::pin(async move {
            check_key(key)?;
            let request = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .presigned(presigning(ttl)?)
                .await
                .map_err(|err| map(err, key))?;
            Ok(request.uri().to_owned())
        })
    }

    fn copy<'a>(
        &'a self,
        from: &'a str,
        to: &'a str,
        options: &'a ObjectOptions,
    ) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            check_key(from)?;
            check_key(to)?;
            let replace = options != &ObjectOptions::default();
            let mut copy = self
                .client
                .copy_object()
                .bucket(&self.bucket)
                .key(to)
                .copy_source(format!("{}/{}", self.bucket, encode_key(from)));
            if replace {
                copy = copy
                    .metadata_directive(MetadataDirective::Replace)
                    .set_content_type(options.content_type.clone())
                    .set_content_disposition(options.content_disposition.clone())
                    .set_cache_control(options.cache_control.clone());
            }
            copy.send().await.map(drop).map_err(|err| map(err, from))
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StorageFuture<'a, ()> {
        Box::pin(async move {
            check_key(key)?;
            self.client
                .delete_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
                .map(drop)
                .map_err(|err| map(err, key))
        })
    }

    fn url(&self, key: &str) -> String {
        format!("{}/{}", self.base, encode_key(key))
    }

    fn sign_put<'a>(
        &'a self,
        key: &'a str,
        content_type: &'a str,
        ttl: Duration,
    ) -> StorageFuture<'a, Option<SignedRequest>> {
        Box::pin(async move {
            check_key(key)?;
            let request = self
                .client
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .content_type(content_type)
                .presigned(presigning(ttl)?)
                .await
                .map_err(|err| map(err, key))?;
            Ok(Some(signed(&request)))
        })
    }
}

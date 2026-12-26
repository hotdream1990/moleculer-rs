use std::fmt;

/// Where the bucket is and how to get in. Its `Debug` leaves the secret key out.
#[derive(Clone)]
pub struct S3Options {
    pub(crate) endpoint: String,
    pub(crate) bucket: String,
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
    pub(crate) region: String,
    pub(crate) public_url: Option<String>,
    pub(crate) path_style: bool,
}

impl fmt::Debug for S3Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Options")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"***")
            .field("region", &self.region)
            .field("public_url", &self.public_url)
            .field("path_style", &self.path_style)
            .finish()
    }
}

impl S3Options {
    /// The bucket `bucket` at `endpoint` (for R2, `https://<account>.r2.cloudflarestorage.com`),
    /// with an access key. Region `us-east-1`, path-style addresses.
    pub fn new(
        endpoint: impl Into<String>,
        bucket: impl Into<String>,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            bucket: bucket.into(),
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            region: "us-east-1".into(),
            public_url: None,
            path_style: true,
        }
    }

    /// The region; R2 wants `auto`.
    #[must_use]
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.region = region.into();
        self
    }

    /// The address the objects are served at, which [`url`](moleculer_rs_storage::Storage::url)
    /// gives out; without it, the endpoint and the bucket.
    #[must_use]
    pub fn public_url(mut self, url: impl Into<String>) -> Self {
        self.public_url = Some(url.into());
        self
    }

    /// Addresses like `endpoint/bucket/key` (default) or `bucket.endpoint/key`.
    #[must_use]
    pub fn path_style(mut self, path_style: bool) -> Self {
        self.path_style = path_style;
        self
    }
}

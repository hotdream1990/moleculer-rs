# moleculer-rs-storage-s3

S3 and Cloudflare R2 storage for moleculer-rs: the Storage trait over a bucket, signed uploads, multipart uploads.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

`put_file`, `copy` and `rename` are single requests, limited to 5 GB by S3. Upload a larger object with a multipart upload to the key it is to keep.

With an IAM role, a session token or the rest of the AWS credential chain, build the client yourself (add `aws-config` to your dependencies):

```rust,ignore
use moleculer_rs_storage_s3::{S3Storage, aws_sdk_s3};

let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
let s3 = S3Storage::from_client(aws_sdk_s3::Client::new(&config), "files")?
    .public_url("https://files.example.com")?; // optional
```

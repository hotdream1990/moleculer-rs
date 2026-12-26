# moleculer-rs-storage-s3

S3 and Cloudflare R2 storage for moleculer-rs: the Storage trait over a bucket, signed uploads, multipart uploads.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

`put_file`, `copy` and `rename` are single requests, limited to 5 GB by S3. Upload a larger object with a multipart upload to the key it is to keep.

# Tests

`offline.rs` runs with `cargo test -p moleculer-rs-storage-s3`. The tests in `s3.rs` need an S3
server (and `curl`, which sends the signed uploads the way a browser does) and are ignored by
default. They were run against SeaweedFS; another S3 server should do.

Start SeaweedFS with one identity:

```bash
printf '{"identities":[{"name":"test","credentials":[{"accessKey":"testaccess","secretKey":"testsecret"}],"actions":["Admin","Read","Write","List","Tagging"]}]}' > /tmp/mrs-s3.json
```

```bash
docker run -d --rm --name mrs-test-s3 -p 127.0.0.1:8333:8333 -v /tmp/mrs-s3.json:/etc/s3.json:ro chrislusf/seaweedfs server -s3 -s3.config=/etc/s3.json -dir=/data
```

Run the ignored tests; the bucket (`TEST_S3_BUCKET`, default `mrs-test`) is created if it is missing:

```bash
TEST_S3_ENDPOINT=http://127.0.0.1:8333 TEST_S3_ACCESS_KEY=testaccess TEST_S3_SECRET_KEY=testsecret cargo test -p moleculer-rs-storage-s3 -- --ignored
```

```bash
docker rm -f mrs-test-s3
```

The objects the tests write have keys that start with `test-`.

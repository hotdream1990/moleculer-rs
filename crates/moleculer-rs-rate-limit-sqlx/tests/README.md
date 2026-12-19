# Tests

The tests in `postgres.rs` and `ensure_table.rs` need a Postgres and are ignored by default.

Start a throwaway database, point `TEST_DATABASE_URL` at it and run the ignored tests:

```bash
docker run -d --rm --name mrs-test-pg -p 127.0.0.1:55432:5432 -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=app postgres:16-alpine
```

```bash
TEST_DATABASE_URL=postgres://postgres:pw@127.0.0.1:55432/app cargo test -p moleculer-rs-rate-limit-sqlx -- --ignored
```

```bash
docker rm -f mrs-test-pg
```

`ensure_table.rs` drops and creates the table `rate_limit_buckets`: use a database where that is fine, and not one with data you care about.

# Tests

`offline.rs` runs with `cargo test -p moleculer-rs-sqlx`. The tests in `postgres.rs` need a
Postgres and are ignored by default.

Start a throwaway database, point `TEST_DATABASE_URL` at it and run the ignored tests:

```bash
docker run -d --rm --name mrs-test-pg -p 127.0.0.1:55432:5432 -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=app postgres:16-alpine
```

```bash
TEST_DATABASE_URL=postgres://postgres:pw@127.0.0.1:55432/app cargo test -p moleculer-rs-sqlx -- --ignored
```

```bash
docker rm -f mrs-test-pg
```

The tests create their own tables (named `t_*`, or the table of the crate) and drop the ones they
made themselves, so use a database you can write to, not one with data you care about.

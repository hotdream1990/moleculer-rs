//! `Pg` against a real Postgres. Every test is ignored until `TEST_DATABASE_URL` points at a
//! database you can write to; see `tests/README.md`.
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use moleculer_rs_core::{Error, Service, ServiceBroker};
use moleculer_rs_sqlx::{
    DbResultExt, Pg, PgOptions, Pool, db_error,
    sqlx::{self, PgPool},
};

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md")
}

/// A table of the test's own, so tests can run side by side.
async fn table(pg: &Pg, name: &str, columns: &str) {
    let pool = pg.pool().unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {name}")))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {name} ({columns})"
    )))
    .execute(&pool)
    .await
    .unwrap();
}

async fn count(pool: &Pool, table: &str, filter: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {table} WHERE {filter}"
    )))
    .fetch_one(pool)
    .await
    .unwrap()
}

fn hook(
    counter: &Arc<AtomicUsize>,
    by: usize,
) -> impl std::future::Future<Output = Result<(), String>> + Send + 'static {
    let counter = counter.clone();
    async move {
        counter.fetch_add(by, SeqCst);
        Ok(())
    }
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_commit_runs_the_hooks_in_order_and_a_failing_hook_does_not_stop_the_rest() {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    table(
        &pg,
        "t_sqlx_commit",
        "id serial PRIMARY KEY, name text NOT NULL UNIQUE",
    )
    .await;
    let ran = Arc::new(AtomicUsize::new(0));
    let mut tx = pg.begin().await.unwrap();
    sqlx::query("INSERT INTO t_sqlx_commit (name) VALUES ('one')")
        .execute(&mut *tx)
        .await
        .map_db()
        .unwrap();
    tx.after_commit(hook(&ran, 1));
    tx.after_commit(hook(&ran, 2));
    tx.after_commit(async { Err::<(), _>("this hook fails") });
    tx.after_commit(hook(&ran, 4));
    assert_eq!(ran.load(SeqCst), 0, "no hook runs before the commit");
    tx.commit().await.unwrap();
    assert_eq!(ran.load(SeqCst), 7);
    assert_eq!(count(&pg.pool().unwrap(), "t_sqlx_commit", "true").await, 1);
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_dropped_or_rolled_back_transaction_stores_nothing_and_forgets_its_hooks() {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    table(&pg, "t_sqlx_rollback", "name text NOT NULL").await;
    let ran = Arc::new(AtomicUsize::new(0));
    let mut tx = pg.begin().await.unwrap();
    sqlx::query("INSERT INTO t_sqlx_rollback VALUES ('dropped')")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.after_commit(hook(&ran, 1));
    drop(tx);
    let mut tx = pg.begin().await.unwrap();
    sqlx::query("INSERT INTO t_sqlx_rollback VALUES ('rolled back')")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.after_commit(hook(&ran, 1));
    tx.rollback().await.unwrap();
    assert_eq!(
        count(&pg.pool().unwrap(), "t_sqlx_rollback", "true").await,
        0
    );
    assert_eq!(ran.load(SeqCst), 0);
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn transaction_commits_on_ok_and_rolls_back_on_err_with_the_error_of_the_work() {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    table(
        &pg,
        "t_sqlx_work",
        "id serial PRIMARY KEY, name text NOT NULL",
    )
    .await;
    let ran = Arc::new(AtomicUsize::new(0));
    let failed: Result<(), _> = pg
        .transaction(|tx| {
            Box::pin(async move {
                sqlx::query("INSERT INTO t_sqlx_work (name) VALUES ('lost')")
                    .execute(&mut **tx)
                    .await
                    .map_db()?;
                Err(Error::client("no", "NOPE"))
            })
        })
        .await;
    assert!(matches!(&failed, Err(e) if e.kind == "NOPE"));
    assert_eq!(count(&pg.pool().unwrap(), "t_sqlx_work", "true").await, 0);
    let after = ran.clone();
    let id: i32 = pg
        .transaction(|tx| {
            Box::pin(async move {
                let id = sqlx::query_scalar(
                    "INSERT INTO t_sqlx_work (name) VALUES ('kept') RETURNING id",
                )
                .fetch_one(&mut **tx)
                .await
                .map_db()?;
                tx.after_commit(hook(&after, 10));
                Ok(id)
            })
        })
        .await
        .unwrap();
    assert!(id > 0);
    assert_eq!(
        count(&pg.pool().unwrap(), "t_sqlx_work", "name = 'kept'").await,
        1
    );
    assert_eq!(ran.load(SeqCst), 10);
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn committing_an_aborted_transaction_fails_and_runs_no_hook() {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let mut tx = pg.begin().await.unwrap();
    tx.after_commit(hook(&ran, 1));
    let error = sqlx::query("SELECT 1/0")
        .execute(&mut *tx)
        .await
        .map_err(db_error)
        .unwrap_err();
    assert_eq!((error.code, error.kind.as_str()), (400, "INVALID_VALUE"));
    assert!(
        tx.commit().await.is_err(),
        "Postgres turns a COMMIT of an aborted transaction into a ROLLBACK"
    );
    assert_eq!(ran.load(SeqCst), 0);
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn real_errors_map_to_stable_types_and_hide_the_database_text() {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    table(&pg, "t_sqlx_errors", "id serial PRIMARY KEY, name text NOT NULL, level int CONSTRAINT t_sqlx_errors_name_key UNIQUE").await;
    let pool = pg.pool().unwrap();
    sqlx::query("INSERT INTO t_sqlx_errors (name, level) VALUES ('a', 1)")
        .execute(&pool)
        .await
        .unwrap();
    let e = sqlx::query("INSERT INTO t_sqlx_errors (name, level) VALUES ('b', 1)")
        .execute(&pool)
        .await
        .map_db()
        .unwrap_err();
    assert_eq!((e.code, e.kind.as_str()), (409, "UNIQUE_VIOLATION"));
    assert!(
        !format!("{e:?}").contains("t_sqlx_errors"),
        "the constraint name was sent: {e:?}"
    );
    let e = sqlx::query_scalar::<_, i32>("SELECT id FROM t_sqlx_errors WHERE name = 'none'")
        .fetch_one(&pool)
        .await
        .map_db()
        .unwrap_err();
    assert_eq!((e.code, e.kind.as_str()), (404, "NOT_FOUND"));
    let e = sqlx::query("INSERT INTO t_sqlx_errors (name) VALUES (NULL)")
        .execute(&pool)
        .await
        .map_db()
        .unwrap_err();
    assert_eq!((e.code, e.kind.as_str()), (400, "CONSTRAINT_VIOLATION"));
    let e = sqlx::query("SELECT 'abc'::uuid")
        .execute(&pool)
        .await
        .map_db()
        .unwrap_err();
    assert_eq!((e.code, e.kind.as_str()), (400, "INVALID_VALUE"));
    let e = sqlx::query("SELEKT 1")
        .execute(&pool)
        .await
        .map_db()
        .unwrap_err();
    assert_eq!((e.code, e.kind.as_str()), (500, "DB_ERROR"));
    assert!(!e.message.contains("SELEKT"));
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_filter_built_for_a_real_table_selects_the_matching_rows() {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    table(
        &pg,
        "t_sqlx_filter",
        "name text NOT NULL, level int, tags bigint[] DEFAULT '{}'",
    )
    .await;
    let pool = pg.pool().unwrap();
    sqlx::query("INSERT INTO t_sqlx_filter (name, level, tags) VALUES ('t-a', 1, '{1}'), ('t-b', 2, '{2,3}'), ('u-c', 2, '{}')")
        .execute(&pool)
        .await
        .unwrap();
    let (name, level, tags): (Option<String>, Option<i32>, Option<Vec<i64>>) =
        (Some("t-%".into()), Some(2), None);
    let mut filter = moleculer_rs_sqlx::Filter::new();
    filter.and_raw("true");
    filter.and_opt("(name LIKE {} OR name LIKE {})", name);
    filter.and_opt("level = {}", level);
    filter.and_opt("tags && {}", tags);
    let limit = filter.bind(10_i64).to_string();
    let (sql, args) = filter
        .build(
            "SELECT name FROM t_sqlx_filter",
            &format!(" ORDER BY name LIMIT {limit}"),
        )
        .unwrap();
    let rows: Vec<(String,)> = sqlx::query_as_with(sqlx::AssertSqlSafe(sql), args)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows, vec![("t-b".to_string(),)]);
    let (sql, args) = moleculer_rs_sqlx::Filter::new()
        .build("SELECT name FROM t_sqlx_filter", "")
        .unwrap();
    assert_eq!(
        sqlx::query_as_with::<_, (String,), _>(sqlx::AssertSqlSafe(sql), args)
            .fetch_all(&pool)
            .await
            .unwrap()
            .len(),
        3
    );
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn services_share_one_pool_and_the_last_stop_closes_it() {
    let name = format!("mrs-test-{}", std::process::id());
    let pg = Pg::new(PgOptions {
        application_name: Some(name.clone()),
        ..PgOptions::new(url())
    });
    let mut builder = ServiceBroker::builder().node_id("sqlx-pool");
    for i in 0..8 {
        builder = builder.service(Service::new(format!("s{i}")).mixin(pg.service()));
    }
    let broker = builder.build();
    assert!(pg.pool().is_err(), "no pool before the broker starts");
    broker.start().await.unwrap();
    pg.ping().await.unwrap();
    let connections: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE application_name = $1")
            .bind(&name)
            .fetch_one(&pg.pool().unwrap())
            .await
            .unwrap();
    assert!(
        connections <= 2,
        "eight services opened {connections} connections"
    );
    broker.stop().await.unwrap();
    assert!(
        pg.pool().is_err(),
        "the pool is closed after the last service stopped"
    );
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_failed_start_and_a_stop_without_start_do_not_leave_the_pool_in_a_wrong_state() {
    let pg = Pg::new(PgOptions::new(url()));
    let failing =
        Service::new("$fails").on_started(|_| async { Err(Error::server("fails first")) });
    let broken = ServiceBroker::builder()
        .node_id("sqlx-fail")
        .service(Service::new("h").mixin(pg.service()).mixin(failing))
        .build();
    assert!(broken.start().await.is_err());
    let _ = broken.stop().await;
    let good = ServiceBroker::builder()
        .node_id("sqlx-good")
        .service(Service::new("ok").mixin(pg.service()))
        .build();
    good.start().await.unwrap();
    assert!(pg.pool().is_ok());
    good.stop().await.unwrap();
    assert!(
        pg.pool().is_err(),
        "the last stop closes the pool even after a stop without a start"
    );
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn an_unknown_database_fails_at_once() {
    let real = url();
    let (base, rest) = real
        .split_once('?')
        .map_or((real.as_str(), ""), |(b, r)| (b, r));
    let missing = format!(
        "{}/mrs_no_such_database{}{rest}",
        base.rsplit_once('/').unwrap().0,
        if rest.is_empty() { "" } else { "?" }
    );
    let started = Instant::now();
    assert!(Pg::new(PgOptions::new(missing)).connect().await.is_err());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "retried for {:?}",
        started.elapsed()
    );
}

/// What a connection the server closed does to the next query, with and without the ping.
async fn after_the_server_closed_the_idle_connection(test_before_acquire: bool) -> (bool, bool) {
    let pg = Pg::new(PgOptions {
        max_connections: 1,
        test_before_acquire,
        // Every idle connection is pinged, however short it was idle.
        test_after_idle: None,
        ..PgOptions::new(url())
    });
    pg.connect().await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&pg.pool().unwrap())
        .await
        .unwrap();
    let admin = PgPool::connect(&url()).await.unwrap();
    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .execute(&admin)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let first = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&pg.pool().unwrap())
        .await;
    let second = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&pg.pool().unwrap())
        .await;
    pg.close().await;
    (first.is_ok(), second.is_ok())
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn test_before_acquire_replaces_a_dead_connection_without_an_error() {
    assert_eq!(
        after_the_server_closed_the_idle_connection(true).await,
        (true, true)
    );
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn without_test_before_acquire_a_dead_connection_fails_one_query() {
    assert_eq!(
        after_the_server_closed_the_idle_connection(false).await,
        (false, true)
    );
}

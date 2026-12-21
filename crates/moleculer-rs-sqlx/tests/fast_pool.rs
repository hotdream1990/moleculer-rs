//! The pool that does not ping on release (`Pg::pool`), against a real Postgres.
//! Every test is ignored until `TEST_DATABASE_URL` is set; see `tests/README.md`.
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::TryStreamExt;
use moleculer_rs_sqlx::{
    Pg, PgOptions, Pool,
    sqlx::{self, Executor, PgPool, Row, postgres::PgConnectOptions},
};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{sleep, timeout},
};

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md")
}

async fn open(options: PgOptions) -> (Pg, Pool) {
    let pg = Pg::new(options);
    pg.connect().await.unwrap();
    let fast = pg.pool().unwrap();
    (pg, fast)
}

async fn one() -> (Pg, Pool) {
    open(PgOptions {
        max_connections: 1,
        ..PgOptions::new(url())
    })
    .await
}

async fn scalar(fast: &Pool, sql: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT x::int8 FROM ({sql}) q(x)"
    )))
    .fetch_one(fast)
    .await
    .unwrap()
}

/// Waits until the pool has `n` idle connections: a connection that was not clean is checked in
/// a task of its own before it comes back.
async fn idle_is(fast: &Pool, n: usize) {
    for _ in 0..300 {
        if fast.num_idle() == n {
            return;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("{} idle connections, not {n}", fast.num_idle());
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn queries_run_through_the_pool_as_they_do_through_the_pool_of_sqlx() {
    let (pg, fast) = open(PgOptions::new(url())).await;
    assert_eq!(scalar(&fast, "SELECT 41 + 1").await, 42);
    let rows = sqlx::query("SELECT g, g::text AS t FROM generate_series(1, 3) g")
        .fetch_all(&fast)
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2].get::<String, _>("t"), "3");
    let (a, b): (i32, String) = sqlx::query_as("SELECT $1::int, $2::text")
        .bind(7)
        .bind("x")
        .fetch_one(&fast)
        .await
        .unwrap();
    assert_eq!((a, b.as_str()), (7, "x"));
    assert!(
        sqlx::query("SELECT 1 WHERE false")
            .fetch_optional(&fast)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        sqlx::query("SELECT 1 WHERE false").fetch_one(&fast).await,
        Err(sqlx::Error::RowNotFound)
    ));
    let done = sqlx::query("SELECT 1").execute(&fast).await.unwrap();
    assert_eq!(done.rows_affected(), 1);
    // A server error reaches the caller as it is, and the pool keeps working.
    let err = sqlx::query("SELECT 1/0")
        .fetch_one(&fast)
        .await
        .unwrap_err();
    assert!(
        err.as_database_error()
            .is_some_and(|e| e.code().as_deref() == Some("22012"))
    );
    assert_eq!(scalar(&fast, "SELECT 1").await, 1);
    // A stream reads the rows one by one.
    let rows = (&fast)
        .fetch("SELECT g FROM generate_series(1, 1000) g")
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(rows.len(), 1000);
    // The statement is prepared and described through the pool too.
    let described = (&fast)
        .describe(sqlx::SqlSafeStr::into_sql_str("SELECT $1::int AS x"))
        .await
        .unwrap();
    assert_eq!(described.columns().len(), 1);
    pg.close().await;
    assert_eq!(fast.size(), 0);
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_query_that_ended_normally_goes_back_at_once_and_is_not_pinged() {
    let (pg, fast) = one().await;
    assert_eq!(scalar(&fast, "SELECT 1").await, 1);
    // Back in the same moment, no task and no round trip in between; sqlx's pool needs a task.
    assert_eq!(fast.num_idle(), 1);
    for _ in 0..50 {
        assert_eq!(scalar(&fast, "SELECT 1").await, 1);
        assert_eq!(fast.num_idle(), 1);
    }
    assert_eq!(fast.size(), 1);
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_stream_dropped_before_its_end_leaves_a_connection_that_serves_the_next_query() {
    let (pg, fast) = one().await;
    // `fetch_one` of several rows: sqlx 0.9 reads the whole answer (it has to see the error of a
    // deferred constraint), so it is no different from a query that ends normally.
    let first: i64 = sqlx::query_scalar("SELECT g::int8 FROM generate_series(1, 5) g")
        .fetch_one(&fast)
        .await
        .unwrap();
    assert_eq!(first, 1);
    assert_eq!(scalar(&fast, "SELECT 42").await, 42);
    // A stream dropped after ten of a hundred thousand rows.
    {
        let mut rows = (&fast).fetch("SELECT g FROM generate_series(1, 100000) g");
        for _ in 0..10 {
            rows.try_next().await.unwrap().unwrap();
        }
    }
    assert_eq!(scalar(&fast, "SELECT 7").await, 7);
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_query_dropped_half_way_leaves_a_connection_that_works() {
    let (pg, fast) = one().await;
    // The timeout drops the future while the server is still sleeping.
    let cut = timeout(
        Duration::from_millis(150),
        sqlx::query("SELECT pg_sleep(1.5)").execute(&fast),
    )
    .await;
    assert!(cut.is_err(), "the query ended in time");
    // The connection is not idle: it is checked in a task of its own, not handed out as it is.
    assert_eq!(fast.num_idle(), 0);
    // The next query waits for that check and then gets the right answer, on a sound connection.
    assert_eq!(scalar(&fast, "SELECT 5").await, 5);
    assert_eq!(fast.size(), 1);
    // Cancelled while the answer is being read: many small answers, cut after a few.
    for _ in 0..20 {
        let _ = timeout(
            Duration::from_micros(300),
            sqlx::query("SELECT g FROM generate_series(1, 50000) g").fetch_all(&fast),
        )
        .await;
        assert_eq!(scalar(&fast, "SELECT 9").await, 9);
    }
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn an_error_sends_the_connection_for_a_check_and_it_comes_back() {
    let (pg, fast) = one().await;
    assert!(sqlx::query("SELECT 1/0").execute(&fast).await.is_err());
    idle_is(&fast, 1).await;
    assert_eq!(scalar(&fast, "SELECT 3").await, 3);
    assert_eq!(fast.size(), 1);
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn transactions_commit_roll_back_and_leave_the_connection_free_of_them() {
    let (pg, fast) = one().await;
    let admin = PgPool::connect(&url()).await.unwrap();
    (&admin)
        .execute("DROP TABLE IF EXISTS t_fast_tx; CREATE TABLE t_fast_tx (n int)")
        .await
        .unwrap();
    let count = |fast: Pool| async move { scalar(&fast, "SELECT count(*) FROM t_fast_tx").await };

    let mut tx = pg.begin().await.unwrap();
    sqlx::query("INSERT INTO t_fast_tx VALUES (1)")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(count(fast.clone()).await, 1);
    assert_eq!(fast.num_idle(), 1, "a committed transaction needs no check");

    let mut tx = pg.begin().await.unwrap();
    sqlx::query("INSERT INTO t_fast_tx VALUES (2)")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(count(fast.clone()).await, 1);

    // Dropped with no commit and no rollback: the connection rolls back before it is used again.
    {
        let mut tx = pg.begin().await.unwrap();
        sqlx::query("INSERT INTO t_fast_tx VALUES (3)")
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    assert_eq!(count(fast.clone()).await, 1);
    // And it is not still in the transaction: a write now is its own, and a second pool sees it.
    sqlx::query("INSERT INTO t_fast_tx VALUES (4)")
        .execute(&fast)
        .await
        .unwrap();
    assert_eq!(scalar_on(&admin, "SELECT count(*) FROM t_fast_tx").await, 2);

    // `transaction` commits on Ok and rolls back on Err.
    let out: Result<i32, _> = pg
        .transaction(|tx| {
            Box::pin(async move {
                sqlx::query("INSERT INTO t_fast_tx VALUES (5)")
                    .execute(&mut **tx)
                    .await
                    .unwrap();
                Ok(5)
            })
        })
        .await;
    assert_eq!(out.unwrap(), 5);
    let failed: Result<i32, _> = pg
        .transaction(|tx| {
            Box::pin(async move {
                sqlx::query("INSERT INTO t_fast_tx VALUES (6)")
                    .execute(&mut **tx)
                    .await
                    .unwrap();
                Err(moleculer_rs_core::Error::new("no", 400, "NO"))
            })
        })
        .await;
    assert!(failed.is_err());
    assert_eq!(scalar_on(&admin, "SELECT count(*) FROM t_fast_tx").await, 3);

    // An earlier statement failed and its error was handled: the commit fails, nothing is stored.
    let mut tx = pg.begin().await.unwrap();
    let _ = sqlx::query("SELECT 1/0").execute(&mut *tx).await;
    assert!(tx.commit().await.is_err());
    assert_eq!(scalar(&fast, "SELECT 11").await, 11);

    sqlx::query("DROP TABLE t_fast_tx")
        .execute(&admin)
        .await
        .unwrap();
    pg.close().await;
}

async fn scalar_on(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT x::int8 FROM ({sql}) q(x)"
    )))
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_connection_the_server_closed_is_replaced_after_the_threshold_and_costs_one_query_before()
{
    let admin = PgPool::connect(&url()).await.unwrap();
    for (threshold, wait, expect_first_ok) in [
        (
            Some(Duration::from_millis(300)),
            Duration::from_millis(700),
            true,
        ),
        (None, Duration::from_millis(50), true),
        (
            Some(Duration::from_secs(30)),
            Duration::from_millis(50),
            false,
        ),
    ] {
        let name = format!("fast-kill-{}", threshold.map_or(0, |t| t.as_millis()));
        let (pg, fast) = open(PgOptions {
            max_connections: 1,
            test_after_idle: threshold,
            application_name: Some(name.clone()),
            ..PgOptions::new(url())
        })
        .await;
        assert_eq!(scalar(&fast, "SELECT 1").await, 1);
        sqlx::query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
        )
        .bind(&name)
        .execute(&admin)
        .await
        .unwrap();
        sleep(wait).await;
        let first = sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&fast)
            .await;
        assert_eq!(first.is_ok(), expect_first_ok, "threshold {threshold:?}");
        // Whatever the first did, the next one works: a dead connection is thrown away.
        for _ in 0..3 {
            if sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(&fast)
                .await
                .is_ok()
            {
                break;
            }
        }
        assert_eq!(
            scalar(&fast, "SELECT 1").await,
            1,
            "threshold {threshold:?}"
        );
        pg.close().await;
    }
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn the_pool_has_at_most_max_connections_and_a_waiter_times_out() {
    let (pg, fast) = open(PgOptions {
        max_connections: 2,
        acquire_timeout: Duration::from_millis(250),
        ..PgOptions::new(url())
    })
    .await;
    let slow = |f: Pool| async move { sqlx::query("SELECT pg_sleep(0.6)").execute(&f).await };
    let (a, b) = (
        tokio::spawn(slow(fast.clone())),
        tokio::spawn(slow(fast.clone())),
    );
    sleep(Duration::from_millis(100)).await;
    let third = sqlx::query("SELECT 1").execute(&fast).await;
    assert!(matches!(third, Err(sqlx::Error::PoolTimedOut)), "{third:?}");
    a.await.unwrap().unwrap();
    b.await.unwrap().unwrap();
    assert!(fast.size() <= 2);
    // Free again.
    assert_eq!(scalar(&fast, "SELECT 1").await, 1);
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn idle_connections_are_closed_after_idle_timeout_down_to_min_connections() {
    let (pg, fast) = open(PgOptions {
        max_connections: 4,
        min_connections: 1,
        idle_timeout: Duration::from_millis(300),
        ..PgOptions::new(url())
    })
    .await;
    let queries = (0..4).map(|_| {
        let f = fast.clone();
        tokio::spawn(async move { sqlx::query("SELECT pg_sleep(0.2)").execute(&f).await })
    });
    for q in queries.collect::<Vec<_>>() {
        q.await.unwrap().unwrap();
    }
    assert_eq!(fast.size(), 4);
    for _ in 0..40 {
        if fast.size() == 1 {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(fast.size(), 1, "idle connections stayed open");
    pg.close().await;
    assert_eq!(fast.size(), 0);
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn acquire_gives_a_connection_for_several_statements_and_it_is_checked_when_dropped() {
    let (pg, fast) = one().await;
    {
        let mut conn = fast.acquire().await.unwrap();
        for i in 0..3_i64 {
            let n: i64 = sqlx::query_scalar("SELECT $1::int8")
                .bind(i)
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            assert_eq!(n, i);
        }
    }
    idle_is(&fast, 1).await;
    let conn = pg.acquire().await.unwrap();
    assert_eq!(fast.num_idle(), 0);
    drop(conn);
    idle_is(&fast, 1).await;
    pg.close().await;
}

/// A TCP forwarder to the database that can be stopped and started again on the same port.
struct Proxy {
    addr: SocketAddr,
    target: String,
    task: Option<JoinHandle<()>>,
    links: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl Proxy {
    async fn start(listen: &str, target: &str) -> Self {
        let listener = TcpListener::bind(listen).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let to = target.to_owned();
        let links = Arc::new(Mutex::new(Vec::new()));
        let kept = links.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut client, _)) = listener.accept().await else {
                    break;
                };
                let to = to.clone();
                let link = tokio::spawn(async move {
                    if let Ok(mut server) = TcpStream::connect(&to).await {
                        let _ = copy_bidirectional(&mut client, &mut server).await;
                    }
                });
                let mut links = kept.lock().unwrap();
                links.retain(|l: &JoinHandle<()>| !l.is_finished());
                links.push(link);
            }
        });
        Self {
            addr,
            target: target.to_owned(),
            task: Some(task),
            links,
        }
    }

    /// Closes the listener and every open connection, as a database going away does.
    async fn stop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        for link in self.links.lock().unwrap().drain(..) {
            link.abort();
        }
    }

    async fn resume(&mut self) {
        *self = Self::start(&self.addr.to_string(), &self.target.clone()).await;
    }
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn the_pool_recovers_when_the_database_goes_away_and_comes_back() {
    let options: PgConnectOptions = url().parse().unwrap();
    let address = format!("{}:{}", options.get_host(), options.get_port());
    let mut proxy = Proxy::start("127.0.0.1:0", &address).await;
    let through = format!(
        "postgres://{}:pw@127.0.0.1:{}/{}",
        options.get_username(),
        proxy.addr.port(),
        options.get_database().unwrap_or("postgres")
    );
    let (pg, fast) = open(PgOptions {
        max_connections: 4,
        acquire_timeout: Duration::from_secs(2),
        connect_retries: 0,
        ..PgOptions::new(through)
    })
    .await;
    for _ in 0..4 {
        assert_eq!(scalar(&fast, "SELECT 1").await, 1);
    }
    proxy.stop().await;
    // Every attempt fails (some with the connection that was cut, the rest with no server).
    for _ in 0..6 {
        assert!(sqlx::query("SELECT 1").execute(&fast).await.is_err());
    }
    proxy.resume().await;
    // Back: one query may still meet a connection that died, none after that.
    let mut ok = 0;
    for _ in 0..8 {
        if sqlx::query("SELECT 1").execute(&fast).await.is_ok() {
            ok += 1;
        }
    }
    assert!(
        ok >= 6,
        "only {ok} of 8 worked after the database came back"
    );
    assert!(pg.ping().await.is_ok());
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn many_tasks_with_dropped_queries_and_partial_reads_always_get_their_own_answer() {
    let (pg, fast) = open(PgOptions {
        max_connections: 4,
        ..PgOptions::new(url())
    })
    .await;
    let mut tasks = Vec::new();
    for t in 0..16_i64 {
        let (fast, pg) = (fast.clone(), pg.clone());
        tasks.push(tokio::spawn(async move {
            let mut seed = (t as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut next = move || {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed
            };
            for i in 0..400_i64 {
                let want = t * 1000 + i;
                match next() % 6 {
                    // Dropped after a few microseconds: sometimes before, sometimes during.
                    0 => {
                        let cut = Duration::from_micros(next() % 400);
                        let _ = timeout(
                            cut,
                            sqlx::query("SELECT g FROM generate_series(1, 20000) g")
                                .fetch_all(&fast),
                        )
                        .await;
                    }
                    // Asks for one row of many; sqlx reads the whole answer all the same.
                    1 => {
                        let first: i64 =
                            sqlx::query_scalar("SELECT g::int8 FROM generate_series(1, 50) g")
                                .fetch_one(&fast)
                                .await
                                .unwrap();
                        assert_eq!(first, 1);
                    }
                    // A transaction dropped without an end.
                    2 => {
                        let mut tx = pg.begin().await.unwrap();
                        let _ = sqlx::query("SELECT 1").execute(&mut *tx).await;
                    }
                    // An error.
                    3 => {
                        assert!(sqlx::query("SELECT 1/0").execute(&fast).await.is_err());
                    }
                    _ => {}
                }
                let got: i64 = sqlx::query_scalar("SELECT $1::int8")
                    .bind(want)
                    .fetch_one(&fast)
                    .await
                    .unwrap();
                assert_eq!(got, want, "task {t} step {i} got another answer");
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert!(fast.size() <= 4);
    pg.close().await;
    assert_eq!(fast.size(), 0);
}

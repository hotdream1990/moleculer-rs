//! What the pool that does not ping on release (`Pg::fast_pool`) must get right when things go
//! wrong: a transaction cut while it starts, nested transactions, a pool closed or dropped while
//! connections come back, a server that is away, a query the server still runs after the caller
//! left. Every test is ignored until `TEST_DATABASE_URL` is set; see `tests/README.md`.
use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use moleculer_rs_core::{Service, ServiceBroker};
use moleculer_rs_sqlx::{
    FastPool, Pg, PgOptions,
    sqlx::{self, Connection, Executor, PgPool, postgres::PgConnectOptions},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{sleep, timeout},
};

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md")
}

async fn open(options: PgOptions) -> (Pg, FastPool) {
    let pg = Pg::new(options);
    pg.connect().await.unwrap();
    let fast = pg.fast_pool().unwrap();
    (pg, fast)
}

async fn scalar(pool: impl sqlx::Executor<'_, Database = sqlx::Postgres>, sql: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!("SELECT x::int8 FROM ({sql}) q(x)"))
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Backends of the server that carry `name` as their `application_name`.
async fn backends(admin: &PgPool, name: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE application_name = $1")
        .bind(name)
        .fetch_one(admin)
        .await
        .unwrap()
}

/// A TCP forwarder to the database. It can be stopped (every connection cut, the port free) and
/// started again on the same port, and it can hold back what the server says by `delay`.
struct Proxy {
    addr: SocketAddr,
    target: String,
    task: Option<JoinHandle<()>>,
    links: Arc<Mutex<Vec<JoinHandle<()>>>>,
    delay: Arc<AtomicU64>,
}

impl Proxy {
    async fn start(listen: &str, target: &str, delay: Arc<AtomicU64>) -> Self {
        let listener = TcpListener::bind(listen).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (to, links) = (target.to_owned(), Arc::new(Mutex::new(Vec::new())));
        let (kept, held) = (links.clone(), delay.clone());
        let task = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (to, held) = (to.clone(), held.clone());
                let link = tokio::spawn(async move {
                    let Ok(server) = TcpStream::connect(&to).await else {
                        return;
                    };
                    let (mut client_in, mut client_out) = client.into_split();
                    let (mut server_in, mut server_out) = server.into_split();
                    let up = async move {
                        let _ = tokio::io::copy(&mut client_in, &mut server_out).await;
                    };
                    let down = async move {
                        let mut buf = vec![0; 16 * 1024];
                        while let Ok(n) = server_in.read(&mut buf).await {
                            if n == 0 {
                                break;
                            }
                            let ms = held.load(Relaxed);
                            if ms > 0 {
                                sleep(Duration::from_millis(ms)).await;
                            }
                            if client_out.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                    };
                    tokio::select! { () = up => {}, () = down => {} }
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
            delay,
        }
    }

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
        *self = Self::start(
            &self.addr.to_string(),
            &self.target.clone(),
            self.delay.clone(),
        )
        .await;
    }

    /// The url of the database as seen through the proxy.
    fn url(&self) -> String {
        let options: PgConnectOptions = url().parse().unwrap();
        format!(
            "postgres://{}:pw@127.0.0.1:{}/{}",
            options.get_username(),
            self.addr.port(),
            options.get_database().unwrap_or("postgres")
        )
    }
}

async fn proxy(delay: u64) -> Proxy {
    let options: PgConnectOptions = url().parse().unwrap();
    let address = format!("{}:{}", options.get_host(), options.get_port());
    Proxy::start("127.0.0.1:0", &address, Arc::new(AtomicU64::new(delay))).await
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_begin_dropped_while_it_is_in_flight_does_not_leave_the_connection_in_a_transaction() {
    let proxy = proxy(0).await;
    let admin = PgPool::connect(&url()).await.unwrap();
    (&admin)
        .execute("DROP TABLE IF EXISTS t_fast_begin; CREATE TABLE t_fast_begin (n int)")
        .await
        .unwrap();
    let (pg, fast) = open(PgOptions {
        max_connections: 1,
        test_before_acquire: false,
        ..PgOptions::new(proxy.url())
    })
    .await;
    // A begin and an end first, so the connection knows the statement: the cut then falls on the
    // execution of `BEGIN` and not on its preparation.
    pg.begin().await.unwrap().rollback().await.unwrap();
    // The server enters the transaction; its answer is held back, and the caller gives up first.
    proxy.delay.store(300, Relaxed);
    let begun = timeout(Duration::from_millis(60), pg.begin()).await;
    assert!(begun.is_err(), "the begin ended in time");
    proxy.delay.store(0, Relaxed);
    // This write is its own transaction, as it would be on any other connection.
    sqlx::query("INSERT INTO t_fast_begin VALUES (1)")
        .execute(&fast)
        .await
        .unwrap();
    assert_eq!(
        scalar(&admin, "SELECT count(*) FROM t_fast_begin").await,
        1,
        "the write went into a transaction nobody ended"
    );
    sqlx::query("DROP TABLE t_fast_begin")
        .execute(&admin)
        .await
        .unwrap();
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_nested_transaction_is_a_savepoint_that_ends_alone() {
    let admin = PgPool::connect(&url()).await.unwrap();
    (&admin)
        .execute("DROP TABLE IF EXISTS t_fast_nest; CREATE TABLE t_fast_nest (n int)")
        .await
        .unwrap();
    let (pg, fast) = open(PgOptions {
        max_connections: 1,
        ..PgOptions::new(url())
    })
    .await;
    let insert = |n: i32| sqlx::query("INSERT INTO t_fast_nest VALUES ($1)").bind(n);
    let sum = || scalar(&admin, "SELECT coalesce(sum(n), 0) FROM t_fast_nest");

    // The inner one rolls back, the outer one commits what it did itself.
    let mut tx = pg.begin().await.unwrap();
    insert(1).execute(&mut *tx).await.unwrap();
    {
        let mut inner = tx.begin().await.unwrap();
        insert(20).execute(&mut *inner).await.unwrap();
        inner.rollback().await.unwrap();
    }
    insert(300).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(sum().await, 301);

    // The inner one commits, the outer one rolls back: nothing is left of either.
    let mut tx = pg.begin().await.unwrap();
    insert(4000).execute(&mut *tx).await.unwrap();
    {
        let mut inner = tx.begin().await.unwrap();
        insert(50000).execute(&mut *inner).await.unwrap();
        inner.commit().await.unwrap();
    }
    tx.rollback().await.unwrap();
    assert_eq!(sum().await, 301);

    // Through `transaction`, whose closure fails after a nested one committed.
    let failed: Result<(), _> = pg
        .transaction(|tx| {
            Box::pin(async move {
                let mut inner = tx.begin().await.unwrap();
                insert(600000).execute(&mut *inner).await.unwrap();
                inner.commit().await.unwrap();
                Err(moleculer_rs_core::Error::new("no", 400, "NO"))
            })
        })
        .await;
    assert!(failed.is_err());
    assert_eq!(sum().await, 301, "the nested commit outlived its parent");

    // The connection is clean for the next user.
    assert_eq!(scalar(&fast, "SELECT 1").await, 1);
    sqlx::query("DROP TABLE t_fast_nest")
        .execute(&admin)
        .await
        .unwrap();
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_statement_dropped_inside_a_transaction_is_rolled_back_with_it() {
    let admin = PgPool::connect(&url()).await.unwrap();
    (&admin)
        .execute("DROP TABLE IF EXISTS t_fast_txcut; CREATE TABLE t_fast_txcut (n int)")
        .await
        .unwrap();
    let (pg, fast) = open(PgOptions {
        max_connections: 1,
        ..PgOptions::new(url())
    })
    .await;
    let mut tx = pg.begin().await.unwrap();
    sqlx::query("INSERT INTO t_fast_txcut VALUES (1)")
        .execute(&mut *tx)
        .await
        .unwrap();
    let cut = timeout(
        Duration::from_millis(100),
        sqlx::query("SELECT pg_sleep(1)").execute(&mut *tx),
    )
    .await;
    assert!(cut.is_err());
    drop(tx);
    sqlx::query("INSERT INTO t_fast_txcut VALUES (2)")
        .execute(&fast)
        .await
        .unwrap();
    assert_eq!(
        scalar(&admin, "SELECT sum(n) FROM t_fast_txcut").await,
        2,
        "only the write made outside the cut transaction is stored"
    );
    sqlx::query("DROP TABLE t_fast_txcut")
        .execute(&admin)
        .await
        .unwrap();
    pg.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Postgres, see tests/README.md"]
async fn close_racing_with_connections_coming_back_always_finishes() {
    for round in 0..40_u64 {
        let (pg, fast) = open(PgOptions {
            max_connections: 4,
            ..PgOptions::new(url())
        })
        .await;
        // All four connections open first, so the workers only run queries and give them back.
        let opening: Vec<_> = (0..4)
            .map(|_| {
                let fast = fast.clone();
                tokio::spawn(
                    async move { sqlx::query("SELECT pg_sleep(0.05)").execute(&fast).await },
                )
            })
            .collect();
        for q in opening {
            q.await.unwrap().unwrap();
        }
        let workers: Vec<_> = (0..8)
            .map(|_| {
                let fast = fast.clone();
                tokio::spawn(async move {
                    while sqlx::query("SELECT 1").execute(&fast).await.is_ok() {}
                })
            })
            .collect();
        sleep(Duration::from_millis(20 + round % 7)).await;
        timeout(Duration::from_secs(10), fast.close())
            .await
            .expect("close never finished: a connection came back after the idle ones were taken");
        for worker in workers {
            worker.await.unwrap();
        }
        assert_eq!(fast.size(), 0);
        pg.close().await;
    }
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_server_that_comes_back_is_found_within_a_second() {
    let mut proxy = proxy(0).await;
    let (pg, fast) = open(PgOptions {
        max_connections: 2,
        acquire_timeout: Duration::from_secs(60),
        test_after_idle: None,
        ..PgOptions::new(proxy.url())
    })
    .await;
    scalar(&fast, "SELECT 1").await;
    proxy.stop().await;
    let started = Instant::now();
    let waiting = tokio::spawn({
        let fast = fast.clone();
        async move {
            sqlx::query("SELECT 1").execute(&fast).await.unwrap();
            Instant::now()
        }
    });
    // Between two attempts of an unbounded backoff, close to when the attempt at 2.55 s fails.
    sleep(Duration::from_millis(2700)).await;
    proxy.resume().await;
    let back = Instant::now();
    let done = timeout(Duration::from_secs(20), waiting)
        .await
        .expect("never connected")
        .unwrap();
    let late = done.duration_since(back);
    assert!(
        late < Duration::from_millis(1600),
        "found the server {late:?} after it was back, {:?} after it went",
        done.duration_since(started)
    );
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_query_dropped_while_the_server_still_runs_it_keeps_its_place_until_the_server_is_done() {
    let admin = PgPool::connect(&url()).await.unwrap();
    let name = "fast-held";
    let (pg, fast) = open(PgOptions {
        max_connections: 1,
        acquire_timeout: Duration::from_secs(60),
        application_name: Some(name.into()),
        ..PgOptions::new(url())
    })
    .await;
    scalar(&fast, "SELECT 1").await;
    // Longer than any limit the pool could put on the check of a connection that came back.
    let cut = timeout(
        Duration::from_millis(100),
        sqlx::query("SELECT pg_sleep(11)").execute(&fast),
    )
    .await;
    assert!(cut.is_err());
    let cut_at = Instant::now();
    let waiter = tokio::spawn({
        let fast = fast.clone();
        async move { scalar(&fast, "SELECT 2").await }
    });
    // The server runs the query for 11 s whatever the caller does: count the backends until a
    // second after it is over, not only until the waiter has its answer.
    let mut most = 0;
    while cut_at.elapsed() < Duration::from_millis(12500) {
        most = most.max(backends(&admin, name).await);
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(waiter.await.unwrap(), 2);
    // The pool of sqlx that `Pg::connect` opened keeps its one connection: two is the normal count.
    assert!(
        most <= 2,
        "{most} backends at once for a pool of one connection"
    );
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_pool_dropped_without_close_lets_its_connections_go() {
    let admin = PgPool::connect(&url()).await.unwrap();
    let name = "fast-dropped";
    {
        // An idle timeout and a minimum that no upkeep could close them for within the test.
        let (_pg, fast) = open(PgOptions {
            max_connections: 4,
            min_connections: 2,
            idle_timeout: Duration::from_secs(60),
            application_name: Some(name.into()),
            ..PgOptions::new(url())
        })
        .await;
        let queries: Vec<_> = (0..4)
            .map(|_| {
                let fast = fast.clone();
                tokio::spawn(
                    async move { sqlx::query("SELECT pg_sleep(0.2)").execute(&fast).await },
                )
            })
            .collect();
        for q in queries {
            q.await.unwrap().unwrap();
        }
        assert!(backends(&admin, name).await >= 4);
    }
    for _ in 0..30 {
        if backends(&admin, name).await == 0 {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "{} connections of a pool nobody holds are still open",
        backends(&admin, name).await
    );
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn without_test_before_acquire_a_dead_connection_fails_one_query() {
    let admin = PgPool::connect(&url()).await.unwrap();
    let name = "fast-nocheck";
    let (pg, fast) = open(PgOptions {
        max_connections: 1,
        test_before_acquire: false,
        application_name: Some(name.into()),
        ..PgOptions::new(url())
    })
    .await;
    scalar(&fast, "SELECT 1").await;
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
    )
    .bind(name)
    .execute(&admin)
    .await
    .unwrap();
    sleep(Duration::from_millis(200)).await;
    let first = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&fast)
        .await;
    assert!(first.is_err(), "a dead connection was handed out as sound");
    assert_eq!(scalar(&fast, "SELECT 2").await, 2);
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn connections_up_to_min_connections_are_opened_without_a_query_and_opened_again() {
    let (pg, fast) = open(PgOptions {
        max_connections: 4,
        min_connections: 2,
        idle_timeout: Duration::from_millis(300),
        ..PgOptions::new(url())
    })
    .await;
    let mut seen = 0;
    for _ in 0..40 {
        seen = fast.size();
        if seen == 2 && fast.num_idle() == 2 {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(seen, 2, "no connections opened for min_connections");
    // They get old and are closed; the pool opens as many again.
    sleep(Duration::from_millis(1500)).await;
    for _ in 0..40 {
        if fast.size() == 2 && fast.num_idle() == 2 {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!((fast.size(), fast.num_idle()), (2, 2));
    pg.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn the_gauges_of_the_pool_fall_to_zero_when_it_shrinks() {
    let options: PgConnectOptions = url().parse().unwrap();
    let pg = Pg::new(PgOptions {
        max_connections: 4,
        idle_timeout: Duration::from_millis(300),
        ..PgOptions::new(url())
    });
    let broker = ServiceBroker::builder()
        .node_id("fast-gauges")
        .metrics(true)
        .service(Service::new("db").mixin(pg.service()))
        .build();
    broker.start().await.unwrap();
    let fast = pg.fast_pool().unwrap();
    let queries: Vec<_> = (0..4)
        .map(|_| {
            let fast = fast.clone();
            tokio::spawn(async move { sqlx::query("SELECT pg_sleep(1.5)").execute(&fast).await })
        })
        .collect();
    let registry = broker.metrics().unwrap();
    let (host, port) = (options.get_host(), options.get_port().to_string());
    let labels = [
        ("host", host),
        ("port", port.as_str()),
        ("database", options.get_database().unwrap_or_default()),
    ];
    let size = || {
        registry
            .get("moleculer.pg.pool.size")
            .unwrap()
            .value(&labels)
    };
    sleep(Duration::from_millis(1300)).await;
    assert!(size().is_some_and(|s| s >= 4.0), "{:?}", size());
    for q in queries {
        q.await.unwrap().unwrap();
    }
    // Every connection is closed for being idle, the gauge has to say so.
    for _ in 0..60 {
        if fast.size() == 0 && size() == Some(0.0) {
            broker.stop().await.unwrap();
            return;
        }
        sleep(Duration::from_millis(200)).await;
    }
    panic!("pool size {}, gauge {:?}", fast.size(), size());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Postgres, see tests/README.md"]
async fn many_threads_with_dropped_queries_and_partial_reads_get_their_own_answer() {
    let (pg, fast) = open(PgOptions {
        max_connections: 4,
        ..PgOptions::new(url())
    })
    .await;
    let admin = PgPool::connect(&url()).await.unwrap();
    (&admin)
        .execute("DROP TABLE IF EXISTS t_fast_stress; CREATE TABLE t_fast_stress (t int, i int)")
        .await
        .unwrap();
    // The pool never has more connections than it was given, whatever comes back and when.
    let watcher = tokio::spawn({
        let fast = fast.clone();
        async move {
            let mut most = 0;
            while !fast.is_closed() {
                most = most.max(fast.size());
                sleep(Duration::from_micros(500)).await;
            }
            most
        }
    });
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
                match next() % 7 {
                    0 => {
                        let cut = Duration::from_micros(next() % 400);
                        let _ = timeout(
                            cut,
                            sqlx::query("SELECT g FROM generate_series(1, 20000) g")
                                .fetch_all(&fast),
                        )
                        .await;
                    }
                    1 => {
                        let first: i64 =
                            sqlx::query_scalar("SELECT g::int8 FROM generate_series(1, 50) g")
                                .fetch_one(&fast)
                                .await
                                .unwrap();
                        assert_eq!(first, 1);
                    }
                    2 => {
                        let mut tx = pg.begin().await.unwrap();
                        let _ = sqlx::query("SELECT 1").execute(&mut *tx).await;
                    }
                    3 => {
                        assert!(sqlx::query("SELECT 1/0").execute(&fast).await.is_err());
                    }
                    // A transaction cut while it starts.
                    4 => {
                        let cut = Duration::from_micros(next() % 300);
                        let _ = timeout(cut, pg.begin()).await;
                    }
                    // A statement cut inside a transaction.
                    5 => {
                        if let Ok(mut tx) = pg.begin().await {
                            let cut = Duration::from_micros(next() % 300);
                            let _ = timeout(cut, sqlx::query("SELECT 1").execute(&mut *tx)).await;
                        }
                    }
                    _ => {}
                }
                // A connection that came back inside a transaction would turn this into an error.
                let got: i64 = sqlx::query_scalar("SELECT $1::int8")
                    .bind(want)
                    .fetch_one(&fast)
                    .await
                    .unwrap();
                assert_eq!(got, want, "task {t} step {i} got another answer");
                // A connection left inside a transaction would lose this write.
                sqlx::query("INSERT INTO t_fast_stress VALUES ($1, $2)")
                    .bind(t as i32)
                    .bind(i as i32)
                    .execute(&fast)
                    .await
                    .unwrap();
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(
        scalar(&admin, "SELECT count(*) FROM t_fast_stress").await,
        16 * 400,
        "writes were lost: a connection went back inside a transaction"
    );
    sqlx::query("DROP TABLE t_fast_stress")
        .execute(&admin)
        .await
        .unwrap();
    pg.close().await;
    assert_eq!(fast.size(), 0);
    let most = watcher.await.unwrap();
    assert!(most <= 4, "{most} connections for a pool of 4");
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn after_close_there_is_no_pool_to_take() {
    let (pg, fast) = open(PgOptions::new(url())).await;
    pg.close().await;
    assert!(fast.is_closed());
    assert!(pg.fast_pool().is_err());
    assert!(sqlx::query("SELECT 1").execute(&fast).await.is_err());
}

//! The ping policy, the `$pg.*` events and the `moleculer.pg.*` metrics, against a real Postgres.
//! Every test is ignored until `TEST_DATABASE_URL` is set; see `tests/README.md`.
use std::{net::SocketAddr, time::Duration};

use moleculer_rs_core::{Context, Event, Service, ServiceBroker, Value};
use moleculer_rs_sqlx::{
    Pg, PgOptions,
    sqlx::{self, PgPool, postgres::PgConnectOptions},
};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinHandle,
    time::{sleep, timeout},
};

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md")
}

async fn kill(admin: &PgPool, pid: i32) {
    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .execute(admin)
        .await
        .unwrap();
}

async fn pid(pg: &Pg) -> i32 {
    sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&pg.pool().unwrap())
        .await
        .unwrap()
}

async fn works(pg: &Pg) -> bool {
    sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&pg.pool().unwrap())
        .await
        .is_ok()
}

/// Whether the first query after the server closed the only connection, `wait` later, works.
async fn first_query_after_a_kill(after_idle: Option<Duration>, wait: Duration) -> bool {
    let pg = Pg::new(PgOptions {
        max_connections: 1,
        test_after_idle: after_idle,
        ..PgOptions::new(url())
    });
    pg.connect().await.unwrap();
    let admin = PgPool::connect(&url()).await.unwrap();
    kill(&admin, pid(&pg).await).await;
    sleep(wait).await;
    let first = works(&pg).await;
    pg.close().await;
    first
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_connection_idle_for_less_than_the_threshold_is_not_pinged() {
    let threshold = Some(Duration::from_secs(30));
    assert!(!first_query_after_a_kill(threshold, Duration::from_millis(300)).await);
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_connection_idle_for_longer_than_the_threshold_is_pinged_and_replaced() {
    let threshold = Some(Duration::from_millis(100));
    assert!(first_query_after_a_kill(threshold, Duration::from_millis(400)).await);
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn without_a_threshold_every_idle_connection_is_pinged() {
    assert!(first_query_after_a_kill(None, Duration::from_millis(300)).await);
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn after_a_failed_ping_the_connections_idle_less_than_the_threshold_are_pinged_too() {
    let name = format!("mrs-health-{}", std::process::id());
    let pg = Pg::new(PgOptions {
        max_connections: 2,
        test_after_idle: Some(Duration::from_millis(800)),
        application_name: Some(name.clone()),
        ..PgOptions::new(url())
    });
    pg.connect().await.unwrap();
    let admin = PgPool::connect(&url()).await.unwrap();
    // Two connections, both back in the pool a moment ago.
    let (a, b) = (pg.acquire().await.unwrap(), pg.acquire().await.unwrap());
    drop(a);
    drop(b);
    sleep(Duration::from_millis(100)).await;
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
    )
    .bind(&name)
    .execute(&admin)
    .await
    .unwrap();
    sleep(Duration::from_millis(300)).await;
    // Both were idle 0.4 s, under the threshold, so the connection that is handed out first (the
    // last one back) is not pinged and its query fails: the price of the threshold. The check that
    // the pool then does fails, and that has the next connection pinged anyway.
    assert!(
        !works(&pg).await,
        "a dead connection idle for less than the threshold was pinged"
    );
    sleep(Duration::from_millis(300)).await;
    assert!(
        works(&pg).await,
        "the second dead connection failed a query"
    );
    pg.close().await;
}

/// A TCP forwarder to the database that can be stopped and started again on the same port.
struct Proxy {
    addr: SocketAddr,
    target: String,
    task: Option<JoinHandle<()>>,
}

impl Proxy {
    async fn start(listen: &str, target: &str) -> Self {
        let listener = TcpListener::bind(listen).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let to = target.to_owned();
        let task = tokio::spawn(async move {
            let mut links = Vec::new();
            loop {
                let Ok((mut client, _)) = listener.accept().await else {
                    break;
                };
                let to = to.clone();
                links.push(tokio::spawn(async move {
                    if let Ok(mut server) = TcpStream::connect(&to).await {
                        let _ = copy_bidirectional(&mut client, &mut server).await;
                    }
                }));
                // Dropping the handles keeps the links; aborting the accept task drops them.
                links.retain(|l: &JoinHandle<()>| !l.is_finished());
            }
        });
        Self {
            addr,
            target: target.to_owned(),
            task: Some(task),
        }
    }

    /// Closes the listener and every open connection, as a database going away does.
    async fn stop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }

    async fn resume(&mut self) {
        *self = Self::start(&self.addr.to_string(), &self.target.clone()).await;
    }
}

fn database_address() -> (PgConnectOptions, String) {
    let options: PgConnectOptions = url().parse().unwrap();
    let address = format!("{}:{}", options.get_host(), options.get_port());
    (options, address)
}

fn listener_of(events: mpsc::UnboundedSender<(String, Value)>) -> Service {
    let on = |name: &'static str| {
        let events = events.clone();
        Event::new(name, move |ctx: Context| {
            let events = events.clone();
            async move {
                let _ = events.send((name.to_owned(), ctx.params.clone()));
                Ok(())
            }
        })
    };
    Service::new("watcher")
        .event(on("$pg.connected"))
        .event(on("$pg.disconnected"))
}

async fn next(events: &mut mpsc::UnboundedReceiver<(String, Value)>) -> (String, Value) {
    timeout(Duration::from_secs(10), events.recv())
        .await
        .expect("no event in 10 s")
        .unwrap()
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn events_tell_when_the_database_goes_away_and_comes_back_and_only_then() {
    let (options, address) = database_address();
    let mut proxy = Proxy::start("127.0.0.1:0", &address).await;
    let through_proxy = format!(
        "postgres://{}:{}@127.0.0.1:{}/{}",
        options.get_username(),
        "pw",
        proxy.addr.port(),
        options.get_database().unwrap_or("postgres")
    );
    let pg = Pg::new(PgOptions {
        health_interval: Some(Duration::from_millis(200)),
        connect_retries: 0,
        ..PgOptions::new(through_proxy)
    });
    let (tx, mut events) = mpsc::unbounded_channel();
    let broker = ServiceBroker::builder()
        .node_id("pg-events")
        .service(Service::new("db").mixin(pg.service()))
        .service(listener_of(tx))
        .build();
    broker.start().await.unwrap();

    let (name, payload) = next(&mut events).await;
    assert_eq!(name, "$pg.connected");
    assert_eq!(payload["host"], "127.0.0.1");
    assert_eq!(payload["port"], proxy.addr.port());
    assert_eq!(payload["wasReconnect"], false);
    assert!(
        !payload.to_string().contains("pw"),
        "the payload carries the password: {payload}"
    );

    proxy.stop().await;
    let (name, payload) = next(&mut events).await;
    assert_eq!(name, "$pg.disconnected");
    assert!(payload["error"].as_str().is_some_and(|e| !e.is_empty()));
    assert!(!payload.to_string().contains("pw"));

    proxy.resume().await;
    let (name, payload) = next(&mut events).await;
    assert_eq!(name, "$pg.connected");
    assert_eq!(payload["wasReconnect"], true);
    // A pool that was cut off works again without a restart.
    assert!(pg.ping().await.is_ok());

    // Nothing more while nothing changes.
    sleep(Duration::from_millis(900)).await;
    assert!(events.try_recv().is_err(), "an event without a change");
    broker.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn the_pool_is_in_the_metrics_of_the_broker() {
    let pg = Pg::new(PgOptions {
        max_connections: 3,
        test_after_idle: Some(Duration::from_millis(200)),
        ..PgOptions::new(url())
    });
    let broker = ServiceBroker::builder()
        .node_id("pg-metrics")
        .metrics(true)
        .service(Service::new("db").mixin(pg.service()))
        .build();
    broker.start().await.unwrap();
    let registry = broker.metrics().unwrap();
    let (options, _) = database_address();
    let (host, port) = (options.get_host(), options.get_port().to_string());
    let labels = [
        ("host", host),
        ("port", port.as_str()),
        ("database", options.get_database().unwrap_or_default()),
    ];
    let value = |name: &str| registry.get(name).unwrap().value(&labels).unwrap();
    assert_eq!(value("moleculer.pg.connected"), 1.0);

    // Two connections in use at once, then both back.
    let held = (pg.acquire().await.unwrap(), pg.acquire().await.unwrap());
    sleep(Duration::from_millis(1300)).await;
    assert_eq!(value("moleculer.pg.pool.size"), 2.0);
    assert_eq!(value("moleculer.pg.pool.active"), 2.0);
    drop(held);
    sleep(Duration::from_millis(1300)).await;
    assert_eq!(value("moleculer.pg.pool.idle"), 2.0);
    assert_eq!(value("moleculer.pg.pool.active"), 0.0);

    // Taking an idle connection pings it; the wait is timed.
    drop(pg.acquire().await.unwrap());
    assert!(value("moleculer.pg.ping.total") >= 1.0);
    assert_eq!(value("moleculer.pg.ping.error.total"), 0.0);
    let snapshot = registry
        .get("moleculer.pg.pool.acquire.time")
        .unwrap()
        .snapshot();
    let seen = snapshot.series.iter().any(|s| {
        matches!(&s.value, moleculer_rs_core::metrics::SeriesValue::Histogram(h) if h.count == 3)
    });
    assert!(seen, "three acquires were timed: {snapshot:?}");
    assert_eq!(value("moleculer.pg.pool.acquire.timeout.total"), 0.0);
    broker.stop().await.unwrap();
    assert_eq!(value("moleculer.pg.connected"), 0.0);
}

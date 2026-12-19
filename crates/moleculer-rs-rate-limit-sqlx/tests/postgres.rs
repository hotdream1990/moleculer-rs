//! Rate limits counted in a real Postgres. Ignored until `TEST_DATABASE_URL` is set; see
//! `tests/README.md`.
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use moleculer_rs_core::{Action, Context, Service, ServiceBroker};
use moleculer_rs_rate_limit_sqlx::PgRateLimit;
use moleculer_rs_sqlx::{DbResultExt, Pg, PgOptions, sqlx};
use moleculer_rs_web::{ApiGateway, RateLimit, RateLimiter, RouteConfig, Settings};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md")
}

/// A name no other run has used: counters of past runs stay in the table.
fn unique(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}-{nanos}")
}

async fn store(prefix: &str) -> (Pg, PgRateLimit) {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    let store = PgRateLimit::new(pg.clone()).prefix(prefix);
    store.ensure_table().await.unwrap();
    (pg, store)
}

fn limiter(store: &PgRateLimit, limit: u64) -> RateLimiter {
    RateLimiter::new(RateLimit {
        limit,
        window: Duration::from_secs(60),
        store: Some(store.factory()),
        ..RateLimit::default()
    })
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_counter_counts_per_key_and_per_prefix() {
    let (pg, store) = store(&unique("count")).await;
    let limiter = limiter(&store, 1000);
    assert_eq!(limiter.check("ann").await.unwrap().count, 1);
    assert_eq!(limiter.check("ann").await.unwrap().count, 2);
    assert_eq!(limiter.check("bob").await.unwrap().count, 1);
    let other = self::limiter(&PgRateLimit::new(pg.clone()).prefix(unique("other")), 1000);
    assert_eq!(
        other.check("ann").await.unwrap().count,
        1,
        "another prefix is another counter"
    );
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_long_key_and_a_key_with_a_nul_byte_count_and_the_stored_key_stays_short() {
    let prefix = unique("odd");
    let (pg, store) = store(&prefix).await;
    let limiter = limiter(&store, 1000);
    let long = "k".repeat(5000);
    assert_eq!(
        (
            limiter.check(&long).await.unwrap().count,
            limiter.check(&long).await.unwrap().count
        ),
        (1, 2)
    );
    assert_eq!(limiter.check("a\0b").await.unwrap().count, 1);
    let longest: i32 = sqlx::query_scalar(
        "SELECT max(length(key))::int FROM rate_limit_buckets WHERE key LIKE $1",
    )
    .bind(format!("{prefix}%"))
    .fetch_one(&pg.pool().unwrap())
    .await
    .map_db()
    .unwrap();
    assert!(longest < 140, "a stored key has {longest} characters");
    let index: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_indexes WHERE tablename = 'rate_limit_buckets' AND indexname = 'rate_limit_buckets_reset_at'")
        .fetch_one(&pg.pool().unwrap())
        .await
        .unwrap();
    assert_eq!(index, 1, "the index on reset_at exists");
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_hit_that_cannot_get_a_connection_lets_the_request_through_or_fails_it() {
    let small = Pg::new(PgOptions {
        max_connections: 1,
        ..PgOptions::new(url())
    });
    small.connect().await.unwrap();
    let held = small.pool().unwrap().acquire().await.unwrap();
    let make = |closed: bool| {
        let store = PgRateLimit::new(small.clone())
            .prefix(unique("down"))
            .timeout(Duration::from_millis(150));
        limiter(&if closed { store.fail_closed() } else { store }, 5)
    };
    let started = Instant::now();
    assert!(
        make(false).check("x").await.is_ok(),
        "fail open lets the request through"
    );
    assert!(
        started.elapsed() < Duration::from_millis(800),
        "took {:?}",
        started.elapsed()
    );
    let started = Instant::now();
    let e = make(true).check("x").await.unwrap_err();
    assert_eq!((e.code, e.retryable), (503, true));
    assert!(
        started.elapsed() < Duration::from_millis(800),
        "took {:?}",
        started.elapsed()
    );
    drop(held);
    small.close().await;
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn old_buckets_are_deleted_and_a_recent_one_stays() {
    let prefix = unique("sweep");
    let (pg, store) = store(&prefix).await;
    let pool = pg.pool().unwrap();
    let (old, recent) = (format!("{prefix}:old"), format!("{prefix}:recent"));
    sqlx::query("INSERT INTO rate_limit_buckets VALUES ($1, 1, now() - interval '2 minutes'), ($2, 1, now() - interval '30 seconds')")
        .bind(&old)
        .bind(&recent)
        .execute(&pool)
        .await
        .unwrap();
    let limiter = limiter(&store, 100_000);
    for i in 0..1000 {
        limiter.check(&format!("k{}", i % 10)).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let left: Vec<String> = sqlx::query_scalar(
        "SELECT key FROM rate_limit_buckets WHERE key = $1 OR key = $2 ORDER BY key",
    )
    .bind(&old)
    .bind(&recent)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        left,
        [recent],
        "the bucket that ended two minutes ago is deleted, the 30 seconds one kept"
    );
}

async fn get(port: u16, path: &str, user: Option<&str>) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let header = user.map(|u| format!("x-user: {u}\r\n")).unwrap_or_default();
    stream
        .write_all(format!("GET {path} HTTP/1.0\r\nHost: x\r\n{header}\r\n").as_bytes())
        .await
        .unwrap();
    let mut out = String::new();
    stream.read_to_string(&mut out).await.unwrap();
    (
        out.split(' ').nth(1).unwrap().parse().unwrap(),
        out.to_lowercase(),
    )
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn the_gateway_limits_per_user_through_the_database_and_reports_the_limit_that_is_over() {
    let (pg, store) = store(&unique("gateway")).await;
    let mut route = RouteConfig::new("/api")
        .alias("GET hi", "svc.hi")
        .authentication(|_ctx, req| async move {
            Ok(req
                .headers
                .get("x-user")
                .and_then(|v| v.to_str().ok())
                .map(|u| moleculer_rs_core::json!({ "id": u })))
        });
    route.rate_limit = Some(RateLimit {
        limit: 2,
        window: Duration::from_secs(30),
        headers: true,
        retry_after: true,
        ctx_key: Some(Arc::new(|ctx, _req| {
            ctx.meta
                .get("user")
                .and_then(|u| u.get("id").and_then(|id| id.as_str().map(str::to_owned)))
        })),
        store: Some(store.factory()),
        ..RateLimit::default()
    });
    // A second, wider limit on the address, in memory: the one that is over is the one reported.
    route.rate_limits.push(RateLimit {
        limit: 50,
        window: Duration::from_secs(30),
        headers: true,
        ..RateLimit::default()
    });
    let port = free_port();
    let svc = Service::new("svc")
        .mixin(pg.service())
        .action(Action::new("hi", |_c: Context| async { Ok("hi") }));
    let settings = Settings::default()
        .name("api")
        .port(port)
        .ip("127.0.0.1")
        .route(route);
    let broker = ServiceBroker::builder()
        .node_id("rl")
        .service(ApiGateway::new(settings))
        .service(svc)
        .build();
    broker.start().await.unwrap();
    assert_eq!(get(port, "/api/hi", Some("ann")).await.0, 200);
    assert_eq!(get(port, "/api/hi", Some("ann")).await.0, 200);
    let (status, response) = get(port, "/api/hi", Some("ann")).await;
    assert_eq!(status, 429);
    assert!(
        response.contains("x-rate-limit-limit: 2\r")
            && response.contains("x-rate-limit-remaining: 0\r"),
        "{response}"
    );
    assert!(response.contains("retry-after:"), "{response}");
    assert_eq!(
        get(port, "/api/hi", Some("bob")).await.0,
        200,
        "another user has a counter of his own"
    );
    broker.stop().await.unwrap();
}

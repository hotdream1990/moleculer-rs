//! Nodes that start together on a new database all get the buckets table. Own file: it drops the
//! table, so it must not run beside the other tests. Ignored until `TEST_DATABASE_URL` is set;
//! see `tests/README.md`.
use moleculer_rs_rate_limit_sqlx::PgRateLimit;
use moleculer_rs_sqlx::{Pg, PgOptions, sqlx};

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn nodes_that_start_together_can_all_create_the_table() {
    let pg = Pg::new(PgOptions::new(
        std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md"),
    ));
    pg.connect().await.unwrap();
    sqlx::query("DROP TABLE IF EXISTS rate_limit_buckets")
        .execute(&pg.pool().unwrap())
        .await
        .unwrap();
    let creations: Vec<_> = (0..8)
        .map(|_| {
            let store = PgRateLimit::new(pg.clone());
            tokio::spawn(async move { store.ensure_table().await })
        })
        .collect();
    for creation in creations {
        creation.await.unwrap().unwrap();
    }
}

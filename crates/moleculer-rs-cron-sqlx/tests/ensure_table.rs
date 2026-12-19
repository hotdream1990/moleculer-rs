//! Nodes that start together on a new database all get the claims table. Own file: it drops the
//! table, so it must not run beside the other tests. Ignored until `TEST_DATABASE_URL` is set;
//! see `tests/README.md`.
use moleculer_rs_cron_sqlx::PgCronLock;
use moleculer_rs_sqlx::{Pg, PgOptions, sqlx};

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn nodes_that_start_together_can_all_create_the_table() {
    let pg = Pg::new(PgOptions::new(
        std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md"),
    ));
    pg.connect().await.unwrap();
    sqlx::query("DROP TABLE IF EXISTS cron_claims")
        .execute(&pg.pool().unwrap())
        .await
        .unwrap();
    let creations: Vec<_> = (0..8)
        .map(|_| {
            let lock = PgCronLock::new(pg.clone());
            tokio::spawn(async move { lock.ensure_table().await })
        })
        .collect();
    for creation in creations {
        creation.await.unwrap().unwrap();
    }
}

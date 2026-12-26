//! `PgCronLock` against a real Postgres. Ignored until `TEST_DATABASE_URL` is set; see
//! `tests/README.md`.
use std::{sync::Arc, time::Duration};

use moleculer_rs_cron::CronLock;
use moleculer_rs_cron_sqlx::PgCronLock;
use moleculer_rs_sqlx::{Pg, PgOptions, sqlx};

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md")
}

/// A job name no other run has used, as the claims of past runs stay in the table.
fn unique(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}-{nanos}")
}

async fn lock() -> (Pg, Arc<PgCronLock>) {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    let lock = Arc::new(PgCronLock::new(pg.clone()));
    lock.ensure_table().await.unwrap();
    (pg, lock)
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn of_two_nodes_exactly_one_wins_each_slot_and_a_job_has_its_own_slots() {
    let (_a, node_a) = lock().await;
    let (_b, node_b) = lock().await;
    let job = unique("job");
    for slot in 0..200u64 {
        let (x, y) = tokio::join!(node_a.claim(&job, slot), node_b.claim(&job, slot));
        assert!(
            x.unwrap() ^ y.unwrap(),
            "slot {slot} was won by both nodes or by none"
        );
    }
    assert!(
        !node_a.claim(&job, 0).await.unwrap(),
        "a slot taken stays taken"
    );
    assert!(
        node_a.claim(&unique("other"), 0).await.unwrap(),
        "another job has its own slots"
    );
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn old_claims_are_swept_and_recent_ones_stay() {
    let (pg, node) = lock().await;
    let pool = pg.pool().unwrap();
    let (old, recent) = (unique("old"), unique("recent"));
    sqlx::query("INSERT INTO cron_claims (job, slot, claimed_at) VALUES ($1, 1, now() - interval '3 days'), ($1, 2, now() - interval '2 days'), ($2, 1, now() - interval '1 hour')")
        .bind(&old)
        .bind(&recent)
        .execute(&pool)
        .await
        .unwrap();
    let busy = unique("busy");
    for slot in 0..250u64 {
        node.claim(&busy, slot).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let left = |job: String| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM cron_claims WHERE job = $1")
                .bind(job)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(
        left(old).await,
        1,
        "claims older than a day are deleted, but for the latest of the job"
    );
    assert_eq!(left(recent).await, 1);
    assert_eq!(left(busy).await, 250);
}

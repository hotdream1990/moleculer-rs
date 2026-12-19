//! Jobs over a real Postgres. Ignored until `TEST_DATABASE_URL` is set; see `tests/README.md`.
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use moleculer_rs_core::{Service, ServiceBroker, json};
use moleculer_rs_jobs::{Admission, JobStore, Jobs, Limits, NewJob, Start, Status};
use moleculer_rs_jobs_sqlx::PgJobStore;
use moleculer_rs_sqlx::{Pg, PgOptions, sqlx};
use tokio::sync::Semaphore;

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md")
}

async fn sleep(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

fn plain_broker(id: &str) -> ServiceBroker {
    ServiceBroker::builder().node_id(id).build()
}

fn started(start: Start) -> String {
    match start {
        Start::Started(id) => id,
        other => panic!("job did not start: {other:?}"),
    }
}

/// A connected pool and a jobs table of the test's own, empty.
async fn open(table: &str, fresh: bool) -> Pg {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    if fresh {
        sqlx::query(&format!("DROP TABLE IF EXISTS {table}"))
            .execute(&pg.pool().unwrap())
            .await
            .unwrap();
    }
    pg
}

fn store(pg: &Pg, table: &str) -> Arc<PgJobStore> {
    Arc::new(PgJobStore::new(pg.clone()).table(table))
}

/// A node of its own: the service of `jobs` and the pool.
fn node(id: &str, jobs: &Jobs, pg: &Pg) -> ServiceBroker {
    ServiceBroker::builder()
        .node_id(id)
        .service(
            Service::new("jobs")
                .mixin(jobs.service())
                .mixin(pg.service()),
        )
        .build()
}

async fn wait_for(jobs: &Jobs, id: &str, owner: &str, want: Status) {
    for _ in 0..100 {
        if jobs
            .status(id, owner)
            .await
            .unwrap()
            .is_some_and(|j| j.status == want)
        {
            return;
        }
        sleep(50).await;
    }
    panic!("job {id} never became {want:?}");
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn the_service_creates_the_table_and_deletes_expired_rows_when_it_starts() {
    let table = "t_jobs_fresh";
    let pg = open(table, true).await;
    let jobs = Jobs::new(store(&pg, table));
    let broker = node("fresh", &jobs, &pg);
    broker.start().await.unwrap();
    let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(table)
        .fetch_one(&pg.pool().unwrap())
        .await
        .unwrap();
    assert!(exists, "the table was not created");
    sqlx::query(&format!("INSERT INTO {table} (id, kind, owner, node_id, status, expires_at) VALUES ('old', 'k', 'o', 'x', 'done', now() - interval '3 days'), ('new', 'k', 'o', 'x', 'done', now() + interval '1 hour')"))
        .execute(&pg.pool().unwrap())
        .await
        .unwrap();
    broker.stop().await.unwrap();
    let again = open(table, false).await;
    let broker = node("fresh2", &Jobs::new(store(&again, table)), &again);
    broker.start().await.unwrap();
    let ids: Vec<String> = sqlx::query_scalar(&format!("SELECT id FROM {table} ORDER BY id"))
        .fetch_all(&again.pool().unwrap())
        .await
        .unwrap();
    assert_eq!(
        ids,
        ["new"],
        "the expired row is deleted at start, the live one stays"
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn nodes_that_start_together_on_a_new_database_all_get_the_table() {
    let table = "t_jobs_race";
    let first = open(table, true).await;
    let mut brokers = vec![];
    for i in 0..6 {
        let pg = open(table, false).await;
        brokers.push(node(
            &format!("race{i}"),
            &Jobs::new(store(&pg, table)),
            &pg,
        ));
    }
    drop(first);
    let starts: Vec<_> = brokers
        .iter()
        .cloned()
        .map(|broker| tokio::spawn(async move { broker.start().await }))
        .collect();
    for start in starts {
        start.await.unwrap().unwrap();
    }
    for broker in &brokers {
        broker.stop().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn two_nodes_see_the_same_jobs_and_the_limits_hold_across_them() {
    let table = "t_jobs_nodes";
    let (pg_a, pg_b) = (open(table, true).await, open(table, false).await);
    let store_a = store(&pg_a, table);
    store_a.ensure_table().await.unwrap();
    store_a.ensure_table().await.unwrap();
    let jobs_a = Jobs::new(store_a).ttl(Duration::from_secs(60));
    let jobs_b = Jobs::new(store(&pg_b, table)).ttl(Duration::from_secs(60));
    let (ba, bb) = (plain_broker("a"), plain_broker("b"));
    let limits = Limits {
        per_owner: Some(1),
        per_kind: Some(3),
    };
    let gate = Arc::new(Semaphore::new(0));
    let hold = |gate: Arc<Semaphore>| {
        move |_| async move {
            let _ = gate.acquire().await;
            Ok(json!({"ok": true}))
        }
    };
    let on_a = started(
        jobs_a
            .start(&ba, "stt", "ann", limits, hold(gate.clone()))
            .await
            .unwrap(),
    );
    let seen = jobs_b.status(&on_a, "ann").await.unwrap().unwrap();
    assert_eq!(
        (seen.status, seen.node_id.as_str()),
        (Status::Running, "a"),
        "node b reads the job node a started"
    );
    assert_eq!(
        jobs_b
            .start(&bb, "stt", "ann", limits, hold(gate.clone()))
            .await
            .unwrap(),
        Start::OwnerBusy
    );
    assert!(
        jobs_b.status(&on_a, "bob").await.unwrap().is_none(),
        "another owner sees nothing"
    );
    // Twelve starts at once from both nodes; one is running and the limit is three.
    let mut tasks = vec![];
    for i in 0..12 {
        let (jobs, broker) = if i % 2 == 0 {
            (jobs_a.clone(), ba.clone())
        } else {
            (jobs_b.clone(), bb.clone())
        };
        let gate = gate.clone();
        tasks.push(tokio::spawn(async move {
            jobs.start(&broker, "stt", &format!("u{i}"), limits, hold(gate))
                .await
                .unwrap()
        }));
    }
    let mut results = vec![];
    for task in tasks {
        results.push(task.await.unwrap());
    }
    let started_now = results
        .iter()
        .filter(|s| matches!(s, Start::Started(_)))
        .count();
    assert_eq!(started_now, 2, "limit 3 with one running: {results:?}");
    assert_eq!(
        results.iter().filter(|s| **s == Start::AtCapacity).count(),
        10
    );
    gate.add_permits(100);
    wait_for(&jobs_b, &on_a, "ann", Status::Done).await;
    assert_eq!(
        jobs_b.status(&on_a, "ann").await.unwrap().unwrap().result,
        Some(json!({"ok": true}))
    );
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_restart_fails_the_jobs_its_node_left_running_and_no_other_node_s() {
    let table = "t_jobs_orphans";
    let (pg_a, pg_b) = (open(table, true).await, open(table, false).await);
    let store_a = store(&pg_a, table);
    store_a.ensure_table().await.unwrap();
    let lost: Arc<Mutex<Vec<String>>> = Arc::default();
    let sink = lost.clone();
    let jobs_a = Jobs::new(store_a.clone()).on_orphans(move |jobs| {
        let sink = sink.clone();
        async move { sink.lock().unwrap().extend(jobs.into_iter().map(|j| j.id)) }
    });
    let jobs_b = Jobs::new(store(&pg_b, table));
    let job = |id: &str, node: &str| NewJob {
        id: id.into(),
        kind: "stt".into(),
        owner: "ann".into(),
        node_id: node.into(),
        ttl: Duration::from_secs(60),
    };
    assert_eq!(
        store_a
            .create(&job("ghost-a", "a"), Limits::default())
            .await
            .unwrap(),
        Admission::Created
    );
    assert_eq!(
        store_a
            .create(&job("ghost-b", "b"), Limits::default())
            .await
            .unwrap(),
        Admission::Created
    );
    let broker = node("a", &jobs_a, &pg_a);
    broker.start().await.unwrap();
    let ghost = jobs_a.status("ghost-a", "ann").await.unwrap().unwrap();
    assert_eq!(ghost.status, Status::Failed);
    assert_eq!(ghost.error.unwrap().code, "JOB_NODE_STOPPED");
    assert_eq!(
        *lost.lock().unwrap(),
        ["ghost-a"],
        "the hook got only the job of this node"
    );
    assert_eq!(
        jobs_b
            .status("ghost-b", "ann")
            .await
            .unwrap()
            .unwrap()
            .status,
        Status::Running
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn stop_waits_for_a_running_job_and_after_stop_timeout_fails_it_for_good() {
    let table = "t_jobs_stop";
    let (pg_a, pg_reader) = (open(table, true).await, open(table, false).await);
    let reader = Jobs::new(store(&pg_reader, table));
    let patient = Jobs::new(store(&pg_a, table));
    let broker = node("patient", &patient, &pg_a);
    broker.start().await.unwrap();
    let slow = started(
        patient
            .start(&broker, "stt", "zed", Limits::default(), |_| async {
                sleep(600).await;
                Ok(json!("late"))
            })
            .await
            .unwrap(),
    );
    sleep(100).await;
    broker.stop().await.unwrap();
    assert_eq!(
        reader.status(&slow, "zed").await.unwrap().unwrap().status,
        Status::Done,
        "stop waited for the job"
    );

    let pg_b = open(table, false).await;
    let impatient = Jobs::new(store(&pg_b, table)).stop_timeout(Duration::from_millis(100));
    let broker = node("impatient", &impatient, &pg_b);
    broker.start().await.unwrap();
    let late = started(
        impatient
            .start(&broker, "stt", "yan", Limits::default(), |_| async {
                sleep(700).await;
                Ok(json!("too late"))
            })
            .await
            .unwrap(),
    );
    broker.stop().await.unwrap();
    let failed = reader.status(&late, "yan").await.unwrap().unwrap();
    assert_eq!(
        (failed.status, failed.error.unwrap().code.as_str()),
        (Status::Failed, "JOB_NODE_STOPPED")
    );
    sleep(900).await;
    assert_eq!(
        reader.status(&late, "yan").await.unwrap().unwrap().status,
        Status::Failed,
        "a late result does not bring it back"
    );
}

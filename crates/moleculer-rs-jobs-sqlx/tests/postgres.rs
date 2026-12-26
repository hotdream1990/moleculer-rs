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
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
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
    sqlx::query(sqlx::AssertSqlSafe(format!("INSERT INTO {table} (id, kind, owner, node_id, status, expires_at) VALUES ('old', 'k', 'o', 'x', 'done', now() - interval '3 days'), ('new', 'k', 'o', 'x', 'done', now() + interval '1 hour')")))
        .execute(&pg.pool().unwrap())
        .await
        .unwrap();
    broker.stop().await.unwrap();
    let again = open(table, false).await;
    let broker = node("fresh2", &Jobs::new(store(&again, table)), &again);
    broker.start().await.unwrap();
    let ids: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {table} ORDER BY id"
    )))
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
    let limits = Limits::new().per_owner(1).per_kind(3);
    let gate = Arc::new(Semaphore::new(0));
    let hold = |gate: Arc<Semaphore>| {
        move |_| async move {
            let _ = gate.acquire().await;
            Ok(json!({"ok": true}))
        }
    };
    let on_a = started(
        jobs_a
            .start(
                &ba,
                NewJob::new("stt").owner("ann"),
                limits,
                hold(gate.clone()),
            )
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
            .start(
                &bb,
                NewJob::new("stt").owner("ann"),
                limits,
                hold(gate.clone())
            )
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
            jobs.start(
                &broker,
                NewJob::new("stt").owner(format!("u{i}")),
                limits,
                hold(gate),
            )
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
    let job = |id: &str, node: &str| {
        NewJob::new("stt")
            .id(id)
            .owner("ann")
            .node_id(node)
            .meta(json!({ "from": node }))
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
            .start(
                &broker,
                NewJob::new("stt").owner("zed"),
                Limits::default(),
                |_| async {
                    sleep(600).await;
                    Ok(json!("late"))
                },
            )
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
            .start(
                &broker,
                NewJob::new("stt").owner("yan"),
                Limits::default(),
                |_| async {
                    sleep(700).await;
                    Ok(json!("too late"))
                },
            )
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

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_table_of_version_0_1_gets_the_meta_column_and_meta_comes_back_with_the_job() {
    let table = "t_jobs_upgrade";
    let pg = open(table, true).await;
    let pool = pg.pool().unwrap();
    // What 0.1 created: no `meta`.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {table} (id text PRIMARY KEY, kind text NOT NULL, owner text NOT NULL,
           node_id text NOT NULL, status text NOT NULL DEFAULT 'running', result jsonb,
           error_code text, error_message text, created_at timestamptz NOT NULL DEFAULT now(),
           expires_at timestamptz NOT NULL)"
    )))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {table} (id, kind, owner, node_id, expires_at)
         VALUES ('old', 'stt', 'ann', 'other', now() + interval '1 hour')"
    )))
    .execute(&pool)
    .await
    .unwrap();

    let jobs = Jobs::new(store(&pg, table));
    let lost = Arc::new(Mutex::new(Vec::new()));
    let log = lost.clone();
    let jobs = jobs.on_orphans(move |gone| {
        let log = log.clone();
        async move {
            log.lock()
                .unwrap()
                .extend(gone.into_iter().map(|j| (j.id, j.meta)));
        }
    });
    let broker = node("upgrade-a", &jobs, &pg);
    broker.start().await.unwrap();
    let old = jobs.status("old", "ann").await.unwrap().unwrap();
    assert_eq!(
        old.meta,
        json!(null),
        "a row from before the column has no meta"
    );

    let gate = Arc::new(Semaphore::new(0));
    let g = gate.clone();
    let id = started(
        jobs.start(
            &broker,
            NewJob::new("stt")
                .owner("ann")
                .meta(json!({ "quota_id": 7, "seconds": 90 })),
            Limits::default(),
            move |_| async move {
                let _ = g.acquire().await;
                Ok(json!("text"))
            },
        )
        .await
        .unwrap(),
    );
    let job = jobs.status(&id, "ann").await.unwrap().unwrap();
    assert_eq!(job.meta, json!({ "quota_id": 7, "seconds": 90 }));
    let plain = started(
        jobs.start(
            &broker,
            NewJob::new("stt").owner("bob"),
            Limits::default(),
            |_| async { Ok(json!(1)) },
        )
        .await
        .unwrap(),
    );
    wait_for(&jobs, &plain, "bob", Status::Done).await;
    assert_eq!(
        jobs.status(&plain, "bob").await.unwrap().unwrap().meta,
        json!(null)
    );

    // The same node id starts again: a job a previous run left running comes back through
    // on_orphans with its meta, one this process still runs does not.
    let ghost = NewJob::new("stt")
        .id("ghost")
        .owner("cat")
        .node_id("upgrade-a")
        .meta(json!({ "quota_id": 8 }));
    store(&pg, table)
        .create(&ghost, Limits::default())
        .await
        .unwrap();
    let again = Jobs::new(store(&pg, table));
    let log = lost.clone();
    let again = again.on_orphans(move |gone| {
        let log = log.clone();
        async move {
            log.lock()
                .unwrap()
                .extend(gone.into_iter().map(|j| (j.id, j.meta)));
        }
    });
    let restarted = node("upgrade-a", &again, &pg);
    restarted.start().await.unwrap();
    let seen = lost.lock().unwrap().clone();
    assert_eq!(seen, [("ghost".to_owned(), json!({ "quota_id": 8 }))]);
    assert!(jobs.status(&id, "ann").await.unwrap().is_some());
    gate.add_permits(10);
    broker.stop().await.unwrap();
    restarted.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn running_count_and_peek_count_across_nodes_and_ignore_expired_jobs() {
    let table = "t_jobs_count";
    let pg_a = open(table, true).await;
    let pg_b = open(table, false).await;
    let (jobs_a, jobs_b) = (
        Jobs::new(store(&pg_a, table)),
        Jobs::new(store(&pg_b, table)),
    );
    let (a, b) = (
        node("count-a", &jobs_a, &pg_a),
        node("count-b", &jobs_b, &pg_b),
    );
    a.start().await.unwrap();
    b.start().await.unwrap();
    let limits = Limits::new().per_owner(1).per_kind(2);
    let gate = Arc::new(Semaphore::new(0));
    let begin = |jobs: Jobs, broker: ServiceBroker, owner: &'static str| {
        let gate = gate.clone();
        async move {
            started(
                jobs.start(
                    &broker,
                    NewJob::new("stt").owner(owner),
                    limits,
                    move |_| async move {
                        let _ = gate.acquire().await;
                        Ok(json!(null))
                    },
                )
                .await
                .unwrap(),
            )
        }
    };
    assert_eq!(
        jobs_b.peek("stt", Some("ann"), limits).await.unwrap(),
        Admission::Created
    );
    begin(jobs_a.clone(), a.clone(), "ann").await;
    assert_eq!(
        jobs_b.running_count("stt", None).await.unwrap(),
        1,
        "seen from the other node"
    );
    assert_eq!(jobs_b.running_count("stt", Some("ann")).await.unwrap(), 1);
    assert_eq!(jobs_b.running_count("stt", Some("bob")).await.unwrap(), 0);
    assert_eq!(jobs_b.running_count("other", None).await.unwrap(), 0);
    assert_eq!(
        jobs_b.peek("stt", Some("ann"), limits).await.unwrap(),
        Admission::OwnerBusy
    );
    begin(jobs_b.clone(), b.clone(), "bob").await;
    assert_eq!(
        jobs_a.peek("stt", Some("cat"), limits).await.unwrap(),
        Admission::AtCapacity
    );
    assert_eq!(jobs_a.running_count("stt", None).await.unwrap(), 2);
    // Expired: not counted.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET expires_at = now() - interval '1 second'"
    )))
    .execute(&pg_a.pool().unwrap())
    .await
    .unwrap();
    assert_eq!(jobs_a.running_count("stt", None).await.unwrap(), 0);
    assert_eq!(
        jobs_a.peek("stt", Some("ann"), limits).await.unwrap(),
        Admission::Created
    );
    gate.add_permits(10);
    a.stop().await.unwrap();
    b.stop().await.unwrap();
}

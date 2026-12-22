//! Background jobs over the in-memory store. No service is needed.
use std::{sync::Arc, time::Duration};

use moleculer_rs_core::{Error, Fake, ServiceBroker, json};
use moleculer_rs_jobs::{Admission, Jobs, Limits, MemoryJobStore, NewJob, Start, Status};
use tokio::sync::Semaphore;

const LIMITS: Limits = Limits::new().per_owner(1).per_kind(2);

fn broker() -> ServiceBroker {
    ServiceBroker::builder().node_id("jobs-test").build()
}

fn jobs(ttl: Duration) -> Jobs {
    Jobs::new(Arc::new(MemoryJobStore::new())).ttl(ttl)
}

fn started(start: Start) -> String {
    match start {
        Start::Started(id) => id,
        other => panic!("job did not start: {other:?}"),
    }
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
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("job {id} never became {want:?}");
}

#[tokio::test]
async fn a_job_is_private_to_its_owner_and_ends_done_with_its_result() {
    let jobs = jobs(Duration::from_secs(60));
    let gate = Arc::new(Semaphore::new(0));
    let g = gate.clone();
    let id = started(
        jobs.start(
            &broker(),
            NewJob::new("t").owner("ann"),
            Limits::default(),
            move |_| async move {
                let _ = g.acquire().await;
                Ok(json!({"text": "hi"}))
            },
        )
        .await
        .unwrap(),
    );
    assert_eq!(id.len(), 32);
    assert!(id.chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(
        jobs.status(&id, "ann")
            .await
            .unwrap()
            .unwrap()
            .status_json(),
        json!({"status": "running"})
    );
    assert!(
        jobs.status(&id, "bob").await.unwrap().is_none(),
        "another owner sees nothing"
    );
    assert!(jobs.status("nope", "ann").await.unwrap().is_none());
    gate.add_permits(1);
    wait_for(&jobs, &id, "ann", Status::Done).await;
    assert_eq!(
        jobs.status(&id, "ann")
            .await
            .unwrap()
            .unwrap()
            .status_json(),
        json!({"status": "done", "result": {"text": "hi"}})
    );
}

#[tokio::test]
async fn limits_per_owner_and_per_kind_hold() {
    let jobs = jobs(Duration::from_secs(60));
    let (b, gate) = (broker(), Arc::new(Semaphore::new(0)));
    let hold = |gate: Arc<Semaphore>| {
        move |_| async move {
            let _ = gate.acquire().await;
            Ok(json!(1))
        }
    };
    started(
        jobs.start(
            &b,
            NewJob::new("t").owner("ann"),
            LIMITS,
            hold(gate.clone()),
        )
        .await
        .unwrap(),
    );
    assert_eq!(
        jobs.start(
            &b,
            NewJob::new("t").owner("ann"),
            LIMITS,
            hold(gate.clone())
        )
        .await
        .unwrap(),
        Start::OwnerBusy
    );
    started(
        jobs.start(
            &b,
            NewJob::new("t").owner("bob"),
            LIMITS,
            hold(gate.clone()),
        )
        .await
        .unwrap(),
    );
    assert_eq!(
        jobs.start(&b, NewJob::new("t").owner("cy"), LIMITS, hold(gate.clone()))
            .await
            .unwrap(),
        Start::AtCapacity
    );
    started(
        jobs.start(
            &b,
            NewJob::new("other").owner("cy"),
            LIMITS,
            hold(gate.clone()),
        )
        .await
        .unwrap(),
    );
    gate.add_permits(3);
}

#[tokio::test]
async fn an_error_becomes_failed_with_its_kind_and_a_panic_becomes_job_panic() {
    let jobs = jobs(Duration::from_secs(60));
    let b = broker();
    let failed = started(
        jobs.start(
            &b,
            NewJob::new("t").owner("ann"),
            Limits::default(),
            |_| async { Err(Error::client("video too long", "VIDEO_TOO_LONG")) },
        )
        .await
        .unwrap(),
    );
    wait_for(&jobs, &failed, "ann", Status::Failed).await;
    assert_eq!(
        jobs.status(&failed, "ann")
            .await
            .unwrap()
            .unwrap()
            .status_json(),
        json!({"status": "failed", "error": {"code": "VIDEO_TOO_LONG", "message": "video too long"}})
    );
    let panicked = started(
        jobs.start(
            &b,
            NewJob::new("t").owner("ann"),
            Limits::default(),
            |_| async {
                if true {
                    panic!("boom");
                }
                Ok(json!(1))
            },
        )
        .await
        .unwrap(),
    );
    wait_for(&jobs, &panicked, "ann", Status::Failed).await;
    assert_eq!(
        jobs.status(&panicked, "ann")
            .await
            .unwrap()
            .unwrap()
            .error
            .unwrap()
            .code,
        "JOB_PANIC"
    );
}

#[tokio::test]
async fn a_finished_job_is_forgotten_after_its_ttl() {
    let jobs = jobs(Duration::from_millis(300));
    let id = started(
        jobs.start(
            &broker(),
            NewJob::new("t").owner("ann"),
            Limits::default(),
            |_| async { Ok(json!(1)) },
        )
        .await
        .unwrap(),
    );
    wait_for(&jobs, &id, "ann", Status::Done).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(jobs.status(&id, "ann").await.unwrap().is_none());
}

#[tokio::test]
async fn running_count_and_peek_read_without_starting_anything() {
    let jobs = jobs(Duration::from_secs(60));
    let gate = Arc::new(Semaphore::new(0));
    let start = |owner: &'static str| {
        let (jobs, gate) = (jobs.clone(), gate.clone());
        async move {
            started(
                jobs.start(
                    &broker(),
                    NewJob::new("t").owner(owner),
                    Limits::default(),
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
    assert_eq!(jobs.running_count("t", None).await.unwrap(), 0);
    assert_eq!(
        jobs.peek("t", Some("ann"), LIMITS).await.unwrap(),
        Admission::Created
    );
    start("ann").await;
    start("bob").await;
    assert_eq!(jobs.running_count("t", None).await.unwrap(), 2);
    assert_eq!(jobs.running_count("t", Some("ann")).await.unwrap(), 1);
    assert_eq!(jobs.running_count("other", None).await.unwrap(), 0);
    assert_eq!(
        jobs.peek("t", Some("ann"), LIMITS).await.unwrap(),
        Admission::OwnerBusy
    );
    assert_eq!(
        jobs.peek("t", Some("cat"), LIMITS).await.unwrap(),
        Admission::AtCapacity
    );
    let roomy = Limits::new().per_owner(2).per_kind(3);
    assert_eq!(
        jobs.peek("t", Some("ann"), roomy).await.unwrap(),
        Admission::Created
    );
    assert_eq!(
        jobs.running_count("t", None).await.unwrap(),
        2,
        "peek started nothing"
    );
    gate.add_permits(10);
    for _ in 0..100 {
        if jobs.running_count("t", None).await.unwrap() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the jobs never finished");
}

fn cluster_node(id: &str, jobs: &Jobs, with_service: bool) -> ServiceBroker {
    let mut builder = ServiceBroker::builder()
        .namespace("jobs-lost-node")
        .node_id(id)
        .transporter(Fake::new())
        .heartbeat_interval(Duration::from_millis(100))
        .heartbeat_timeout(Duration::from_millis(300));
    if with_service {
        builder = builder.service(jobs.service());
    }
    builder.build()
}

#[tokio::test]
async fn the_jobs_of_a_node_that_left_are_failed_by_the_nodes_that_stay_with_their_meta() {
    let store = Arc::new(MemoryJobStore::new());
    let lost = Arc::new(std::sync::Mutex::new(Vec::<(
        String,
        moleculer_rs_core::Value,
    )>::new()));
    let log = lost.clone();
    let stay = Jobs::new(store.clone()).on_orphans(move |jobs| {
        let log = log.clone();
        async move {
            log.lock()
                .unwrap()
                .extend(jobs.into_iter().map(|j| (j.id, j.meta)));
        }
    });
    // The node that leaves does not wait for its jobs: no service, so its stop does not fail them.
    let leaving = Jobs::new(store.clone());
    let (a, b) = (
        cluster_node("a", &leaving, false),
        cluster_node("b", &stay, true),
    );
    a.start().await.unwrap();
    b.start().await.unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let g = gate.clone();
    let id = started(
        leaving
            .start(
                &a,
                NewJob::new("t").owner("ann").meta(json!({ "quota": 3 })),
                Limits::default(),
                move |_| async move {
                    let _ = g.acquire().await;
                    Ok(json!(null))
                },
            )
            .await
            .unwrap(),
    );
    assert_eq!(
        stay.status(&id, "ann").await.unwrap().unwrap().status,
        Status::Running
    );
    assert_eq!(
        stay.status(&id, "ann").await.unwrap().unwrap().meta,
        json!({ "quota": 3 })
    );
    a.stop().await.unwrap();
    wait_for(&stay, &id, "ann", Status::Failed).await;
    let job = stay.status(&id, "ann").await.unwrap().unwrap();
    assert_eq!(job.error.unwrap().code, "JOB_NODE_STOPPED");
    assert_eq!(stay.running_count("t", None).await.unwrap(), 0);
    assert_eq!(
        lost.lock().unwrap().clone(),
        vec![(id, json!({ "quota": 3 }))]
    );
    b.stop().await.unwrap();
}

#[tokio::test]
async fn failing_the_jobs_of_lost_nodes_can_be_turned_off() {
    let store = Arc::new(MemoryJobStore::new());
    let stay = Jobs::new(store.clone()).fail_jobs_of_lost_nodes(false);
    let leaving = Jobs::new(store.clone());
    let (a, b) = (
        cluster_node("a2", &leaving, false),
        cluster_node("b2", &stay, true),
    );
    a.start().await.unwrap();
    b.start().await.unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let g = gate.clone();
    let id = started(
        leaving
            .start(
                &a,
                NewJob::new("t").owner("ann"),
                Limits::default(),
                move |_| async move {
                    let _ = g.acquire().await;
                    Ok(json!(null))
                },
            )
            .await
            .unwrap(),
    );
    a.stop().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        stay.status(&id, "ann").await.unwrap().unwrap().status,
        Status::Running
    );
    b.stop().await.unwrap();
}

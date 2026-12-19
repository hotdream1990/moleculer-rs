//! Background jobs over the in-memory store. No service is needed.
use std::{sync::Arc, time::Duration};

use moleculer_rs_core::{Error, ServiceBroker, json};
use moleculer_rs_jobs::{Jobs, Limits, MemoryJobStore, Start, Status};
use tokio::sync::Semaphore;

const LIMITS: Limits = Limits {
    per_owner: Some(1),
    per_kind: Some(2),
};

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
            "t",
            "ann",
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
        jobs.start(&b, "t", "ann", LIMITS, hold(gate.clone()))
            .await
            .unwrap(),
    );
    assert_eq!(
        jobs.start(&b, "t", "ann", LIMITS, hold(gate.clone()))
            .await
            .unwrap(),
        Start::OwnerBusy
    );
    started(
        jobs.start(&b, "t", "bob", LIMITS, hold(gate.clone()))
            .await
            .unwrap(),
    );
    assert_eq!(
        jobs.start(&b, "t", "cy", LIMITS, hold(gate.clone()))
            .await
            .unwrap(),
        Start::AtCapacity
    );
    started(
        jobs.start(&b, "other", "cy", LIMITS, hold(gate.clone()))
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
        jobs.start(&b, "t", "ann", Limits::default(), |_| async {
            Err(Error::client("video too long", "VIDEO_TOO_LONG"))
        })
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
        jobs.start(&b, "t", "ann", Limits::default(), |_| async {
            if true {
                panic!("boom");
            }
            Ok(json!(1))
        })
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
        jobs.start(&broker(), "t", "ann", Limits::default(), |_| async {
            Ok(json!(1))
        })
        .await
        .unwrap(),
    );
    wait_for(&jobs, &id, "ann", Status::Done).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(jobs.status(&id, "ann").await.unwrap().is_none());
}

//! Cron jobs on a real broker. No service is needed.
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use moleculer_rs_core::{Error, Service, ServiceBroker};
use moleculer_rs_cron::{Cron, CronLock, Job, LockFuture};

async fn sleep(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

fn node(id: &str, cron: Cron) -> ServiceBroker {
    ServiceBroker::builder()
        .node_id(id)
        .service(Service::new("jobs").mixin(cron.service()))
        .build()
}

#[tokio::test]
async fn a_bad_expression_is_an_error() {
    assert!(Job::at("x", "not a cron", |_b| async { Ok(()) }).is_err());
    assert!(Job::at("x", "*/5 * * * * *", |_b| async { Ok(()) }).is_ok());
}

#[tokio::test]
async fn run_on_start_runs_once_and_an_interval_waits_for_its_period() {
    let (boot, tick) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (b, t) = (boot.clone(), tick.clone());
    let cron = Cron::new()
        .job(
            Job::every("boot", Duration::from_secs(3600), move |_b| {
                let b = b.clone();
                async move {
                    b.fetch_add(1, SeqCst);
                    Ok(())
                }
            })
            .run_on_start(),
        )
        .job(Job::every("tick", Duration::from_millis(400), move |_b| {
            let t = t.clone();
            async move {
                t.fetch_add(1, SeqCst);
                Ok(())
            }
        }));
    let broker = node("c1", cron);
    broker.start().await.unwrap();
    sleep(50).await;
    assert_eq!(boot.load(SeqCst), 1, "run_on_start runs once at start");
    assert_eq!(tick.load(SeqCst), 0, "an interval job waits for its period");
    sleep(1300).await;
    broker.stop().await.unwrap();
    let ticks = tick.load(SeqCst);
    assert!(
        (2..=5).contains(&ticks),
        "400 ms job ran {ticks} times in 1.35 s"
    );
    assert_eq!(boot.load(SeqCst), 1);
}

#[tokio::test]
async fn a_panic_and_an_error_do_not_stop_a_job() {
    let runs = Arc::new(AtomicUsize::new(0));
    let r = runs.clone();
    let cron = Cron::new().job(Job::every("flaky", Duration::from_millis(50), move |_b| {
        let r = r.clone();
        async move {
            match r.fetch_add(1, SeqCst) {
                0 => panic!("first run panics"),
                1 => Err(Error::client("second run fails", "BAD")),
                _ => Ok(()),
            }
        }
    }));
    let broker = node("c2", cron);
    broker.start().await.unwrap();
    sleep(700).await;
    broker.stop().await.unwrap();
    assert!(
        runs.load(SeqCst) >= 4,
        "job ran {} times",
        runs.load(SeqCst)
    );
}

#[tokio::test]
async fn stop_waits_for_the_run_in_progress_and_nothing_runs_after() {
    let (started, done) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (s, d) = (started.clone(), done.clone());
    let cron = Cron::new().job(Job::every("slow", Duration::from_millis(50), move |_b| {
        let (s, d) = (s.clone(), d.clone());
        async move {
            s.fetch_add(1, SeqCst);
            sleep(600).await;
            d.fetch_add(1, SeqCst);
            Ok(())
        }
    }));
    let broker = node("c3", cron);
    broker.start().await.unwrap();
    sleep(250).await;
    assert!(started.load(SeqCst) >= 1);
    assert_eq!(done.load(SeqCst), 0, "the first run is still going");
    broker.stop().await.unwrap();
    assert_eq!(
        started.load(SeqCst),
        done.load(SeqCst),
        "stop waited for every run it had started"
    );
    let frozen = started.load(SeqCst);
    sleep(300).await;
    assert_eq!(started.load(SeqCst), frozen, "no run after stop");
}

/// One lock for two nodes that remembers who asked for what.
#[derive(Default)]
struct Recording {
    claims: Mutex<HashMap<(String, u64), (usize, usize)>>,
}

impl CronLock for Recording {
    fn claim<'a>(
        &'a self,
        job: &'a str,
        slot: u64,
    ) -> LockFuture<'a, moleculer_rs_core::Result<bool>> {
        let mut claims = self.claims.lock().unwrap();
        let entry = claims.entry((job.to_owned(), slot)).or_default();
        entry.0 += 1;
        let won = entry.0 == 1;
        entry.1 += usize::from(won);
        Box::pin(async move { Ok(won) })
    }
}

#[tokio::test]
async fn with_a_lock_a_slot_runs_on_one_node_only() {
    let lock = Arc::new(Recording::default());
    let runs = Arc::new(AtomicUsize::new(0));
    let mut brokers = vec![];
    for id in ["n1", "n2"] {
        let r = runs.clone();
        let cron = Cron::new().lock(lock.clone()).job(
            Job::at("once", "*/1 * * * * *", move |_b| {
                let r = r.clone();
                async move {
                    r.fetch_add(1, SeqCst);
                    Ok(())
                }
            })
            .unwrap(),
        );
        let broker = node(id, cron);
        broker.start().await.unwrap();
        brokers.push(broker);
    }
    sleep(2600).await;
    for broker in &brokers {
        broker.stop().await.unwrap();
    }
    let claims = lock.claims.lock().unwrap();
    let wins: usize = claims.values().map(|c| c.1).sum();
    assert!(wins >= 1, "no slot ran");
    assert!(claims.values().all(|c| c.1 == 1), "a slot was won twice");
    assert!(
        claims.values().any(|c| c.0 == 2),
        "both nodes never asked for the same slot"
    );
    assert_eq!(
        runs.load(SeqCst),
        wins,
        "a job ran only when its node won the slot"
    );
}

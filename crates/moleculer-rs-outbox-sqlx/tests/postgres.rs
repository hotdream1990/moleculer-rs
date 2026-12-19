//! The outbox against a real Postgres. Ignored until `TEST_DATABASE_URL` is set; see
//! `tests/README.md`.
use std::{
    collections::HashSet,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use moleculer_rs_core::{Context, Error, Event, Service, ServiceBroker, json};
use moleculer_rs_outbox_sqlx::{Delivery, Outbox, Worker};
use moleculer_rs_sqlx::{Pg, PgOptions, sqlx};

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md")
}

async fn sleep(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

/// An open pool and an empty outbox table of the test's own.
async fn setup(table: &str) -> (Pg, Outbox) {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    sqlx::query(&format!("DROP TABLE IF EXISTS {table}"))
        .execute(&pg.pool().unwrap())
        .await
        .unwrap();
    let outbox = Outbox::new(pg.clone()).table(table);
    outbox.ensure_table().await.unwrap();
    outbox.ensure_table().await.unwrap();
    (pg, outbox)
}

async fn count(pg: &Pg, table: &str, filter: &str) -> i64 {
    sqlx::query_scalar(&format!("SELECT count(*) FROM {table} WHERE {filter}"))
        .fetch_one(&pg.pool().unwrap())
        .await
        .unwrap()
}

async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..200 {
        if check().await {
            return;
        }
        sleep(50).await;
    }
    panic!("never became true: {what}");
}

#[derive(Default, Clone)]
struct Calls {
    mail: Arc<AtomicUsize>,
    boom: Arc<AtomicUsize>,
    skip: Arc<AtomicUsize>,
    events: Arc<AtomicUsize>,
    seen: Arc<Mutex<Vec<i64>>>,
}

fn worker(outbox: &Outbox, calls: &Calls) -> Worker {
    let (mail, boom, skip, seen) = (
        calls.mail.clone(),
        calls.boom.clone(),
        calls.skip.clone(),
        calls.seen.clone(),
    );
    outbox
        .worker()
        .poll(Duration::from_millis(100))
        .batch(5)
        .retry([Duration::from_millis(100), Duration::from_millis(100)])
        .topic("mail", move |msg, _| {
            let (mail, seen) = (mail.clone(), seen.clone());
            async move {
                sleep(10).await;
                mail.fetch_add(1, SeqCst);
                seen.lock().unwrap().push(msg.id);
                Ok(Delivery::Sent)
            }
        })
        .topic("boom", move |msg, _| {
            let boom = boom.clone();
            async move {
                boom.fetch_add(1, SeqCst);
                if msg.attempt < 3 {
                    Err(Error::client("not yet", "NOPE"))
                } else {
                    Ok(Delivery::Sent)
                }
            }
        })
        .topic("dead", |_, _| async {
            Err(Error::client("always fails", "NOPE"))
        })
        .topic("panic", |_, _| async {
            if true {
                panic!("handler panics");
            }
            Ok(Delivery::Sent)
        })
        .topic("skip", move |_, _| {
            let skip = skip.clone();
            async move {
                skip.fetch_add(1, SeqCst);
                Ok(Delivery::Skip("expired".into()))
            }
        })
        .topic("refuse", |_, _| async {
            Ok(Delivery::Fail("no such recipient".into()))
        })
}

fn node(id: &str, worker: Worker, calls: &Calls) -> ServiceBroker {
    let events = calls.events.clone();
    let listener =
        Service::new("listener").event(Event::new("course.created", move |ctx: Context| {
            assert_eq!(ctx.params["id"], 1);
            events.fetch_add(1, SeqCst);
            async { Ok(()) }
        }));
    ServiceBroker::builder()
        .node_id(id)
        .service(Service::new("outbox").mixin(worker.service()))
        .service(listener)
        .build()
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_message_is_stored_with_its_transaction_or_not_at_all() {
    let (pg, outbox) = setup("t_outbox_tx").await;
    let mut tx = pg.begin().await.unwrap();
    outbox
        .enqueue(&mut *tx, "mail", json!({"to": "a"}))
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(count(&pg, "t_outbox_tx", "true").await, 0);
    let mut tx = pg.begin().await.unwrap();
    let id = outbox
        .enqueue(&mut *tx, "mail", json!({"to": "b"}))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        count(
            &pg,
            "t_outbox_tx",
            &format!("id = {id} AND status = 'pending' AND attempts = 0")
        )
        .await,
        1
    );
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_worker_sends_retries_fails_skips_emits_and_survives_a_panic() {
    let (pg, outbox) = setup("t_outbox_worker").await;
    let calls = Calls::default();
    let broker = node("outbox-1", worker(&outbox, &calls).emit_events(), &calls);
    broker.start().await.unwrap();
    let pool = pg.pool().unwrap();
    for _ in 0..3 {
        outbox.enqueue(&pool, "mail", json!({})).await.unwrap();
    }
    for topic in ["boom", "dead", "panic", "skip", "refuse", "course.created"] {
        outbox
            .enqueue(&pool, topic, json!({"id": 1}))
            .await
            .unwrap();
    }
    let delayed = outbox
        .enqueue_after(&pool, "mail", json!({}), Duration::from_millis(1500))
        .await
        .unwrap();
    let t = "t_outbox_worker";
    eventually("everything is handled", || async {
        count(&pg, t, "status IN ('pending', 'sending')").await == 1
    })
    .await;
    assert_eq!(
        count(
            &pg,
            t,
            &format!("id = {delayed} AND status = 'pending' AND attempts = 0")
        )
        .await,
        1,
        "a delayed message waits"
    );
    assert_eq!(count(&pg, t, "topic = 'mail' AND status = 'sent'").await, 3);
    assert_eq!(
        count(
            &pg,
            t,
            "topic = 'boom' AND status = 'sent' AND attempts = 3"
        )
        .await,
        1,
        "ok on its third attempt"
    );
    assert_eq!(calls.boom.load(SeqCst), 3);
    assert_eq!(count(&pg, t, "topic = 'dead' AND status = 'failed' AND attempts = 3 AND last_error = 'always fails' AND finished_at IS NOT NULL").await, 1);
    assert_eq!(
        count(&pg, t, "topic = 'panic' AND status = 'failed'").await,
        1,
        "a panicking handler fails the message, not the worker"
    );
    assert_eq!(
        count(
            &pg,
            t,
            "topic = 'skip' AND status = 'skipped' AND last_error = 'expired'"
        )
        .await,
        1
    );
    assert_eq!(count(&pg, t, "topic = 'refuse' AND status = 'failed' AND attempts = 1 AND last_error = 'no such recipient'").await, 1, "Delivery::Fail is not retried");
    assert_eq!(
        count(&pg, t, "topic = 'course.created' AND status = 'sent'").await,
        1
    );
    assert_eq!(
        calls.events.load(SeqCst),
        1,
        "a topic with no handler is emitted as an event"
    );
    eventually("the delayed message is sent", || async {
        count(&pg, t, &format!("id = {delayed} AND status = 'sent'")).await == 1
    })
    .await;
    broker.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn requeue_brings_back_failed_and_skipped_messages_within_its_window() {
    let (pg, outbox) = setup("t_outbox_requeue").await;
    let calls = Calls::default();
    let broker = node("outbox-2", worker(&outbox, &calls), &calls);
    broker.start().await.unwrap();
    let pool = pg.pool().unwrap();
    outbox.enqueue(&pool, "skip", json!({})).await.unwrap();
    outbox.enqueue(&pool, "dead", json!({})).await.unwrap();
    let t = "t_outbox_requeue";
    eventually("both are finished", || async {
        count(&pg, t, "status IN ('skipped', 'failed')").await == 2
    })
    .await;
    sleep(50).await;
    assert_eq!(
        outbox
            .requeue(None, None, Duration::from_millis(1))
            .await
            .unwrap(),
        0,
        "older than the window"
    );
    assert_eq!(
        outbox
            .requeue(None, Some("skip"), Duration::from_secs(3600))
            .await
            .unwrap(),
        1
    );
    eventually("the handler ran again", || async {
        calls.skip.load(SeqCst) == 2
    })
    .await;
    assert_eq!(
        outbox
            .requeue(None, Some("dead"), Duration::from_secs(3600))
            .await
            .unwrap(),
        1
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn two_nodes_on_one_table_handle_each_message_once() {
    let (pg, outbox) = setup("t_outbox_nodes").await;
    let (c1, seen) = (Calls::default(), Arc::new(Mutex::new(vec![])));
    let c1 = Calls {
        seen: seen.clone(),
        ..c1
    };
    let c2 = Calls {
        seen: seen.clone(),
        ..Calls::default()
    };
    let (b1, b2) = (
        node("outbox-3a", worker(&outbox, &c1), &c1),
        node("outbox-3b", worker(&outbox, &c2), &c2),
    );
    b1.start().await.unwrap();
    b2.start().await.unwrap();
    for i in 0..40 {
        outbox
            .enqueue(&pg.pool().unwrap(), "mail", json!({"i": i}))
            .await
            .unwrap();
    }
    eventually("all 40 are sent", || async {
        count(&pg, "t_outbox_nodes", "status = 'sent'").await == 40
    })
    .await;
    let seen = seen.lock().unwrap().clone();
    let unique: HashSet<_> = seen.iter().collect();
    assert_eq!(
        (seen.len(), unique.len()),
        (40, 40),
        "a message was handled twice"
    );
    b1.stop().await.unwrap();
    b2.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_stuck_message_is_recovered_finished_ones_are_swept_and_stop_waits_for_a_handler() {
    let (pg, outbox) = setup("t_outbox_stop").await;
    let pool = pg.pool().unwrap();
    let t = "t_outbox_stop";
    outbox.enqueue(&pool, "other", json!({})).await.unwrap();
    let stuck = outbox.enqueue(&pool, "mail", json!({})).await.unwrap();
    sqlx::query(&format!("UPDATE {t} SET status = 'sending', next_attempt_at = now() - interval '10 minutes' WHERE id = $1")).bind(stuck).execute(&pool).await.unwrap();
    let calls = Calls::default();
    let slow = worker(&outbox, &calls)
        .topic("slow", |_, _| async {
            sleep(600).await;
            Ok(Delivery::Sent)
        })
        .poll(Duration::from_millis(20))
        .stuck_after(Duration::from_secs(60))
        .keep(Duration::from_millis(1));
    let broker = node("outbox-4", slow, &calls);
    broker.start().await.unwrap();
    eventually("the stuck message was delivered", || async {
        calls.mail.load(SeqCst) == 1
    })
    .await;
    assert_eq!(
        count(
            &pg,
            t,
            "topic = 'other' AND status = 'pending' AND attempts = 0"
        )
        .await,
        1,
        "a topic without a handler is left alone"
    );
    eventually("sent rows are swept", || async {
        count(&pg, t, "status = 'sent'").await == 0
    })
    .await;
    let slow_id = outbox.enqueue(&pool, "slow", json!({})).await.unwrap();
    eventually("the slow handler is running", || async {
        count(&pg, t, &format!("id = {slow_id} AND status = 'sending'")).await == 1
    })
    .await;
    let started = Instant::now();
    broker.stop().await.unwrap();
    assert!(
        started.elapsed() >= Duration::from_millis(150),
        "stop did not wait: {:?}",
        started.elapsed()
    );
    let reader = Pg::new(PgOptions::new(url()));
    reader.connect().await.unwrap();
    let recorded = count(&reader, t, &format!("id = {slow_id} AND status = 'sent'")).await;
    assert_eq!(
        recorded, 1,
        "the handler in flight finished and its result was recorded"
    );
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn nodes_that_start_together_can_all_create_the_table() {
    let (pg, _) = setup("t_outbox_race").await;
    sqlx::query("DROP TABLE t_outbox_race")
        .execute(&pg.pool().unwrap())
        .await
        .unwrap();
    let outbox = Outbox::new(pg.clone()).table("t_outbox_race");
    let creations: Vec<_> = (0..8)
        .map(|_| {
            let outbox = outbox.clone();
            tokio::spawn(async move { outbox.ensure_table().await })
        })
        .collect();
    for creation in creations {
        creation.await.unwrap().unwrap();
    }
}

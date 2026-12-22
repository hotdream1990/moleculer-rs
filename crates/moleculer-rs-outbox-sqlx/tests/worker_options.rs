//! What the worker and the requeue can be told, over a table like the one of an app: uuid ids,
//! flat columns. Ignored until `TEST_DATABASE_URL` is set; see `tests/README.md`.
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use moleculer_rs_core::{Service, ServiceBroker};
use moleculer_rs_outbox_sqlx::{Clear, Delivery, Requeue, Worker};
use moleculer_rs_sqlx::{Pg, sqlx};
use sqlx::Row;

mod common;
use common::{count, eventually, flat_table, insert_mail, sleep};

/// Empties a `NOT NULL` text column of the flat table.
fn empty(column: &str) -> Clear {
    Clear::to(column, "''")
}

fn broker(id: &str, worker: Worker) -> ServiceBroker {
    ServiceBroker::builder()
        .node_id(id)
        .service(Service::new("outbox").mixin(worker.service()))
        .build()
}

/// `(status, attempts, last_error, html_body, text_body)` of a mail.
async fn state(pg: &Pg, table: &str, id: &str) -> (String, i32, Option<String>, String, String) {
    let sql = format!(
        "SELECT status, attempts, last_error, html_body, text_body FROM {table} WHERE id = $1::uuid"
    );
    let r = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(id)
        .fetch_one(&pg.pool().unwrap())
        .await
        .unwrap();
    (
        r.get("status"),
        r.get("attempts"),
        r.get("last_error"),
        r.get("html_body"),
        r.get("text_body"),
    )
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn topics_nobody_handles_are_reported_and_a_default_topic_takes_them() {
    let table = "t_outbox_unhandled";
    let (pg, outbox) = flat_table(table).await;
    let seen = Arc::new(Mutex::new(Vec::<(String, &'static str)>::new()));
    let tagged = |tag: &'static str, log: Arc<Mutex<Vec<(String, &'static str)>>>| {
        move |msg: moleculer_rs_outbox_sqlx::Message, _| {
            let log = log.clone();
            async move {
                log.lock().unwrap().push((msg.topic, tag));
                Ok(Delivery::sent())
            }
        }
    };
    let welcome = insert_mail(&pg, table, "welcome").await;
    let (a1, a2, b1) = (
        insert_mail(&pg, table, "other_a").await,
        insert_mail(&pg, table, "other_a").await,
        insert_mail(&pg, table, "other_b").await,
    );

    // Only `welcome` has a handler.
    let first = outbox
        .worker()
        .poll(Duration::from_millis(50))
        .topic("welcome", tagged("own", seen.clone()));
    let node = broker("unhandled-1", first.clone());
    node.start().await.unwrap();
    eventually("welcome is sent", || async {
        state(&pg, table, &welcome).await.0 == "sent"
    })
    .await;
    sleep(300).await;
    assert_eq!(
        first.unhandled_topics().await.unwrap(),
        vec![("other_a".to_owned(), 2), ("other_b".to_owned(), 1)]
    );
    for id in [&a1, &a2, &b1] {
        let (status, attempts, ..) = state(&pg, table, id).await;
        assert_eq!(
            (status.as_str(), attempts),
            ("pending", 0),
            "not taken, not counted"
        );
    }
    node.stop().await.unwrap();

    // With a default topic nothing is left over, and the own handler still wins for its topic.
    let second = outbox
        .worker()
        .poll(Duration::from_millis(50))
        .topic("welcome", tagged("own", seen.clone()))
        .default_topic(tagged("default", seen.clone()));
    assert!(second.unhandled_topics().await.unwrap().is_empty());
    let node = broker("unhandled-2", second);
    node.start().await.unwrap();
    let welcome2 = insert_mail(&pg, table, "welcome").await;
    eventually("every mail is sent", || async {
        count(&pg, table, "status = 'sent'").await == 5
    })
    .await;
    let mut log = seen.lock().unwrap().clone();
    log.sort();
    assert_eq!(
        log,
        vec![
            ("other_a".to_owned(), "default"),
            ("other_a".to_owned(), "default"),
            ("other_b".to_owned(), "default"),
            ("welcome".to_owned(), "own"),
            ("welcome".to_owned(), "own"),
        ]
    );
    assert_eq!(state(&pg, table, &welcome2).await.0, "sent");
    node.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_handler_empties_chosen_columns_in_the_same_update_that_marks_the_message() {
    let table = "t_outbox_blank";
    let (pg, outbox) = flat_table(table).await;
    let pool = pg.pool().unwrap();
    // Every update of a row is logged as the row is after it: a mail marked in one statement and
    // emptied in another would show up as a row with the new status and a body.
    for sql in [
        format!("DROP TABLE IF EXISTS {table}_log"),
        format!("DROP FUNCTION IF EXISTS {table}_log() CASCADE"),
        format!("CREATE TABLE {table}_log (id uuid, status text, html_body text, text_body text)"),
        format!(
            "CREATE FUNCTION {table}_log() RETURNS trigger AS $$ BEGIN
               INSERT INTO {table}_log VALUES (NEW.id, NEW.status, NEW.html_body, NEW.text_body);
               RETURN NEW; END $$ LANGUAGE plpgsql"
        ),
        format!(
            "CREATE TRIGGER {table}_log AFTER UPDATE ON {table}
             FOR EACH ROW EXECUTE FUNCTION {table}_log()"
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&pool)
            .await
            .unwrap();
    }
    let mut ids = std::collections::HashMap::new();
    for topic in [
        "sent_blank",
        "skip_blank",
        "fail_blank",
        "sent_plain",
        "skip_plain",
    ] {
        ids.insert(topic, insert_mail(&pg, table, topic).await);
    }
    let worker = outbox
        .worker()
        .poll(Duration::from_millis(50))
        .clear_on_skip([empty("html_body")])
        .topic("sent_blank", |_, _| async {
            Ok(Delivery::sent().clear([empty("html_body")]))
        })
        .topic("skip_blank", |_, _| async {
            Ok(Delivery::skip("expired").clear([empty("text_body")]))
        })
        .topic("fail_blank", |_, _| async {
            Ok(Delivery::fail("no mailbox")
                .clear([empty("html_body")])
                .clear([empty("text_body")]))
        })
        .topic("sent_plain", |_, _| async { Ok(Delivery::sent()) })
        .topic("skip_plain", |_, _| async { Ok(Delivery::skip("expired")) });
    let node = broker("blank-1", worker);
    node.start().await.unwrap();
    eventually("every mail settled", || async {
        count(&pg, table, "status IN ('sent','skipped','failed')").await == 5
    })
    .await;
    let bodies = |topic: &str| {
        let (pg, id) = (pg.clone(), ids[topic].clone());
        async move {
            let (status, _, _, html, text) = state(&pg, table, &id).await;
            (status, html, text)
        }
    };
    let (full_html, full_text) = ("<p>hi</p>".to_owned(), "hi".to_owned());
    let none = String::new();
    assert_eq!(
        bodies("sent_blank").await,
        ("sent".into(), none.clone(), full_text.clone())
    );
    // A skipped mail loses what the handler says and what `clear_on_skip` says.
    assert_eq!(
        bodies("skip_blank").await,
        ("skipped".into(), none.clone(), none.clone())
    );
    assert_eq!(
        bodies("fail_blank").await,
        ("failed".into(), none.clone(), none.clone())
    );
    assert_eq!(
        bodies("sent_plain").await,
        ("sent".into(), full_html.clone(), full_text.clone())
    );
    assert_eq!(
        bodies("skip_plain").await,
        ("skipped".into(), none.clone(), full_text.clone())
    );
    for topic in ["sent_blank", "skip_blank", "fail_blank"] {
        let leaked: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {table}_log WHERE id = $1::uuid
               AND status IN ('sent','skipped','failed') AND (html_body <> '' AND text_body <> '')"
        )))
        .bind(&ids[topic])
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(leaked, 0, "{topic}: marked with both bodies still there");
    }
    let marked: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {table}_log WHERE id = $1::uuid AND status = 'sent' AND html_body = ''"
    )))
    .bind(&ids["sent_blank"])
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(marked, 1, "sent and emptied by one statement");
    node.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn claim_where_takes_only_matching_rows_and_leaves_the_others_untouched() {
    let table = "t_outbox_claim_where";
    let (pg, outbox) = flat_table(table).await;
    let ok = insert_mail(&pg, table, "welcome").await;
    let blocked = insert_mail(&pg, table, "welcome").await;
    let held = insert_mail(&pg, table, "welcome").await;
    let pool = pg.pool().unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET to_email = 'x@blocked.test' WHERE id = $1::uuid"
    )))
    .bind(&blocked)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET subject = 'hold' WHERE id = $1::uuid"
    )))
    .bind(&held)
    .execute(&pool)
    .await
    .unwrap();
    let worker = outbox
        .worker()
        .poll(Duration::from_millis(50))
        .claim_where("o.to_email NOT LIKE '%@blocked.test'")
        .claim_where("o.subject <> 'hold'")
        .topic("welcome", |_, _| async { Ok(Delivery::sent()) });
    let node = broker("claim-where-1", worker);
    node.start().await.unwrap();
    eventually("the matching mail is sent", || async {
        state(&pg, table, &ok).await.0 == "sent"
    })
    .await;
    sleep(400).await;
    for id in [&blocked, &held] {
        let (status, attempts, ..) = state(&pg, table, id).await;
        assert_eq!(
            (status.as_str(), attempts),
            ("pending", 0),
            "left as it was"
        );
    }
    node.stop().await.unwrap();

    // Another worker, with another condition, takes what the first left.
    let worker = outbox
        .worker()
        .poll(Duration::from_millis(50))
        .claim_where("o.subject = 'hold'")
        .topic("welcome", |_, _| async { Ok(Delivery::sent()) });
    let node = broker("claim-where-2", worker);
    node.start().await.unwrap();
    eventually("the held mail is sent", || async {
        state(&pg, table, &held).await.0 == "sent"
    })
    .await;
    assert_eq!(state(&pg, table, &blocked).await.0, "pending");
    node.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn no_sweep_keeps_finished_messages_that_the_sweep_would_delete() {
    let (control, kept) = ("t_outbox_sweep_control", "t_outbox_no_sweep");
    let mut brokers = Vec::new();
    let mut pgs = Vec::new();
    for (table, no_sweep) in [(control, false), (kept, true)] {
        let (pg, outbox) = flat_table(table).await;
        for status in ["sent", "skipped"] {
            let id = insert_mail(&pg, table, "none").await;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {table} SET status = $2, created_at = now() - interval '1 hour',
                   sent_at = CASE WHEN $2 = 'sent' THEN now() - interval '1 hour' END
                 WHERE id = $1::uuid"
            )))
            .bind(&id)
            .bind(status)
            .execute(&pg.pool().unwrap())
            .await
            .unwrap();
        }
        // It runs every few ms, so that it reaches its sweep (every 100 runs) soon.
        let worker = outbox.worker().poll(Duration::from_millis(5));
        let worker = if no_sweep {
            worker.no_sweep()
        } else {
            worker.keep(Duration::from_secs(60))
        };
        let node = broker(table, worker);
        node.start().await.unwrap();
        brokers.push(node);
        pgs.push((table, pg));
    }
    // The control proves the sweep ran; the other table has been through the same runs.
    eventually("the control is swept", || async {
        count(&pgs[0].1, control, "status IN ('sent','skipped')").await == 0
    })
    .await;
    sleep(500).await;
    assert_eq!(
        count(&pgs[1].1, kept, "status IN ('sent','skipped')").await,
        2
    );
    for node in brokers {
        node.stop().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn requeue_where_filters_by_other_columns_and_can_take_pending_tried_messages() {
    let table = "t_outbox_requeue_where";
    let (pg, outbox) = flat_table(table).await;
    let pool = pg.pool().unwrap();
    let (ta, tb) = (
        "11111111-1111-1111-1111-111111111111",
        "22222222-2222-2222-2222-222222222222",
    );
    let mut ids = Vec::new();
    for _ in 0..5 {
        ids.push(insert_mail(&pg, table, "welcome").await);
    }
    let [r1, r2, r3, r4, r5] = <[String; 5]>::try_from(ids).unwrap();
    let put = |id: String,
               status: &'static str,
               attempts: i32,
               tenant: &'static str,
               subject: &'static str| {
        let (pool, table) = (pool.clone(), table);
        async move {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {table} SET status = $2, attempts = $3, tenant_id = $4::uuid, subject = $5,
                   last_error = CASE WHEN $2 = 'pending' THEN NULL ELSE 'x' END,
                   next_attempt_at = now() + interval '1 hour' WHERE id = $1::uuid"
            )))
            .bind(id)
            .bind(status)
            .bind(attempts)
            .bind(tenant)
            .bind(subject)
            .execute(&pool)
            .await
            .unwrap();
        }
    };
    put(r1.clone(), "failed", 3, ta, "Hello").await;
    put(r2.clone(), "skipped", 1, ta, "Other").await;
    put(r3.clone(), "failed", 3, tb, "Hello").await;
    put(r4.clone(), "pending", 2, ta, "Hello").await; // tried, waiting for its retry
    put(r5.clone(), "pending", 0, ta, "Hello").await; // never tried

    // The failed and skipped mails of tenant A.
    let day = Duration::from_secs(86_400);
    let n = outbox
        .requeue_where(Requeue::within(day).filter("o.tenant_id = $1::uuid", [ta]))
        .await
        .unwrap();
    assert_eq!(n, 2);
    for id in [&r1, &r2] {
        let (status, attempts, error, ..) = state(&pg, table, id).await;
        assert_eq!((status.as_str(), attempts, error), ("pending", 0, None));
    }
    assert_eq!(state(&pg, table, &r3).await.0, "failed", "tenant B is left");
    assert_eq!(
        state(&pg, table, &r4).await.1,
        2,
        "a pending mail is left by default"
    );

    // With the pending ones that were tried: r4 and the failed r1 (r2 is back to pending, untried).
    put(r1.clone(), "failed", 3, ta, "Hello").await;
    let n = outbox
        .requeue_where(
            Requeue::within(day)
                .include_pending_tried()
                .filter("o.tenant_id = $1::uuid", [ta]),
        )
        .await
        .unwrap();
    assert_eq!(n, 2);
    let (status, attempts, ..) = state(&pg, table, &r4).await;
    assert_eq!((status.as_str(), attempts), ("pending", 0));
    let due: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {table} WHERE id = $1::uuid AND next_attempt_at <= now()"
    )))
    .bind(&r4)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(due, 1, "due now, not at the end of its wait");

    // Two filters, each numbering its values from $1, and the id and topic narrowing.
    put(r1.clone(), "failed", 3, ta, "Hello").await;
    put(r2.clone(), "failed", 3, ta, "Other").await;
    put(r3.clone(), "failed", 3, tb, "Hello").await;
    let n = outbox
        .requeue_where(
            Requeue::within(day)
                .filter("o.tenant_id = $1::uuid", [ta])
                .filter(
                    "o.subject = $1 AND o.to_email = $2",
                    ["Hello", "a@example.com"],
                ),
        )
        .await
        .unwrap();
    assert_eq!(n, 1, "only r1: tenant A and subject Hello");
    assert_eq!(state(&pg, table, &r2).await.0, "failed");
    assert_eq!(state(&pg, table, &r3).await.0, "failed");
    put(r1.clone(), "failed", 3, ta, "Hello").await;
    let n = outbox
        .requeue_where(Requeue::within(day).id(r3.clone()).topic("other"))
        .await
        .unwrap();
    assert_eq!(n, 0, "the topic does not match");
    let n = outbox
        .requeue_where(Requeue::within(day).id(r3.clone()).topic("welcome"))
        .await
        .unwrap();
    assert_eq!(n, 1);

    // A filter with a different number of values than placeholders is an error, not a guess.
    assert!(
        outbox
            .requeue_where(Requeue::within(day).filter("o.subject = $2", ["x"]))
            .await
            .is_err()
    );
    assert!(
        outbox
            .requeue_where(Requeue::within(day).filter("o.subject = 'x'", ["unused"]))
            .await
            .is_err()
    );
    // And no values for a condition that needs none.
    outbox
        .requeue_where(Requeue::within(day).filter("o.tenant_id IS NULL", Vec::<String>::new()))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn skip_where_finishes_the_pending_messages_that_claim_where_would_leave_for_ever() {
    let table = "t_outbox_skip_where";
    let (pg, outbox) = flat_table(table).await;
    let pool = pg.pool().unwrap();
    let ok = insert_mail(&pg, table, "welcome").await;
    let expired = insert_mail(&pg, table, "welcome").await;
    let waiting = insert_mail(&pg, table, "welcome").await;
    let failed = insert_mail(&pg, table, "welcome").await;
    let other_topic = insert_mail(&pg, table, "other").await;
    for (id, status, attempts, topic) in [
        (&expired, "pending", 0, "welcome"),
        (&waiting, "pending", 2, "welcome"), // tried, waits for its retry
        (&failed, "failed", 6, "welcome"),
        (&other_topic, "pending", 0, "other"), // a topic this worker does not take
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET subject = 'expired', status = $2, attempts = $3, kind = $4,
               next_attempt_at = now() + interval '1 hour' WHERE id = $1::uuid"
        )))
        .bind(id)
        .bind(status)
        .bind(attempts)
        .bind(topic)
        .execute(&pool)
        .await
        .unwrap();
    }
    let worker = outbox
        .worker()
        .poll(Duration::from_millis(50))
        .claim_where("o.subject <> 'expired'")
        .skip_where("o.subject = 'expired'", "the link has expired")
        .clear_on_skip(["html_body", "text_body"].map(empty))
        .topic("welcome", |_, _| async { Ok(Delivery::sent()) });
    let node = broker("skip-where-1", worker);
    node.start().await.unwrap();
    eventually("the expired mails are skipped", || async {
        state(&pg, table, &expired).await.0 == "skipped"
            && state(&pg, table, &waiting).await.0 == "skipped"
    })
    .await;
    eventually("the valid mail is sent", || async {
        state(&pg, table, &ok).await.0 == "sent"
    })
    .await;

    for (id, attempts) in [(&expired, 0), (&waiting, 2)] {
        let (status, tried, error, html, text) = state(&pg, table, id).await;
        assert_eq!(status, "skipped");
        assert_eq!(tried, attempts, "attempts are left as they were");
        assert_eq!(error.as_deref(), Some("the link has expired"));
        assert_eq!((html.as_str(), text.as_str()), ("", ""), "bodies emptied");
    }
    let sent_at: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT sent_at::text FROM {table} WHERE id = $1::uuid"
    )))
    .bind(&expired)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(sent_at, None, "a skipped mail has no sent_at");
    let (status, _, _, html, _) = state(&pg, table, &failed).await;
    assert_eq!((status.as_str(), html.as_str()), ("failed", "<p>hi</p>"));
    let (status, attempts, error, html, _) = state(&pg, table, &other_topic).await;
    assert_eq!(
        (status.as_str(), attempts, error, html.as_str()),
        ("pending", 0, None, "<p>hi</p>"),
        "a message of a topic the worker does not take is not touched"
    );
    node.stop().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn requeue_any_age_takes_a_message_that_within_leaves_because_it_is_old() {
    let table = "t_outbox_requeue_any_age";
    let (pg, outbox) = flat_table(table).await;
    let pool = pg.pool().unwrap();
    let old = insert_mail(&pg, table, "welcome").await;
    let recent = insert_mail(&pg, table, "welcome").await;
    for (id, age) in [(&old, "10 years"), (&recent, "1 minute")] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET status = 'failed', attempts = 6, last_error = 'x',
               created_at = now() - $2::interval WHERE id = $1::uuid"
        )))
        .bind(id)
        .bind(age)
        .execute(&pool)
        .await
        .unwrap();
    }
    let day = Duration::from_secs(86_400);
    let n = outbox
        .requeue_where(Requeue::within(day).id(old.clone()))
        .await
        .unwrap();
    assert_eq!(n, 0, "an old message is outside the window");
    let n = outbox
        .requeue_where(Requeue::any_age().id(old.clone()))
        .await
        .unwrap();
    assert_eq!(n, 1);
    let (status, attempts, error, ..) = state(&pg, table, &old).await;
    assert_eq!((status.as_str(), attempts, error), ("pending", 0, None));
    assert_eq!(state(&pg, table, &recent).await.0, "failed", "not named");

    // Without an id, any age takes every failed message.
    let n = outbox.requeue_where(Requeue::any_age()).await.unwrap();
    assert_eq!(n, 1);
    assert_eq!(state(&pg, table, &recent).await.0, "pending");
}

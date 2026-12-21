//! Helpers shared by the Postgres tests of the outbox.
#![allow(dead_code)]

use std::{future::Future, time::Duration};

use moleculer_rs_outbox_sqlx::{Columns, IdType, Outbox};
use moleculer_rs_sqlx::{Pg, PgOptions, sqlx};

pub fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md")
}

pub async fn sleep(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

pub async fn count(pg: &Pg, table: &str, filter: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {table} WHERE {filter}"
    )))
    .fetch_one(&pg.pool().unwrap())
    .await
    .unwrap()
}

pub async fn eventually<F, Fut>(what: &str, mut check: F)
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

/// A table an app made itself: uuid ids, its own names, flat columns, `sent_at` only when sent.
pub async fn flat_table(table: &str) -> (Pg, Outbox) {
    let pg = Pg::new(PgOptions::new(url()));
    pg.connect().await.unwrap();
    let pool = pg.pool().unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {table} (
           id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
           tenant_id uuid,
           template_key text NOT NULL,
           to_email text NOT NULL, subject text NOT NULL,
           html_body text NOT NULL, text_body text NOT NULL,
           status text NOT NULL DEFAULT 'pending'
             CHECK (status IN ('pending','sending','sent','failed','skipped')),
           attempts integer NOT NULL DEFAULT 0,
           next_attempt_at timestamptz NOT NULL DEFAULT now(),
           sent_at timestamptz,
           last_error text,
           created_at timestamptz NOT NULL DEFAULT now()
         )"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let outbox = Outbox::new(pg.clone()).table(table).columns(
        Columns::new()
            .id_type(IdType::Uuid)
            .topic("template_key")
            .row_as_payload()
            .sent_at("sent_at"),
    );
    (pg, outbox)
}

pub async fn insert_mail(pg: &Pg, table: &str, template: &str) -> String {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {table} (template_key, to_email, subject, html_body, text_body)
         VALUES ($1, 'a@example.com', 'Hello', '<p>hi</p>', 'hi') RETURNING id::text"
    )))
    .bind(template)
    .fetch_one(&pg.pool().unwrap())
    .await
    .unwrap()
}

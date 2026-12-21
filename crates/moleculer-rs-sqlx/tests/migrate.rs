//! Migrations of sqlx run on a connection of the pool, against a real Postgres (see
//! tests/README.md).

use std::borrow::Cow;

use moleculer_rs_sqlx::{
    Pg, PgOptions,
    sqlx::{
        self,
        migrate::{Migration, MigrationType, Migrator},
    },
};

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("set TEST_DATABASE_URL, see tests/README.md")
}

#[tokio::test]
#[ignore = "needs Postgres, see tests/README.md"]
async fn a_migrator_runs_on_a_connection_of_the_pool() {
    let pg = Pg::new(PgOptions {
        // One connection, so the schema set below is the one the migrator sees.
        max_connections: 1,
        ..PgOptions::new(url())
    });
    pg.connect().await.unwrap();
    let mut conn = pg.acquire().await.unwrap();
    for sql in [
        "DROP SCHEMA IF EXISTS t_sqlx_migrate CASCADE",
        "CREATE SCHEMA t_sqlx_migrate",
        "SET search_path TO t_sqlx_migrate",
    ] {
        sqlx::query(sql).execute(&mut *conn).await.unwrap();
    }
    let migrator = Migrator {
        migrations: Cow::Owned(vec![Migration::new(
            1,
            Cow::Borrowed("create the table"),
            MigrationType::Simple,
            sqlx::SqlSafeStr::into_sql_str("CREATE TABLE t_sqlx_migrated (id int PRIMARY KEY)"),
            false,
        )]),
        ..Migrator::DEFAULT
    };

    migrator.run(&mut *conn).await.unwrap();
    // Again: nothing to do, and no error.
    migrator.run(&mut *conn).await.unwrap();

    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM t_sqlx_migrated")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(rows, 0);
    let applied: i64 = sqlx::query_scalar("SELECT count(*) FROM _sqlx_migrations")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(applied, 1);
    sqlx::query("DROP SCHEMA t_sqlx_migrate CASCADE")
        .execute(&mut *conn)
        .await
        .unwrap();
    drop(conn);
    pg.close().await;
}

//! Error mapping, filters and options. No database is needed.
use std::{
    borrow::Cow,
    error::Error as StdError,
    fmt,
    time::{Duration, Instant},
};

use moleculer_rs_sqlx::{
    Filter, Pg, PgOptions, db_error,
    sqlx::{
        self,
        error::{DatabaseError, ErrorKind},
    },
};

/// A database error with a chosen SQLSTATE and kind.
#[derive(Debug)]
struct Fake {
    state: &'static str,
    kind: ErrorKind,
}

impl fmt::Display for Fake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "relation \"secret_table\" went wrong ({})", self.state)
    }
}

impl StdError for Fake {}

impl DatabaseError for Fake {
    fn message(&self) -> &str {
        "relation \"secret_table\" went wrong"
    }
    fn code(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(self.state))
    }
    fn as_error(&self) -> &(dyn StdError + Send + Sync + 'static) {
        self
    }
    fn as_error_mut(&mut self) -> &mut (dyn StdError + Send + Sync + 'static) {
        self
    }
    fn into_error(self: Box<Self>) -> Box<dyn StdError + Send + Sync + 'static> {
        self
    }
    fn kind(&self) -> ErrorKind {
        match self.kind {
            ErrorKind::UniqueViolation => ErrorKind::UniqueViolation,
            ErrorKind::ForeignKeyViolation => ErrorKind::ForeignKeyViolation,
            ErrorKind::NotNullViolation => ErrorKind::NotNullViolation,
            ErrorKind::CheckViolation => ErrorKind::CheckViolation,
            _ => ErrorKind::Other,
        }
    }
}

fn database(state: &'static str, kind: ErrorKind) -> sqlx::Error {
    sqlx::Error::Database(Box::new(Fake { state, kind }))
}

#[test]
fn a_database_error_maps_to_a_stable_type() {
    // (error, code, type, retryable)
    let cases = [
        (
            database("23505", ErrorKind::UniqueViolation),
            409,
            "UNIQUE_VIOLATION",
            false,
        ),
        (
            database("23503", ErrorKind::ForeignKeyViolation),
            409,
            "FOREIGN_KEY_VIOLATION",
            false,
        ),
        (
            database("23502", ErrorKind::NotNullViolation),
            400,
            "CONSTRAINT_VIOLATION",
            false,
        ),
        (
            database("23514", ErrorKind::CheckViolation),
            400,
            "CONSTRAINT_VIOLATION",
            false,
        ),
        (
            database("22P02", ErrorKind::Other),
            400,
            "INVALID_VALUE",
            false,
        ),
        (
            database("22003", ErrorKind::Other),
            400,
            "INVALID_VALUE",
            false,
        ),
        (
            database("40001", ErrorKind::Other),
            409,
            "DB_CONFLICT",
            true,
        ),
        (
            database("40P01", ErrorKind::Other),
            409,
            "DB_CONFLICT",
            true,
        ),
        (
            database("57014", ErrorKind::Other),
            504,
            "DB_TIMEOUT",
            false,
        ),
        (
            database("08006", ErrorKind::Other),
            503,
            "DB_UNAVAILABLE",
            true,
        ),
        (
            database("53300", ErrorKind::Other),
            503,
            "DB_UNAVAILABLE",
            true,
        ),
        (
            database("57P01", ErrorKind::Other),
            503,
            "DB_UNAVAILABLE",
            true,
        ),
        (database("42601", ErrorKind::Other), 500, "DB_ERROR", false),
        (sqlx::Error::RowNotFound, 404, "NOT_FOUND", false),
        (sqlx::Error::PoolTimedOut, 503, "DB_UNAVAILABLE", true),
        (sqlx::Error::PoolClosed, 503, "DB_UNAVAILABLE", true),
        (
            sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into()),
            503,
            "DB_UNAVAILABLE",
            true,
        ),
        (sqlx::Error::Protocol("bad".into()), 500, "DB_ERROR", false),
    ];
    for (error, code, kind, retryable) in cases {
        let shown = format!("{error}");
        let mapped = db_error(error);
        assert_eq!(
            (mapped.code, mapped.kind.as_str(), mapped.retryable),
            (code, kind, retryable),
            "{shown}"
        );
        assert!(
            !mapped.message.contains("secret_table"),
            "the database text reached the caller: {}",
            mapped.message
        );
    }
}

#[test]
fn debug_of_the_options_hides_the_password() {
    let shown = format!(
        "{:?}",
        PgOptions::new("postgres://ann:secret@h:5432/db?password=zzz&x=1")
    );
    assert!(
        !shown.contains("secret") && !shown.contains("zzz"),
        "{shown}"
    );
    assert!(
        shown.contains("ann:***@h") && shown.contains("x=1"),
        "{shown}"
    );
}

#[test]
fn the_defaults_test_a_connection_before_it_is_used_when_it_was_idle_a_while() {
    let options = PgOptions::new("postgres://h/db");
    assert!(options.test_before_acquire);
    assert_eq!(options.test_after_idle, Some(Duration::from_secs(1)));
    assert_eq!(options.health_interval, None);
}

#[tokio::test]
async fn acquire_before_the_pool_is_open_fails_as_not_started() {
    let pg = Pg::new(PgOptions::new("postgres://postgres:pw@127.0.0.1:1/app"));
    assert_eq!(pg.acquire().await.unwrap_err().kind, "DB_NOT_STARTED");
}

#[tokio::test]
async fn the_pool_does_not_exist_before_connect() {
    let pg = Pg::new(PgOptions::new("postgres://postgres:pw@127.0.0.1:1/app"));
    assert!(pg.pool().is_err());
    assert!(pg.begin().await.is_err());
    assert!(pg.ping().await.is_err());
}

#[tokio::test]
async fn an_unreachable_database_fails_after_its_retries_as_unavailable() {
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = closed.local_addr().unwrap().port();
    drop(closed);
    let pg = Pg::new(PgOptions {
        connect_retries: 2,
        retry_delay: Duration::from_millis(300),
        acquire_timeout: Duration::from_millis(500),
        ..PgOptions::new(format!("postgres://postgres:pw@127.0.0.1:{port}/app"))
    });
    let started = Instant::now();
    let e = pg.connect().await.unwrap_err();
    assert_eq!((e.code, e.retryable), (503, true), "{e:?}");
    assert!(
        started.elapsed() >= Duration::from_millis(500),
        "gave up after {:?}",
        started.elapsed()
    );
}

#[test]
fn a_filter_numbers_its_parameters_and_skips_the_ones_that_are_none() {
    let mut f = Filter::new();
    f.and_raw("id > 0");
    f.and_opt("(name LIKE {} OR name LIKE {})", Some("%a%".to_owned()));
    f.and_opt("level = {}", None::<i32>);
    f.and_opt("tags && {}", Some(vec![1_i64]));
    let limit = f.bind(10_i64).to_string();
    let (sql, _) = f
        .build(
            "SELECT name FROM items",
            &format!(" ORDER BY id LIMIT {limit}"),
        )
        .unwrap();
    assert_eq!(
        sql,
        "SELECT name FROM items WHERE id > 0 AND (name LIKE $1 OR name LIKE $1) AND tags && $2 ORDER BY id LIMIT $3"
    );
}

#[test]
fn an_empty_filter_has_no_where_and_and_with_reuses_one_parameter() {
    let (sql, _) = Filter::new().build("SELECT 1 FROM t", "").unwrap();
    assert_eq!(sql, "SELECT 1 FROM t");
    let mut f = Filter::new();
    let first = f.bind(5_i64);
    f.and_with(7_i64, |q| format!("(a = {q} OR b = {q})"));
    let (sql, _) = f.build("SELECT 1 FROM t", "").unwrap();
    assert_eq!(
        (sql.as_str(), first.index()),
        ("SELECT 1 FROM t WHERE (a = $2 OR b = $2)", 1)
    );
}

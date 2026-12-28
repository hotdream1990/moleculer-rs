// A database error as the error an action returns. The text the database gives is not sent to
// the caller (it names tables and columns); it is logged.

use std::{
    future::Future,
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use moleculer_rs_core::{Error, Result};
use sqlx::error::ErrorKind;

/// The Moleculer error of a database error, with a stable `type`:
///
/// | sqlx | code | type |
/// |---|---|---|
/// | no row | 404 | `NOT_FOUND` |
/// | unique violation | 409 | `UNIQUE_VIOLATION` |
/// | foreign key violation | 409 | `FOREIGN_KEY_VIOLATION` |
/// | not null or check violation | 400 | `CONSTRAINT_VIOLATION` |
/// | a value the database cannot read (SQLSTATE class 22: bad uuid, number out of range, text too long) | 400 | `INVALID_VALUE` |
/// | deadlock or serialization failure (40001, 40P01) | 409 | `DB_CONFLICT`, retryable |
/// | pool timed out or closed, connection lost, server shutting down or full | 503 | `DB_UNAVAILABLE`, retryable |
/// | statement timeout or cancelled (57014) | 504 | `DB_TIMEOUT` |
/// | anything else | 500 | `DB_ERROR` |
///
/// The name of the constraint is logged, not sent: it names a table and a column.
pub fn db_error(err: sqlx::Error) -> Error {
    if is_unreachable(&err) {
        note_unreachable();
    }
    if matches!(err, sqlx::Error::RowNotFound) {
        return Error::new("Not found", 404, "NOT_FOUND");
    }
    if matches!(
        err,
        sqlx::Error::PoolTimedOut
            | sqlx::Error::PoolClosed
            | sqlx::Error::Io(_)
            | sqlx::Error::Tls(_)
    ) {
        return unavailable(&err);
    }
    let Some(db) = err.as_database_error() else {
        return internal(&err);
    };
    let sqlstate = db.code().map(|code| code.into_owned()).unwrap_or_default();
    let fixed = |message: &'static str, code: u16, kind: &'static str| {
        tracing::debug!("database error {sqlstate}: {err}");
        Error::new(message, code, kind)
    };
    match db.kind() {
        ErrorKind::UniqueViolation => return fixed("Duplicate value", 409, "UNIQUE_VIOLATION"),
        ErrorKind::ForeignKeyViolation => {
            return fixed("Related record", 409, "FOREIGN_KEY_VIOLATION");
        }
        ErrorKind::NotNullViolation | ErrorKind::CheckViolation => {
            return fixed("Value not allowed", 400, "CONSTRAINT_VIOLATION");
        }
        _ => {}
    }
    match sqlstate.as_str() {
        s if s.starts_with("22") => fixed("Invalid value", 400, "INVALID_VALUE"),
        "40001" | "40P01" => {
            tracing::debug!("database error {sqlstate}: {err}");
            Error::retryable_error("Conflicting update, try again", 409, "DB_CONFLICT")
        }
        "57014" => {
            tracing::warn!("database statement timed out: {err}");
            Error::new("Database took too long", 504, "DB_TIMEOUT")
        }
        // 08 connection exception, 53300 too many connections, 57P01-57P03 server going away.
        s if s.starts_with("08") || s == "53300" || s.starts_with("57P") => unavailable(&err),
        _ => internal(&err),
    }
}

/// Most times [`retry_conflicts`] runs a statement.
const MOST_TRIES: u64 = 100;

/// Runs a statement again while Postgres refuses it because of a concurrent one (SQLSTATE 40001),
/// as a database whose default isolation is `repeatable read` or `serializable` does. Only for a
/// statement that is a transaction of its own, such as `execute(&pool)`: inside a transaction the
/// refused statement has aborted it, and the whole transaction is what has to run again.
pub async fn retry_conflicts<T, F, Fut>(mut statement: F) -> std::result::Result<T, sqlx::Error>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<T, sqlx::Error>>,
{
    let mut tries = 1;
    loop {
        match statement().await {
            Err(err) if tries < MOST_TRIES && is_serialization_failure(&err) => {
                // At once the first time, then a little later each time.
                if tries > 1 {
                    tokio::time::sleep(Duration::from_millis(tries.min(10))).await;
                }
                tries += 1;
            }
            done => return done,
        }
    }
}

fn is_serialization_failure(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .is_some_and(|db| db.code().as_deref() == Some("40001"))
}

/// Whether the database could not be reached: a lost or refused connection, TLS, or a server that
/// is going away or full. A closed or busy pool is not.
pub(crate) fn is_unreachable(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) => true,
        sqlx::Error::Database(db) => db
            .code()
            .is_some_and(|c| c.starts_with("08") || c == "53300" || c.starts_with("57P")),
        _ => false,
    }
}

/// When a database was last found unreachable, in milliseconds since the first call of `now`; 0
/// for never. Of the process, not of a pool: a pool pings a little more for a while after any,
/// which does no harm, and the queries that fail are the ones the pool cannot see.
static LAST_UNREACHABLE: AtomicU64 = AtomicU64::new(0);

fn now() -> u64 {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    // Never 0, which says never.
    EPOCH.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

fn note_unreachable() {
    LAST_UNREACHABLE.store(now(), Relaxed);
}

/// Whether a database was found unreachable in the last `within`.
pub(crate) fn unreachable_within(within: Duration) -> bool {
    let last = LAST_UNREACHABLE.load(Relaxed);
    last != 0 && now().saturating_sub(last) < within.as_millis() as u64
}

fn unavailable(err: &sqlx::Error) -> Error {
    tracing::warn!("database is unavailable: {err}");
    Error::retryable_error("Database is unavailable", 503, "DB_UNAVAILABLE")
}

fn internal(err: &sqlx::Error) -> Error {
    tracing::error!("database error: {err}");
    Error::new("Database error", 500, "DB_ERROR")
}

/// `.map_db()` on a sqlx result: the error becomes [`db_error`], so `?` works in an action.
pub trait DbResultExt<T> {
    /// Maps the error with [`db_error`].
    fn map_db(self) -> Result<T>;
}

impl<T> DbResultExt<T> for std::result::Result<T, sqlx::Error> {
    fn map_db(self) -> Result<T> {
        self.map_err(db_error)
    }
}

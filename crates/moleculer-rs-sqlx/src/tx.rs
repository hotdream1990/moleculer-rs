// A transaction with hooks that run after it commits.

use std::{
    fmt::Display,
    future::Future,
    ops::{Deref, DerefMut},
    pin::Pin,
};

use moleculer_rs_core::Result;
use sqlx::{Database, PgConnection, Postgres, Transaction, TransactionManager};

use crate::{
    error::{DbResultExt, db_error},
    fast::FastConn,
};

/// What a closure given to [`Pg::transaction`](crate::Pg::transaction) returns.
pub type TxFuture<'t, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 't>>;

type Hook = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What sqlx does for a transaction on a connection: `BEGIN` at depth 0, a savepoint below it.
type Transactions = <Postgres as Database>::TransactionManager;

/// A transaction. It derefs to the connection, so `&mut *tx` goes where sqlx wants an executor.
/// Dropping it without [`commit`](Self::commit) rolls back and forgets the hooks.
pub struct Tx {
    inner: Inner,
    after: Vec<Hook>,
}

/// The transaction of sqlx on a connection of its pool, or one made by hand (`BEGIN`, `COMMIT`)
/// on a connection of a [`FastPool`](crate::FastPool).
enum Inner {
    Pool(Transaction<'static, Postgres>),
    Fast(FastConn),
}

impl Inner {
    fn conn(&mut self) -> &mut PgConnection {
        match self {
            Inner::Pool(tx) => tx,
            Inner::Fast(conn) => conn,
        }
    }

    async fn commit(self) -> Result<(), sqlx::Error> {
        match self {
            Inner::Pool(tx) => tx.commit().await,
            Inner::Fast(mut conn) => {
                Transactions::commit(&mut conn).await?;
                conn.ended();
                Ok(())
            }
        }
    }

    async fn rollback(self) -> Result<(), sqlx::Error> {
        match self {
            Inner::Pool(tx) => tx.rollback().await,
            Inner::Fast(mut conn) => {
                Transactions::rollback(&mut conn).await?;
                conn.ended();
                Ok(())
            }
        }
    }
}

impl Tx {
    pub(crate) fn new(inner: Transaction<'static, Postgres>) -> Self {
        Self {
            inner: Inner::Pool(inner),
            after: Vec::new(),
        }
    }

    pub(crate) fn fast(conn: FastConn) -> Self {
        Self {
            inner: Inner::Fast(conn),
            after: Vec::new(),
        }
    }

    /// Runs `hook` once the transaction has committed, in the order added. Use it to emit an
    /// event only for data that is stored. The hook is a future that owns what it uses:
    /// `let ctx = ctx.clone(); tx.after_commit(async move { ctx.emit("course.created", p).await });`.
    /// A failing hook is logged: the commit is done and cannot be undone.
    pub fn after_commit<F, E>(&mut self, hook: F)
    where
        F: Future<Output = std::result::Result<(), E>> + Send + 'static,
        E: Display,
    {
        self.after.push(Box::pin(async move {
            if let Err(err) = hook.await {
                tracing::warn!("after_commit hook failed: {err}");
            }
        }));
    }

    /// Commits, then runs the after-commit hooks. A failed commit drops them.
    ///
    /// When an earlier statement of the transaction failed (and its error was handled instead of
    /// returned), Postgres turns the `COMMIT` into a rollback without saying so; this checks first
    /// and fails, so the hooks do not run for data that is not stored.
    pub async fn commit(mut self) -> Result<()> {
        if let Err(err) = sqlx::query("SELECT 1").execute(self.inner.conn()).await {
            tracing::error!("transaction cannot commit, it is rolled back: {err}");
            let _ = self.inner.rollback().await;
            return Err(db_error(err));
        }
        self.inner.commit().await.map_db()?;
        for hook in self.after {
            hook.await;
        }
        Ok(())
    }

    /// Rolls back and forgets the hooks.
    pub async fn rollback(self) -> Result<()> {
        self.inner.rollback().await.map_db()
    }
}

impl Deref for Tx {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        match &self.inner {
            Inner::Pool(tx) => tx,
            Inner::Fast(conn) => conn,
        }
    }
}

impl DerefMut for Tx {
    fn deref_mut(&mut self) -> &mut PgConnection {
        self.inner.conn()
    }
}

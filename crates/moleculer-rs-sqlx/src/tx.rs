// A transaction with hooks that run after it commits.

use std::{
    fmt::Display,
    future::Future,
    ops::{Deref, DerefMut},
    pin::Pin,
};

use moleculer_rs_core::Result;
use sqlx::{Database, PgConnection, Postgres};
use sqlx_core::transaction::TransactionManager;

use crate::{
    error::{DbResultExt, db_error},
    fast::PoolConn,
};

/// What a closure given to [`Pg::transaction`](crate::Pg::transaction) returns.
pub type TxFuture<'t, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 't>>;

type Hook = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What sqlx does for a transaction on a connection: `BEGIN` at depth 0, a savepoint below it.
type Transactions = <Postgres as Database>::TransactionManager;

/// A transaction. It derefs to the connection, so `&mut *tx` goes where sqlx wants an executor.
/// Dropping it without [`commit`](Self::commit) rolls back and forgets the hooks.
pub struct Tx {
    conn: PoolConn,
    after: Vec<Hook>,
}

impl std::fmt::Debug for Tx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tx")
            .field("after_commit_hooks", &self.after.len())
            .finish_non_exhaustive()
    }
}

impl Tx {
    /// `conn` has begun the transaction: `BEGIN` was sent through it.
    pub(crate) fn new(conn: PoolConn) -> Self {
        Self {
            conn,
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

    /// Commits, gives the connection back to the pool, then runs the after-commit hooks, so a hook
    /// can use the database. A failed commit drops them.
    ///
    /// When an earlier statement of the transaction failed (and its error was handled instead of
    /// returned), Postgres turns the `COMMIT` into a rollback without saying so; this checks first
    /// and fails, so the hooks do not run for data that is not stored.
    pub async fn commit(mut self) -> Result<()> {
        if let Err(err) = sqlx::query("SELECT 1").execute(&mut *self.conn).await {
            tracing::error!("transaction cannot commit, it is rolled back: {err}");
            let _ = self.rollback_now().await;
            return Err(db_error(err));
        }
        Transactions::commit(&mut self.conn).await.map_db()?;
        self.conn.ended();
        drop(self.conn);
        for hook in self.after {
            hook.await;
        }
        Ok(())
    }

    /// Rolls back and forgets the hooks.
    pub async fn rollback(mut self) -> Result<()> {
        self.rollback_now().await.map_db()
    }

    async fn rollback_now(&mut self) -> std::result::Result<(), sqlx::Error> {
        Transactions::rollback(&mut self.conn).await?;
        self.conn.ended();
        Ok(())
    }
}

impl Deref for Tx {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        &self.conn
    }
}

impl DerefMut for Tx {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.conn
    }
}

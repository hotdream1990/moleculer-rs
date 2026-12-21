// `FastPool` as an sqlx executor: the queries that take `&PgPool` take `&FastPool`.
//
// Each method leases a connection, runs the operation on it and marks the lease finished only when
// the operation returned `Ok`; a future dropped half way, an error or a stream not read to its end
// leaves the lease unmarked, and the connection is then checked before it is used again.

use futures_util::{TryStreamExt, future::BoxFuture, stream::BoxStream};
use sqlx::{
    Describe, Either, Error, Execute, Executor, Postgres,
    postgres::{PgQueryResult, PgRow, PgStatement, PgTypeInfo},
};

use super::FastPool;

impl<'p> Executor<'p> for &'_ FastPool {
    type Database = Postgres;

    fn fetch_many<'e, 'q: 'e, E>(
        self,
        query: E,
    ) -> BoxStream<'e, Result<Either<PgQueryResult, PgRow>, Error>>
    where
        'p: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        let pool = self.inner.clone();
        Box::pin(async_stream::try_stream! {
            let mut lease = pool.lease().await?;
            {
                let mut rows = lease.conn().fetch_many(query);
                while let Some(step) = rows.try_next().await? {
                    yield step;
                }
            }
            // Only a stream read to its end gets here.
            lease.finished();
        })
    }

    fn fetch_all<'e, 'q: 'e, E>(self, query: E) -> BoxFuture<'e, Result<Vec<PgRow>, Error>>
    where
        'p: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        let pool = self.inner.clone();
        Box::pin(async move {
            let mut lease = pool.lease().await?;
            let rows = lease.conn().fetch_all(query).await?;
            lease.finished();
            Ok(rows)
        })
    }

    fn fetch_optional<'e, 'q: 'e, E>(self, query: E) -> BoxFuture<'e, Result<Option<PgRow>, Error>>
    where
        'p: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        let pool = self.inner.clone();
        Box::pin(async move {
            let mut lease = pool.lease().await?;
            let row = lease.conn().fetch_optional(query).await?;
            lease.finished();
            Ok(row)
        })
    }

    fn execute<'e, 'q: 'e, E>(self, query: E) -> BoxFuture<'e, Result<PgQueryResult, Error>>
    where
        'p: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        let pool = self.inner.clone();
        Box::pin(async move {
            let mut lease = pool.lease().await?;
            let done = lease.conn().execute(query).await?;
            lease.finished();
            Ok(done)
        })
    }

    fn prepare_with<'e, 'q: 'e>(
        self,
        sql: &'q str,
        parameters: &'e [PgTypeInfo],
    ) -> BoxFuture<'e, Result<PgStatement<'q>, Error>>
    where
        'p: 'e,
    {
        let pool = self.inner.clone();
        Box::pin(async move {
            let mut lease = pool.lease().await?;
            let statement = lease.conn().prepare_with(sql, parameters).await?;
            lease.finished();
            Ok(statement)
        })
    }

    fn describe<'e, 'q: 'e>(self, sql: &'q str) -> BoxFuture<'e, Result<Describe<Postgres>, Error>>
    where
        'p: 'e,
    {
        let pool = self.inner.clone();
        Box::pin(async move {
            let mut lease = pool.lease().await?;
            let described = lease.conn().describe(sql).await?;
            lease.finished();
            Ok(described)
        })
    }
}

use std::time::Duration;

use moleculer_rs_core::{Context, Event, Service};

#[cfg(doc)]
use crate::context::StopReason;
use crate::{
    job::JobError,
    jobs::{Jobs, live},
};

impl Jobs {
    /// A mixin that prepares the store when the broker starts (a database creates its table if it
    /// is missing), cleans up after a previous run (jobs left `running` by this node id are marked
    /// failed, see [`on_orphans`](Self::on_orphans)) and, when the broker stops, tells the jobs
    /// running here with [`StopReason::Shutdown`] and waits for them. When the store is a
    /// database, add the mixin of the database after this one: the mixin added last starts first
    /// and stops last, so the pool is open while the jobs run.
    pub fn service(&self) -> Service {
        let (start, stop, lost) = (self.inner.clone(), self.inner.clone(), self.inner.clone());
        let service = Service::new("$jobs")
            .on_started(move |broker| {
                let inner = start.clone();
                async move {
                    let error = JobError {
                        code: "JOB_NODE_STOPPED".into(),
                        message: "The job was lost when the server restarted".into(),
                    };
                    inner.local().stopping = false;
                    inner.store.init().await?;
                    let lost = inner
                        .store
                        .fail_node_except(broker.node_id(), &live(), error, inner.ttl)
                        .await?;
                    inner.report(lost).await;
                    Ok(())
                }
            })
            .on_stopped(move |_| {
                let inner = stop.clone();
                async move {
                    inner.shut_down();
                    let deadline = tokio::time::Instant::now() + inner.stop_timeout;
                    while !inner.local().jobs.is_empty() && tokio::time::Instant::now() < deadline {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    let error = JobError {
                        code: "JOB_NODE_STOPPED".into(),
                        message: "The job was lost when the server stopped".into(),
                    };
                    // Only the jobs of this service: another may share the node and the table.
                    let left: Vec<String> = inner.local().jobs.keys().cloned().collect();
                    let lost = inner.store.fail_jobs(&left, error, inner.ttl).await?;
                    inner.report(lost).await;
                    Ok(())
                }
            });
        if !self.inner.fail_lost_nodes {
            return service;
        }
        service.event(Event::new("$node.disconnected", move |ctx: Context| {
            let inner = lost.clone();
            async move {
                let node = ctx.params["node"]["id"].as_str().unwrap_or_default();
                if node.is_empty() || node == ctx.broker.node_id() {
                    return Ok(());
                }
                let error = JobError {
                    code: "JOB_NODE_STOPPED".into(),
                    message: "The job was lost when the server stopped".into(),
                };
                match inner.store.fail_node(node, error, inner.ttl).await {
                    Ok(jobs) => inner.report(jobs).await,
                    Err(err) => tracing::error!("cannot fail the jobs of node {node}: {err}"),
                }
                Ok(())
            }
        }))
    }
}

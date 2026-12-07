use std::collections::VecDeque;
use std::sync::Mutex;

use musteragent_identity::RunId;
use musteragent_projection::ProjectionSignal;
use musteragent_runtime_contract::ApplicationFuture;
use musteragent_scheduler::{DispatchWake, ScheduleSignal};
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use thiserror::Error;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// Channel of dispatch hints; its payload format is owned by migration 0007.
const DISPATCH_CHANNEL: &str = "musteragent_runtime_dispatch";
/// Queued Run hints held in memory; beyond this one scan replaces them.
const MAX_QUEUED_DISPATCH_WAKES: usize = 1_024;

/// Closed set of database notification channels owned by Runtime migrations.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum PostgresWakeChannel {
    BrowserJobs,
    Outbox,
}

impl PostgresWakeChannel {
    const fn as_str(self) -> &'static str {
        match self {
            Self::BrowserJobs => "musteragent_browser_jobs",
            Self::Outbox => "musteragent_runtime_outbox",
        }
    }
}

/// A durable-work wake-up hint backed by one PostgreSQL LISTEN connection.
///
/// The associated projector must always query PostgreSQL before it waits.
/// `Notify` retains one permit so a notification racing with that query
/// cannot be lost.
#[derive(Debug, Default)]
pub struct PostgresWakeSignal {
    notify: Notify,
}

impl PostgresWakeSignal {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn run(
        &self,
        pool: &PgPool,
        channel: PostgresWakeChannel,
        cancellation: CancellationToken,
    ) -> Result<(), PostgresWakeSignalError> {
        let mut listener = subscribe(pool, channel.as_str()).await?;
        // Work may commit between the consumer's initial scan and LISTEN.
        // Re-scan after subscribing, including every reconnect gap below.
        self.notify.notify_one();
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(()),
                notification = listener.try_recv() => {
                    notification?;
                    self.notify.notify_one();
                }
            }
        }
    }

    async fn wait_inner(&self) {
        self.notify.notified().await;
    }
}

impl ProjectionSignal for PostgresWakeSignal {
    fn wait(&self) -> ApplicationFuture<'_, ()> {
        Box::pin(self.wait_inner())
    }
}

/// Typed dispatch hints from one PostgreSQL LISTEN connection.
///
/// `'<run_id>:1'` (queued) and `'<run_id>:3'` (wait deadline installed)
/// become [`DispatchWake::Claimable`], `'<run_id>:4'` becomes
/// [`DispatchWake::Stopping`]; `'scan'`, any other payload, the initial
/// subscription and every reconnect gap become [`DispatchWake::Rescan`]. Hints
/// are queued in arrival order so a Scheduler busy claiming loses none of
/// them; an overflow collapses into one rescan.
#[derive(Debug, Default)]
pub struct PostgresDispatchSignal {
    queue: Mutex<DispatchQueue>,
    notify: Notify,
}

#[derive(Debug, Default)]
struct DispatchQueue {
    wakes: VecDeque<DispatchWake>,
    rescan: bool,
}

impl PostgresDispatchSignal {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn run(
        &self,
        pool: &PgPool,
        cancellation: CancellationToken,
    ) -> Result<(), PostgresWakeSignalError> {
        let mut listener = subscribe(pool, DISPATCH_CHANNEL).await?;
        // Work may commit between the Scheduler's first scan and LISTEN.
        self.push(DispatchWake::Rescan);
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(()),
                notification = listener.try_recv() => match notification? {
                    Some(notification) => self.push(parse_dispatch_payload(notification.payload())),
                    // The connection was re-established; hints may be lost.
                    None => self.push(DispatchWake::Rescan),
                },
            }
        }
    }

    fn push(&self, wake: DispatchWake) {
        {
            let mut queue = self
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match wake {
                DispatchWake::Rescan => queue.rescan = true,
                DispatchWake::Claimable { .. } | DispatchWake::Stopping { .. }
                    if queue.wakes.len() >= MAX_QUEUED_DISPATCH_WAKES =>
                {
                    queue.rescan = true;
                }
                DispatchWake::Claimable { .. } | DispatchWake::Stopping { .. } => {
                    queue.wakes.push_back(wake);
                }
            }
        }
        self.notify.notify_one();
    }

    fn pop(&self) -> Option<DispatchWake> {
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if std::mem::take(&mut queue.rescan) {
            return Some(DispatchWake::Rescan);
        }
        queue.wakes.pop_front()
    }

    async fn next(&self) -> DispatchWake {
        loop {
            if let Some(wake) = self.pop() {
                return wake;
            }
            self.notify.notified().await;
        }
    }
}

impl ScheduleSignal for PostgresDispatchSignal {
    fn wait(&self) -> ApplicationFuture<'_, DispatchWake> {
        Box::pin(self.next())
    }
}

/// The one LISTEN session of a wake signal, on a dedicated connection outside
/// the request pool (`connect_listener`).
async fn subscribe(pool: &PgPool, channel: &str) -> Result<PgListener, PostgresWakeSignalError> {
    let mut listener = crate::connect_listener(pool).await?;
    listener.listen(channel).await?;
    Ok(listener)
}

fn parse_dispatch_payload(payload: &str) -> DispatchWake {
    let Some((run_id, status)) = payload.split_once(':') else {
        return DispatchWake::Rescan;
    };
    let Some(run_id) = uuid::Uuid::parse_str(run_id)
        .ok()
        .and_then(|run_id| RunId::from_uuid(run_id).ok())
    else {
        return DispatchWake::Rescan;
    };
    match status {
        "1" | "3" => DispatchWake::Claimable { run_id },
        "4" => DispatchWake::Stopping { run_id },
        _ => DispatchWake::Rescan,
    }
}

#[derive(Debug, Error)]
pub enum PostgresWakeSignalError {
    #[error("PostgreSQL notification listener failed")]
    Database(#[from] sqlx::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use musteragent_testkit::IsolatedPostgres;
    use std::{sync::Arc, time::Duration};

    #[tokio::test]
    async fn subscription_wakes_initial_scan_and_only_committed_hints() {
        let postgres = IsolatedPostgres::start_with_pgvector()
            .await
            .expect("wake signal fixture");
        let pool = postgres.pool().await.expect("wake signal fixture");
        let signal = Arc::new(PostgresWakeSignal::new());
        let cancellation = CancellationToken::new();
        let task = {
            let pool = pool.clone();
            let signal = signal.clone();
            let cancellation = cancellation.clone();
            tokio::spawn(async move {
                signal
                    .run(&pool, PostgresWakeChannel::Outbox, cancellation)
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(2), signal.wait_inner())
            .await
            .expect("scan after LISTEN");
        let mut transaction = pool.begin().await.expect("wake signal fixture");
        sqlx::query("NOTIFY musteragent_runtime_outbox")
            .execute(&mut *transaction)
            .await
            .expect("wake signal fixture");
        transaction.rollback().await.expect("wake signal fixture");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), signal.wait_inner())
                .await
                .is_err()
        );
        let mut transaction = pool.begin().await.expect("wake signal fixture");
        sqlx::query("NOTIFY musteragent_runtime_outbox")
            .execute(&mut *transaction)
            .await
            .expect("wake signal fixture");
        transaction.commit().await.expect("wake signal fixture");
        tokio::time::timeout(Duration::from_secs(2), signal.wait_inner())
            .await
            .expect("committed work hint");
        cancellation.cancel();
        task.await
            .expect("wake signal fixture")
            .expect("wake signal fixture");
    }

    #[test]
    fn dispatch_payloads_are_parsed_into_typed_hints() {
        let run_id = RunId::generate();
        assert_eq!(
            parse_dispatch_payload(&format!("{run_id}:1")),
            DispatchWake::Claimable { run_id }
        );
        assert_eq!(
            parse_dispatch_payload(&format!("{run_id}:3")),
            DispatchWake::Claimable { run_id }
        );
        assert_eq!(
            parse_dispatch_payload(&format!("{run_id}:4")),
            DispatchWake::Stopping { run_id }
        );
        assert_eq!(
            parse_dispatch_payload(&format!("{run_id}:8")),
            DispatchWake::Rescan
        );
        assert_eq!(parse_dispatch_payload("scan"), DispatchWake::Rescan);
        // A payload of another format can only ask for a scan.
        assert_eq!(
            parse_dispatch_payload(&run_id.to_string()),
            DispatchWake::Rescan
        );
        assert_eq!(parse_dispatch_payload("x:1"), DispatchWake::Rescan);
    }

    #[test]
    fn an_overflow_of_run_hints_collapses_into_one_rescan() {
        let signal = PostgresDispatchSignal::new();
        for _ in 0..(MAX_QUEUED_DISPATCH_WAKES + 5) {
            signal.push(DispatchWake::Claimable {
                run_id: RunId::generate(),
            });
        }
        assert_eq!(signal.pop(), Some(DispatchWake::Rescan));
        let mut queued = 0;
        while let Some(wake) = signal.pop() {
            assert!(matches!(wake, DispatchWake::Claimable { .. }));
            queued += 1;
        }
        assert_eq!(queued, MAX_QUEUED_DISPATCH_WAKES);
    }

    #[tokio::test]
    async fn subscription_rescans_then_delivers_only_committed_hints() {
        let postgres = IsolatedPostgres::start_with_pgvector()
            .await
            .expect("dispatch signal fixture");
        let pool = postgres.pool().await.expect("dispatch signal fixture");
        let signal = Arc::new(PostgresDispatchSignal::new());
        let cancellation = CancellationToken::new();
        let task = {
            let pool = pool.clone();
            let signal = signal.clone();
            let cancellation = cancellation.clone();
            tokio::spawn(async move { signal.run(&pool, cancellation).await })
        };
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), signal.next())
                .await
                .expect("scan after LISTEN"),
            DispatchWake::Rescan
        );
        let run_id = RunId::generate();
        let payload = format!("{run_id}:1");
        let mut transaction = pool.begin().await.expect("dispatch signal fixture");
        sqlx::query("SELECT pg_notify('musteragent_runtime_dispatch', $1)")
            .bind(&payload)
            .execute(&mut *transaction)
            .await
            .expect("dispatch signal fixture");
        transaction
            .rollback()
            .await
            .expect("dispatch signal fixture");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), signal.next())
                .await
                .is_err()
        );
        let mut transaction = pool.begin().await.expect("dispatch signal fixture");
        sqlx::query("SELECT pg_notify('musteragent_runtime_dispatch', $1)")
            .bind(&payload)
            .execute(&mut *transaction)
            .await
            .expect("dispatch signal fixture");
        transaction.commit().await.expect("dispatch signal fixture");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), signal.next())
                .await
                .expect("committed hint"),
            DispatchWake::Claimable { run_id }
        );
        cancellation.cancel();
        task.await
            .expect("dispatch signal fixture")
            .expect("dispatch signal fixture");
    }
}

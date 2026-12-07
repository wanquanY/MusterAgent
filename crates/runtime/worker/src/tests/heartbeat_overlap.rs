//! A fresh Attempt starts reading while its first heartbeat is in flight and
//! commits nothing before the heartbeat confirms the lease.
use super::*;
use std::sync::Mutex;
use tokio::sync::Notify;

#[derive(Default)]
struct Timeline {
    events: Mutex<Vec<&'static str>>,
    read_started: Notify,
}

impl Timeline {
    fn push(&self, event: &'static str) {
        self.events.lock().expect("timeline").push(event);
    }

    fn events(&self) -> Vec<&'static str> {
        self.events.lock().expect("timeline").clone()
    }
}

/// Reads at once, then commits only past the lease gate.
struct ReadThenCommitExecutor {
    timeline: Arc<Timeline>,
}

impl AttemptExecutor for ReadThenCommitExecutor {
    fn execute(
        &self,
        _attempt: DispatchedAttempt,
        _telemetry: AttemptTelemetryContext,
        supervisor: InvocationSupervisor,
    ) -> AttemptFuture<'_> {
        let timeline = Arc::clone(&self.timeline);
        Box::pin(async move {
            timeline.push("read");
            timeline.read_started.notify_one();
            supervisor.lease_confirmed().await;
            if supervisor.is_cancelled() {
                timeline.push("stopped");
                return AgentLoopExit::Interrupted {
                    cause: supervisor
                        .cancellation_cause()
                        .unwrap_or(CancellationCause::UserRequested),
                };
            }
            timeline.push("commit");
            AgentLoopExit::AlreadyTerminal
        })
    }
}

/// The first heartbeat waits until the test releases it.
struct HeldHeartbeat {
    timeline: Arc<Timeline>,
    release: Arc<Notify>,
    stop_intent: Option<AttemptStopIntent>,
}

impl AttemptControlStore for HeldHeartbeat {
    fn heartbeat(
        &self,
        _fence: &AttemptFence,
        _lease_duration: Duration,
    ) -> ApplicationFuture<'_, Result<LeaseHeartbeat, AttemptControlError>> {
        Box::pin(async move {
            self.release.notified().await;
            self.timeline.push("lease_confirmed");
            Ok(LeaseHeartbeat {
                database_now: UtcTimestamp::from_unix_millis(1_000),
                lease_expires_at: UtcTimestamp::from_unix_millis(60_000),
                stop_intent: self.stop_intent,
            })
        })
    }

    fn surrender(
        &self,
        _fence: &AttemptFence,
        _reason: InterruptionReason,
    ) -> ApplicationFuture<'_, Result<(), AttemptControlError>> {
        Box::pin(async { Ok(()) })
    }
}

async fn run_with_held_heartbeat(
    stop_intent: Option<AttemptStopIntent>,
) -> (AgentLoopExit, Arc<Timeline>, usize) {
    let timeline = Arc::new(Timeline::default());
    let release = Arc::new(Notify::new());
    let cancellations = Arc::new(RecordingCancellationStore::default());
    let attempt = {
        let timeline = Arc::clone(&timeline);
        let release = Arc::clone(&release);
        let cancellations = cancellations.clone();
        tokio::spawn(async move {
            run_attempt(
                Arc::new(ReadThenCommitExecutor {
                    timeline: Arc::clone(&timeline),
                }),
                Arc::new(HeldHeartbeat {
                    timeline,
                    release,
                    stop_intent,
                }),
                cancellations,
                Arc::new(RejectingCoordinationForcedAbortStore),
                policy(),
                receipt(),
                CancellationToken::new(),
                None,
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(1), timeline.read_started.notified())
        .await
        .expect("the first read must not wait for the heartbeat");
    assert_eq!(timeline.events(), vec!["read"]);
    release.notify_one();
    let exit = tokio::time::timeout(Duration::from_secs(1), attempt)
        .await
        .expect("Attempt finishes")
        .expect("join Attempt");
    (exit, timeline, cancellations.calls.load(Ordering::SeqCst))
}

#[tokio::test]
async fn a_fresh_run_reads_before_its_first_heartbeat_and_commits_after_it() {
    let (exit, timeline, cancellations) = run_with_held_heartbeat(None).await;
    assert_eq!(exit, AgentLoopExit::AlreadyTerminal);
    assert_eq!(timeline.events(), vec!["read", "lease_confirmed", "commit"]);
    assert_eq!(cancellations, 0);
}

#[tokio::test]
async fn a_stop_found_by_the_first_heartbeat_drops_the_unconfirmed_execution() {
    let (exit, timeline, cancellations) =
        run_with_held_heartbeat(Some(AttemptStopIntent::UserCancellation)).await;
    assert!(matches!(exit, AgentLoopExit::Cancelled { .. }), "{exit:?}");
    // The execution never passed its gate; the stop settles without it.
    assert_eq!(timeline.events(), vec!["read", "lease_confirmed"]);
    assert_eq!(cancellations, 1);
}

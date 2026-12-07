//! A stop routed by the dispatch hint stops the owned Attempt after one
//! fenced read, without waiting for the lease heartbeat.
use super::*;
use musteragent_scheduler::{AttemptRegistry, AttemptStopReader};

#[derive(Default)]
struct StoppingReader {
    reads: AtomicUsize,
}

impl AttemptStopReader for StoppingReader {
    fn read_stop_intent(
        &self,
        _fence: &AttemptFence,
    ) -> ApplicationFuture<'_, Result<Option<AttemptStopIntent>, AttemptControlError>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(Some(AttemptStopIntent::UserCancellation)) })
    }
}

#[tokio::test]
async fn a_routed_stop_cancels_the_owned_attempt_before_the_next_heartbeat() {
    let causes = Arc::new(Mutex::new(Vec::new()));
    let registry = AttemptRegistry::new();
    let reader = Arc::new(StoppingReader::default());
    let routing = stop::StopRouting {
        registry: registry.clone(),
        reader: reader.clone(),
    };
    let claimed = receipt();
    let run_id = claimed.fence.run_id;
    let stops = routing.register(run_id);
    let attempt = tokio::spawn(async move {
        run_attempt(
            Arc::new(RecordingExecutor {
                causes: Arc::clone(&causes),
            }),
            // The heartbeat never reports a stop.
            Arc::new(FixedControls { stop_intent: None }),
            Arc::new(RecordingCancellationStore::default()),
            Arc::new(RejectingCoordinationForcedAbortStore),
            WorkerRunnerPolicy {
                lease_duration: Duration::from_secs(60),
                heartbeat_interval: Duration::from_secs(20),
                ..policy()
            },
            claimed,
            CancellationToken::new(),
            Some(stops),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(registry.request_stop(run_id));
    let exit = tokio::time::timeout(Duration::from_secs(1), attempt)
        .await
        .expect("the routed stop ends the Attempt without the heartbeat")
        .expect("join Attempt");
    assert_eq!(
        exit,
        AgentLoopExit::Interrupted {
            cause: CancellationCause::UserRequested,
        }
    );
    assert_eq!(reader.reads.load(Ordering::SeqCst), 1);
    assert!(
        registry.owned().is_empty(),
        "the finished Attempt left the registry"
    );
}

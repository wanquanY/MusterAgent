//! Converging repair of failed Dream Jobs with a completed output: once at
//! Worker start, then hourly. The Dream claim poll never repeats the check.
use std::sync::Arc;
use std::time::Duration;

use musteragent_postgres::PostgresMemoryEvolutionStore;
use tokio_util::sync::CancellationToken;

use crate::composition::BuildError;

const REPAIR_INTERVAL: Duration = Duration::from_secs(60 * 60);

pub(crate) async fn run(
    store: Arc<PostgresMemoryEvolutionStore>,
    cancellation: CancellationToken,
) -> Result<(), BuildError> {
    loop {
        match store.repair_completed_dream_outputs().await {
            Ok(repair) if repair.recoverable > 0 || repair.finalized > 0 => tracing::info!(
                recoverable = repair.recoverable,
                finalized = repair.finalized,
                "failed Dream Jobs classified by the completed-output repair"
            ),
            Ok(_) => {}
            Err(error) => tracing::warn!(
                %error,
                "Dream completed-output repair is deferred to its next pass"
            ),
        }
        tokio::select! {
            biased;
            () = cancellation.cancelled() => return Ok(()),
            () = tokio::time::sleep(REPAIR_INTERVAL) => {}
        }
    }
}

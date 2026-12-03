//! Opt-in timings for the durable dispatch owner; no query or request data.
use std::{future::Future, time::Instant};

pub(super) async fn observe<T>(stage: &'static str, operation: impl Future<Output = T>) -> T {
    let started = Instant::now();
    let value = operation.await;
    record(stage, started);
    value
}

fn record(stage: &'static str, started: Instant) {
    let duration_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    // A committed claim starts a Run, once per Attempt: production keeps it so
    // the time from handoff to execution is visible. Polls stay opt-in.
    if stage == "claim_commit" {
        tracing::info!(
            dispatch.prepare.stage = stage,
            dispatch.prepare.duration_us = duration_us,
            "Durable dispatch preparation completed"
        );
    } else {
        tracing::debug!(
            dispatch.prepare.stage = stage,
            dispatch.prepare.duration_us = duration_us,
            "Durable dispatch preparation completed"
        );
    }
}

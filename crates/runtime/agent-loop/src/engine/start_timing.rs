//! Production-visible timings from the start of an Attempt to its first model
//! request. One line per stage, only for the first model step, carrying the
//! time since the Attempt started executing; no request material.
use std::time::Instant;

use musteragent_identity::RunId;

pub(super) struct StartTiming {
    run_id: RunId,
    started: Instant,
    first_step: bool,
}

impl StartTiming {
    pub(super) fn new(run_id: RunId) -> Self {
        Self {
            run_id,
            started: Instant::now(),
            first_step: true,
        }
    }

    pub(super) fn mark(&self, stage: &'static str) {
        if !self.first_step {
            return;
        }
        tracing::info!(
            name: "runtime.worker.start.stage",
            run_id = self.run_id.to_string().as_str(),
            worker.start.stage = stage,
            worker.start.elapsed_us =
                u64::try_from(self.started.elapsed().as_micros()).unwrap_or(u64::MAX),
            "Worker start stage completed"
        );
    }

    pub(super) fn first_step_done(&mut self) {
        self.first_step = false;
    }
}

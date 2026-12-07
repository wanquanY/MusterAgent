//! Records the statements a stage executed, for plan-shape checks.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use super::BoundValue;

/// One distinct statement executed while a recording ran.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RecordedStatement {
    /// The statement text exactly as the client prepared it.
    pub sql: Arc<str>,
    /// The parameter type OIDs the client declared in `Parse`.
    pub parameter_types: Arc<[u32]>,
    /// The values bound at the first execution: a real sample to plan with.
    pub parameters: Vec<BoundValue>,
    /// How often it ran.
    pub executions: u64,
    /// The `application_name`s of the connections that ran it.
    pub applications: BTreeSet<String>,
}

#[derive(Default)]
pub(super) struct Recorder {
    active: AtomicBool,
    statements: Mutex<Vec<RecordedStatement>>,
}

impl Recorder {
    pub(super) fn active(&self) -> bool {
        self.active.load(Ordering::SeqCst)
    }

    pub(super) fn record(
        &self,
        application: &str,
        sql: &Arc<str>,
        parameter_types: &Arc<[u32]>,
        values: &[BoundValue],
    ) {
        if !self.active() {
            return;
        }
        let mut statements = self
            .statements
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(seen) = statements.iter_mut().find(|statement| {
            statement.sql == *sql && statement.parameter_types == *parameter_types
        }) {
            seen.executions += 1;
            seen.applications.insert(application.to_owned());
            return;
        }
        statements.push(RecordedStatement {
            sql: Arc::clone(sql),
            parameter_types: Arc::clone(parameter_types),
            parameters: values.to_vec(),
            executions: 1,
            applications: BTreeSet::from([application.to_owned()]),
        });
    }
}

/// A running recording; see
/// [`crate::PostgresRoundTripMeter::record_statements`].
pub struct StatementRecording<'meter> {
    recorder: &'meter Recorder,
}

impl<'meter> StatementRecording<'meter> {
    pub(super) fn start(recorder: &'meter Recorder) -> Self {
        assert!(
            !recorder.active.swap(true, Ordering::SeqCst),
            "a statement recording of this proxy is already running"
        );
        recorder
            .statements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        Self { recorder }
    }

    /// Stops the recording and returns the distinct statements in the order
    /// they first ran.
    #[must_use]
    pub fn finish(self) -> Vec<RecordedStatement> {
        self.recorder.active.store(false, Ordering::SeqCst);
        std::mem::take(
            &mut *self
                .recorder
                .statements
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }
}

impl Drop for StatementRecording<'_> {
    fn drop(&mut self) {
        self.recorder.active.store(false, Ordering::SeqCst);
    }
}

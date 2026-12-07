//! An Attempt runs on a Worker thread where every poll frame in an unoptimized
//! build keeps a by-value copy of each future it constructs. Keeping steps and
//! Tool batches as heap futures bounds the Attempt's entry future size.
use super::*;

fn future_size<A, F>(_call: impl FnOnce(A) -> F) -> usize {
    std::mem::size_of::<F>()
}

const HEAP_FUTURE: usize = std::mem::size_of::<ApplicationFuture<'static, ()>>();

type Engine<'a> = &'a DurableAgentLoop;

#[test]
fn the_attempt_keeps_its_steps_and_tool_batches_on_the_heap() {
    let steps = future_size(
        |(l, a, t, s, x, c, st): (
            Engine<'_>,
            AttemptContext,
            AttemptTelemetryContext,
            InvocationSupervisor,
            PinnedRunExecutionPolicy,
            DurableLoopCheckpoint,
            start_timing::StartTiming,
        )| l.run_steps(a, t, s, x, c, st),
    );
    assert_eq!(steps, HEAP_FUTURE, "the steps are a heap future");
    let batch = future_size(
        |(l, a, t, s, x, c, calls): (
            Engine<'_>,
            &AttemptContext,
            &AttemptTelemetryContext,
            &InvocationSupervisor,
            PinnedRunExecutionPolicy,
            &mut DurableLoopCheckpoint,
            Vec<PlannedToolCall>,
        )| l.execute_tools(a, t, s, x, c, calls),
    );
    assert_eq!(batch, HEAP_FUTURE, "a Tool batch is a heap future");

    let attempt = future_size(
        |(l, a, t, s): (
            Engine<'_>,
            AttemptContext,
            AttemptTelemetryContext,
            InvocationSupervisor,
        )| l.execute(a, t, s),
    );
    assert!(
        attempt <= 16 * 1024,
        "the Attempt's entry is {attempt} bytes"
    );
}

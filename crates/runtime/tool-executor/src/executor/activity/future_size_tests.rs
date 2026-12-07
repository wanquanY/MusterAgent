//! A Tool's execution runs on a Worker thread where every poll frame in an
//! unoptimized build keeps a by-value copy of each future it constructs, and
//! each request boundary and the supervisor's `select!` keep their request
//! twice. Keeping execution phases as heap futures bounds the worker stack.
use super::*;

fn future_size<A, F>(_call: impl FnOnce(A) -> F) -> usize {
    std::mem::size_of::<F>()
}

const HEAP_FUTURE: usize = std::mem::size_of::<ApplicationFuture<'static, ()>>();

type Executor<'a> = &'a DurableToolExecutor;
type Call<'a> = &'a PlannedToolCall;
type Material<'a> = &'a ToolExecutionMaterial;

#[test]
fn the_tool_execution_keeps_its_phases_on_the_heap() {
    let phases = [
        (
            "load_requested",
            future_size(|(e, a, c): (Executor<'_>, &AttemptContext, Call<'_>)| {
                e.load_requested(a, c)
            }),
        ),
        (
            "recover_retained_result",
            future_size(
                |(e, a, c, m, d): (
                    Executor<'_>,
                    &AttemptContext,
                    Call<'_>,
                    Material<'_>,
                    &DurableToolInvocation,
                )| e.recover_retained_result(a, c, m, d),
            ),
        ),
        (
            "prepare_loaded",
            future_size(
                |(e, a, c, m, d): (
                    Executor<'_>,
                    &AttemptContext,
                    Call<'_>,
                    Material<'_>,
                    DurableToolInvocation,
                )| e.prepare_loaded(a, c, m, d),
            ),
        ),
        (
            "require_approval",
            future_size(
                |(e, a, c, m, d, z, p): (
                    Executor<'_>,
                    &AttemptContext,
                    Call<'_>,
                    Material<'_>,
                    DurableToolInvocation,
                    InvocationAuthorization,
                    ApprovalRequestPolicy,
                )| e.require_approval(a, c, m, d, z, p),
            ),
        ),
        (
            "resolve_authorized_interaction",
            future_size(
                |(e, a, c, m, d): (
                    Executor<'_>,
                    &AttemptContext,
                    Call<'_>,
                    Material<'_>,
                    &DurableToolInvocation,
                )| e.resolve_authorized_interaction(a, c, m, d),
            ),
        ),
        (
            "supervise_activity_tool",
            future_size(
                |(e, a, s, c, m, d, i): (
                    Executor<'_>,
                    &AttemptContext,
                    &InvocationSupervisor,
                    Call<'_>,
                    Material<'_>,
                    DurableToolInvocation,
                    CapabilityInvocation,
                )| e.supervise_activity_tool(a, s, c, m, d, i),
            ),
        ),
        (
            "settle_dispatched",
            future_size(
                |(e, a, c, m, d, o): (
                    Executor<'_>,
                    &AttemptContext,
                    Call<'_>,
                    Material<'_>,
                    DurableToolInvocation,
                    DispatchedCapabilityOutcome,
                )| e.settle_dispatched(a, c, m, d, o),
            ),
        ),
        (
            "finish_stopped_tool",
            future_size(
                |(e, a, c, m, d, s): (
                    Executor<'_>,
                    &AttemptContext,
                    Call<'_>,
                    Material<'_>,
                    DurableToolInvocation,
                    StoppedTool,
                )| e.finish_stopped_tool(a, c, m, d, s),
            ),
        ),
    ];
    for (phase, size) in phases {
        assert_eq!(size, HEAP_FUTURE, "{phase} is a heap future");
    }

    let preparation = future_size(
        |(e, a, c, m, d, s): (
            Executor<'_>,
            &AttemptContext,
            Call<'_>,
            Material<'_>,
            DurableToolInvocation,
            &InvocationSupervisor,
        )| {
            let invocation_id = d.invocation.invocation_id;
            s.run(
                CancellationCause::UserRequested,
                preparation_request(
                    std::time::Duration::ZERO,
                    invocation_id,
                    "authorize",
                    e.prepare_loaded(a, c, m, d),
                ),
            )
        },
    );
    assert!(
        preparation <= 1024,
        "the supervised preparation is {preparation} bytes"
    );
    let execution = future_size(
        |(e, a, t, s, c): (
            Executor<'_>,
            &AttemptContext,
            Option<&AttemptTelemetryContext>,
            &InvocationSupervisor,
            PlannedToolCall,
        )| e.execute_activity(a, t, s, c),
    );
    assert!(
        execution <= 16 * 1024,
        "the execution entry is {execution} bytes"
    );
}

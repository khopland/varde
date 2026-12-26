package io.github.khopland.varde.workflow;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static io.github.khopland.varde.workflow.WorkflowAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class WorkflowAssertionsTest {

    record Approval(String approver) {}

    record Cancellation(String who) {}

    record Stage(String name) {}

    interface OrderFlow extends WorkflowSpec<String, String> {}

    interface FailingFlow extends WorkflowSpec<String, String> {}

    private static final class ImperativeFlow implements FlowHandler<String, String> {
        @Override
        public String run(String input, Flow flow) {
            String v = flow.step("prep", () -> "p:" + input);
            Approval a = flow.await("approval", Approval.class);
            return v + ":" + a.approver();
        }
    }

    private final VardeWorkflows workflows = VardeWorkflows.builder()
        .defaultWorkflowOptions(o -> o.retryPolicy(RetryPolicy.none()))
        .handlers(
            Workflow.forSpec(OrderFlow.class)
                .step("validate", String.class, (run, _) -> "ok:" + run.input())
                .publish(new Stage("VALIDATED"))
                .await("wait-approval", Approval.class)
                .step("finalize", String.class, (run, ctx) -> {
                    Approval approval = ctx.probe(run, Approval.class).orElseThrow();
                    return run.input() + ":" + approval.approver();
                })
                .publish(new Stage("DONE"))
                .returns(String.class),
            Workflow.forSpec(FailingFlow.class)
                .doStep("book", (_, _) -> {})
                .compensate("unbook", (_, _) -> {})
                .doStep("ship", (_, _) -> {
                    throw new IllegalStateException("no ship");
                })
                .returns((_, _) -> "done"),
            new ImperativeFlow())
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .configure(workflows));

    private WorkflowTester tester() {
        return WorkflowTester.of(workflows, ext.tester());
    }

    @Test
    void assertsWaitingSignalsPublishedStateAndCompletion() {
        RunHandle<String> run = workflows.start(OrderFlow.class, "ord-1", "widget");
        tester().drive(run);

        assertThat(run)
            .isWaiting()
            .isWaitingFor(Approval.class)
            .isWaitingForAnyOf(Approval.class, Cancellation.class)
            .publishedState(Stage.class, new Stage("VALIDATED"))
            .hasPublishedState(Stage.class)
            .executedSteps("validate")
            .hasNoCompensations()
            .hasNoChildren();

        assertThatThrownBy(() -> assertThat(run).isWaitingFor(Cancellation.class))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("waiting for signal")
            .hasMessageContaining("--- Workflow Run Snapshot ---")
            .hasMessageContaining("Awaiting signals:");

        run.signal(Approval.class, new Approval("alice"), "sig-1");
        RunOutcome<String> outcome = tester().runToEnd(run);

        assertThat(outcome)
            .completed()
            .completedWith("widget:alice")
            .completedSatisfying(out -> org.assertj.core.api.Assertions.assertThat(out).endsWith("alice"));

        assertThat(run)
            .completed()
            .completedWith("widget:alice")
            .publishedState(Stage.class, new Stage("DONE"))
            .executedSteps("validate", "finalize")
            .executedStepsContaining("finalize")
            .hasSignalCount(1)
            .receivedSignals("sig-1")
            .hasNoCompensations()
            .hasFailedActivations(0);

        assertThat(workflows)
            .hasNoStuckRuns()
            .hasNoFailedRuns()
            .hasNoCompensationFailures()
            .hasRunCount(OrderFlow.class, RunStatus.COMPLETED, 1);
    }

    @Test
    void assertsWaitingSignalsOnImperativeFlow() {
        RunHandle<String> run = workflows.start(ImperativeFlow.class, "imp-1", "item");
        tester().drive(run);

        assertThat(run)
            .isWaiting()
            .isWaitingFor(Approval.class)
            .executedSteps("prep");

        run.signal(new Approval("bob"));
        tester().runToEnd(run);

        assertThat(run).completedWith("p:item:bob");
    }

    @Test
    void assertsFailureAndCompensationWithRichDiagnostics() {
        RunHandle<String> run = workflows.start(FailingFlow.class, "fail-1", "x");
        RunOutcome<String> outcome = tester().runToEnd(run);

        assertThat(outcome)
            .failed()
            .failedWith(IllegalStateException.class)
            .failedWith(IllegalStateException.class, "no ship")
            .failedWithMessageContaining("no ship");

        assertThat(run)
            .failed()
            .failedWith(IllegalStateException.class, "no ship")
            .executedSteps("book")
            .compensated("unbook");

        assertThatThrownBy(() -> assertThat(run).completedWith("anything"))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("Expected workflow run")
            .hasMessageContaining("Status: FAILED")
            .hasMessageContaining("Error: java.lang.IllegalStateException: no ship")
            .hasMessageContaining("--- Workflow Run Snapshot ---")
            .hasMessageContaining("Journal (");
    }

    @Test
    void assertsCancellationAndTermination() {
        RunHandle<String> cancelledRun = workflows.start(OrderFlow.class, "cancel-1", "w");
        tester().drive(cancelledRun);
        cancelledRun.cancel("user withdrew");
        RunOutcome<String> cancelledOutcome = tester().runToEnd(cancelledRun);

        assertThat(cancelledOutcome).cancelled().cancelledWithReason("user withdrew");
        assertThat(cancelledRun).cancelled().cancelledWithReason("user withdrew");

        RunHandle<String> terminatedRun = workflows.start(OrderFlow.class, "term-1", "w");
        tester().drive(terminatedRun);
        workflows.admin().terminate(terminatedRun.id(), "ops abort");

        assertThat(terminatedRun).terminated().terminatedWithReason("ops abort");
        assertThat(terminatedRun.outcome().orElseThrow()).terminated().terminatedWithReason("ops abort");
    }
}

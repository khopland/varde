package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.TaskDraft;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Fast in-memory unit tests for {@link Workflow#runner(WorkflowHandler)} without Postgres. */
final class WorkflowInMemoryTest {

    record Approval(String by, boolean approved) {}
    record Stage(String label) {}
    interface AuditTopic extends KeyTopicSpec {}
    interface ChildSpec extends WorkflowSpec<String, String> {}
    interface OrderSpec extends WorkflowSpec<List<String>, String> {}

    @Test
    void runsStepsLoopsSignalsChildrenAndCompensationsInMemory() {
        List<String> undoLog = new CopyOnWriteArrayList<>();

        WorkflowHandler<List<String>, String> handler = Workflow.forSpec(OrderSpec.class).method((input, flow) -> {
            flow.publish(new Stage("START"));
            List<String> upper = flow.mapParallel("upper", input, (branch, item) ->
                branch.step("item", () -> item.toUpperCase(Locale.ROOT)));
            String checked = flow.child("check", ChildSpec.class, String.join(",", upper));
            flow.sleep("wait", Duration.ofHours(1));
            WaitResult approval = flow.awaitAny("approval",
                Wait.signalWhere(Approval.class, Approval::approved), Wait.timer(Duration.ofHours(2)));
            flow.push("audit", TaskDraft.of(AuditTopic.class, flow.businessKey()));
            flow.publish(new Stage("DONE"));
            return checked + ":" + (approval instanceof WaitResult.Signalled signal ? signal.payload(Approval.class).by() : "");
        });

        WorkflowRunner<List<String>, String> runner = Workflow.runner(handler)
            .withChild(ChildSpec.class, in -> "OK(" + in + ")")
            .withSignal(new Approval("bob", false))
            .withSignal(new Approval("alice", true));

        RunOutcome<String> outcome = runner.run("ord-1", List.of("a", "b"));
        WorkflowAssertions.assertThat(outcome).completedWith("OK(A,B):alice");
        assertThat(runner.publishedState(Stage.class)).contains(new Stage("DONE"));
        assertThat(runner.pushedTasks()).hasSize(1);
        assertThat(runner.pushedTasks().getFirst().identifier()).isEqualTo("ord-1");

        // Failure triggers LIFO compensations in memory too
        WorkflowHandler<List<String>, String> failing = Workflow.forSpec(OrderSpec.class).method((_, flow) -> {
            flow.step("s1", () -> undoLog.add("do:s1"));
            flow.compensate("u1", () -> undoLog.add("undo:s1"));
            flow.step("s2", () -> undoLog.add("do:s2"));
            flow.compensate("u2", () -> undoLog.add("undo:s2"));
            throw new IllegalStateException("fail");
        });

        WorkflowAssertions.assertThat(Workflow.runner(failing).run("ord-2", List.of()))
            .failedWith(IllegalStateException.class, "fail");
        assertThat(undoLog).containsExactly("do:s1", "do:s2", "undo:s2", "undo:s1");
    }
}

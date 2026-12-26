package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.FailureLogs;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.LogLine;
import io.github.khopland.varde.junit.VardeExtension;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** What the steps of a run log is kept with the run's task, though they have threads of their own. */
final class WorkflowFailureLogsTest {

    interface Order extends WorkflowSpec<String, String> {}

    /** Throws on a thread that does not know the task's log. */
    private static void log(String message) {
        Objects.requireNonNull(TopicScope.log(), "no log here").add(Instant.now(), "INFO", "com.shop.Order", message);
    }

    private final VardeWorkflows workflows = VardeWorkflows.of(Workflow.forSpec(Order.class)
        .configure(options -> options.batchSize(10)).method((input, flow) -> {
            log(input + " begins");
            Flow.Fork<String> stock = flow.fork("stock", branch -> branch.step("reserve", () -> {
                log(input + " reserves");
                return "ok";
            }));
            stock.join();
            flow.step("pack", () -> "packed");
            flow.compensate("release", () -> {
                log(input + " cannot release");
                throw new IllegalStateException("the stock system is down");
            });
            throw new IllegalStateException("card refused");
        }));

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b.configure(workflows).failureLogs(FailureLogs.defaults()));

    @Test
    void theLinesOfARunStayWithItsOwnTask() {
        WorkflowTester runs = WorkflowTester.of(workflows, ext.tester());
        List<RunHandle<String>> both = List.of(runs.start(Order.class, "a", "order-a"), runs.start(Order.class, "b", "order-b"));
        for (RunHandle<String> run : both) {
            assertThatThrownBy(() -> runs.runToEnd(run)).hasMessageContaining("COMPENSATION_FAILED");
        }
        VardeAdmin admin = ext.varde().admin();
        List<VardeAdmin.AttemptError> last = admin.cluster().topics().stream()
            .flatMap(topic -> admin.topic(topic.name()).deadLetters(10).stream())
            .map(dead -> admin.attemptErrors(dead.taskId()).getFirst()).toList();
        assertThat(last).hasSize(2).allSatisfy(attempt -> {
            List<String> lines = attempt.logs().stream().map(LogLine::message).toList();
            String run = lines.getLast().substring(0, "order-a".length());
            assertThat(lines).as("those of the last attempt, which skips the finished step, and none of the other run")
                .containsExactly(run + " begins", run + " cannot release");
        });
    }
}

package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.TypeRef;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Fast in-memory unit tests for {@link Workflow#runner(WorkflowHandler)} without Postgres. */
final class WorkflowInMemoryTest {

    record Approval(String by, boolean approved) {}
    record Stage(String label) {}
    interface AuditTopic extends KeyTopicSpec {}
    interface ChildSpec extends WorkflowSpec<String, String> {}
    interface OrderSpec extends WorkflowSpec<List<String>, String> {}

    private static final Workflow.Key<String> ITEM = Workflow.Key.of("item", String.class);
    private static final Workflow.Key<List<String>> MAPPED =
        Workflow.Key.of("mapped", new TypeRef<List<String>>() {});

    private static final Workflow.Key<String> PREFIX = Workflow.Key.of("prefix", String.class);

    @Test
    void runsStepsMapParallelSignalsChildrenAndCompensationsInMemory() {
        List<String> undoLog = new CopyOnWriteArrayList<>();

        WorkflowHandler<List<String>, String> handler = Workflow.forSpec(OrderSpec.class)
            .publish(new Stage("START"))
            .mapParallel("upper", (run, _) -> run.input(), ITEM, MAPPED,
                (run, ctx) -> ctx.require(run, ITEM).toUpperCase(java.util.Locale.ROOT))
            .child("check", ChildSpec.class, (run, ctx) -> String.join(",", ctx.require(run, MAPPED)))
            .sleep("wait", Duration.ofHours(1))
            .await("approval", Approval.class)
                .timeout(Duration.ofHours(2))
                .where(Approval.class, (_, sig) -> sig != null && sig.approved())
                .onTimeout((_, _) -> WorkflowDecision.fail("expired"))
            .sameKey("audit", AuditTopic.class)
            .publish(new Stage("DONE"))
            .returns((run, ctx) -> ctx.require(run, String.class) + ":" + ctx.require(run, Approval.class).by());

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
        WorkflowHandler<List<String>, String> failing = Workflow.forSpec(OrderSpec.class)
            .doStep("s1", (_, _) -> undoLog.add("do:s1"))
                .compensate("u1", (_, _) -> undoLog.add("undo:s1"))
            .doStep("s2", (_, _) -> undoLog.add("do:s2"))
                .compensate("u2", (_, _) -> undoLog.add("undo:s2"))
            .doStep("boom", (_, _) -> { throw new IllegalStateException("fail"); })
            .build();

        WorkflowAssertions.assertThat(Workflow.runner(failing).run("ord-2", List.of()))
            .failedWith(IllegalStateException.class, "fail");
        assertThat(undoLog).containsExactly("do:s1", "do:s2", "undo:s2", "undo:s1");
    }

    @Test
    void runsBatchStepsInMemoryOverWholeBatch() {
        AtomicInteger batchCalls = new AtomicInteger();
        interface BatchSpec extends WorkflowSpec<String, String> {}

        WorkflowHandler<String, String> handler = Workflow.forSpec(BatchSpec.class)
            .prefetch("pf", (runs, ctx) -> ctx.register(PREFIX, "P:"))
            .stepBatch("bulk", String.class, (runs, ctx) -> {
                batchCalls.incrementAndGet();
                String prefix = ctx.require(PREFIX);
                return runs.stream().collect(Collectors.toMap(
                    Workflow.Run::id, r -> prefix + r.input() + "(" + runs.size() + ")"));
            })
            .returns(String.class);

        Map<String, RunOutcome<String>> res = Workflow.runner(handler).runBatch(Map.of(
            "k1", "x",
            "k2", "y",
            "k3", "z"
        ));
        assertThat(batchCalls.get()).isEqualTo(1);
        WorkflowAssertions.assertThat(res.get("k1")).completedWith("P:x(3)");
        WorkflowAssertions.assertThat(res.get("k3")).completedWith("P:z(3)");
    }
}

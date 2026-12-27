package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import io.github.khopland.varde.workflow.Journal.Entry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class ActivationTest {

    interface Splitting extends WorkflowSpec<String, String> {}

    interface Child extends WorkflowSpec<String, String> {}

    private final CompletableFuture<Boolean> working = new CompletableFuture<>();
    private final CompletableFuture<Boolean> firstSave = new CompletableFuture<>();
    private final CompletableFuture<Thread> otherBranch = new CompletableFuture<>();

    @Test
    void aDebuggerMakesOnlyADeadlineLongerThatNobodyHasSet() {
        InternalTopicRegistrar debugged = new InternalTopicRegistrar() {
            @Override
            public void register(InternalTopic<?> topic) {}

            @Override
            public Duration defaultDeadline(Duration usual) {
                assertThat(usual).isEqualTo(Duration.ofMinutes(10));
                return Duration.ofDays(1);
            }
        };
        Workflow<String, String> workflow = Workflow.forSpec(Splitting.class).method((_, _) -> "done");
        assertThat(WorkflowDefinition.of(workflow, _ -> {}, Map.of()).topicOptions(debugged).batchDeadline())
            .isEqualTo(Duration.ofDays(1));
        assertThat(WorkflowDefinition.of(workflow, _ -> {}, Map.of()).topicOptions(_ -> {}).batchDeadline())
            .isEqualTo(Duration.ofMinutes(10));
        assertThat(WorkflowDefinition.of(workflow, o -> o.activationDeadline(Duration.ofMinutes(10)), Map.of())
            .topicOptions(debugged).batchDeadline()).isEqualTo(Duration.ofMinutes(10));
    }

    /** The branch that waits to save must also save what the other one has failed to: its entries say that the child exists. */
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // a batch outlives an interrupt
    void whatABranchCouldNotSaveIsSavedWithTheNextOne() throws Exception {
        WorkflowDefinition<String, String> definition = WorkflowDefinition.of(Workflow.forSpec(Splitting.class)
            .method((_, flow) -> {
                Flow.Fork<String> a = flow.fork("a", branch -> {
                    working.join(); // or else the other branch waits for the child to be saved before it does its work
                    branch.startChild("child", Child.class, "x");
                    branch.step("after", () -> {});
                    return "";
                });
                Flow.Fork<String> b = flow.fork("b", branch -> {
                    branch.step("work", () -> {
                        working.complete(true);
                        firstSave.join();
                        otherBranch.complete(Thread.currentThread());
                    });
                    branch.step("more", () -> {});
                    return "";
                });
                flow.joinAll(List.of(a, b));
                return "done";
            }), _ -> {}, Map.of());
        Memory memory = new Memory();
        RunRow row = new RunRow(RunStore.newId(Instant.EPOCH), definition.name(), "k", null, null, 1, null,
            memory.values().encodeExactly("input", "x", String.class));
        Batch batch = new Batch(16);
        AtomicReference<Decision> decision = new AtomicReference<>();

        batch.execute("test", List.of(() -> decision.set(
            new Activation<>(definition, row, memory, batch, Runnable::run).run(1, List::of))));

        assertThat(decision.get()).isInstanceOf(Decision.Retry.class);
        assertThat(memory.saved.getLast()).satisfies(save -> {
            assertThat(Journal.decode(save.chunk().bytes())).extracting(Entry::path).contains("a/child", "b/work");
            assertThat(save.children()).hasSize(1);
            assertThat(save.messages()).hasSize(1);
        });
    }

    /** Fails to save the child once, when the other branch waits to do so as well. */
    private final class Memory implements Backend {
        private final List<Save> saved = new ArrayList<>();
        private final Values values = Values.live();

        @Override
        public void save(Save save) {
            if (!save.children().isEmpty() && firstSave.complete(true)) {
                Thread other = otherBranch.join();
                while (other.getState() != Thread.State.WAITING) {
                    Thread.yield(); // the other branch may need the only processor
                }
                throw new VardeException("The database is away");
            }
            saved.add(save);
        }

        @Override
        public Instant now() {
            return Instant.EPOCH;
        }

        @Override
        public Values values() {
            return values;
        }

        @Override
        public WorkflowObserver observer() {
            return WorkflowObserver.NOOP;
        }

        @Override
        public WorkflowOptions options(String workflow) {
            return WorkflowOptions.defaults();
        }

        @Override
        public <R extends @Nullable Object> R transact(SqlCode<R> code) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @Nullable UUID holder(String workflow, String key) {
            return null;
        }

        @Override
        public @Nullable Entry result(UUID run) {
            return null;
        }

        @Override
        public List<Message> cancelChildren(RunRow run) {
            return List.of();
        }
    }
}

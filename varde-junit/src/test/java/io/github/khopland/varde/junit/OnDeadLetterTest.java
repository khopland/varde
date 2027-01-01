package io.github.khopland.varde.junit;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** {@code TopicOptions.onDeadLetter}: the task that follows when another has failed for good. */
class OnDeadLetterTest {

    private static final TopicRef<String> CHECKOUT = TopicRef.of("odl-checkout", String.class);
    private static final TopicRef<String> UNDO = TopicRef.of("odl-undo", String.class);
    private static final TopicRef<String> IMPORT = TopicRef.of("odl-import", String.class);
    private static final TopicRef<Void> TELL = TopicRef.keyOnly("odl-tell");
    private static final TopicRef<Void> DONE = TopicRef.keyOnly("odl-done");

    private final List<Task<String>> undone = new CopyOnWriteArrayList<>();
    private final List<Task<Void>> told = new CopyOnWriteArrayList<>();
    private final List<String> keys = new CopyOnWriteArrayList<>();
    private final List<String> done = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .topic(CHECKOUT, o -> o.retryPolicy(RetryPolicy.standard().attempts(3)).onDeadLetter(UNDO), this::checkout)
        .topic(IMPORT, o -> o.retryPolicy(RetryPolicy.none()).onDeadLetter(TELL), this::checkout)
        .topic(UNDO, task -> {
            undone.add(task);
            return Decision.success();
        })
        .topic(TELL, task -> {
            told.add(task);
            return Decision.success();
        })
        .topic(DONE, task -> {
            done.add(String.valueOf(task.batchSummary()));
            return Decision.success();
        }));

    private Decision checkout(Task<String> task) {
        keys.add(task.idempotencyKey());
        return switch (task.requirePayload()) {
            case "fails" -> throw new IllegalStateException("The provider is away");
            case "gives up" -> Decision.deadLetter("The card was declined");
            case "filters" -> Decision.filtered("no longer needed");
            case "cancels" -> Decision.cancelled();
            default -> Decision.success();
        };
    }

    @Test
    void itFollowsTheLastAttemptWithWhatTheTaskHad() {
        long task = ext.varde().push(TaskDraft.builder(CHECKOUT, "order-1").payload("fails").header("tenant", "acme").build()).taskId();
        ext.tester().step(CHECKOUT);
        ext.tester().advanceClock(Duration.ofMinutes(10));
        ext.tester().step(CHECKOUT);
        ext.tester().step(UNDO);
        assertThat(undone).as("it is tried again").isEmpty();

        ext.tester().advanceClock(Duration.ofMinutes(10));
        ext.tester().step(CHECKOUT);
        ext.tester().step(UNDO);
        assertThat(undone).singleElement().satisfies(undo -> {
            assertThat(undo.identifier()).isEqualTo("order-1");
            assertThat(undo.payload()).isEqualTo("fails");
            assertThat(undo.header(HeaderKey.ofString("tenant"))).contains("acme");
            assertThat(undo.parentId()).isEqualTo(task);
            assertThat(undo.rootId()).isEqualTo(task);
            assertThat(undo.failures()).isZero();
            assertThat(undo.idempotencyKey()).startsWith("odl-undo:" + undo.id() + ":");
        });
        assertThat(ext.varde().admin().lineage(task)).extracting(TaskSummary::topic).contains(CHECKOUT.name(), UNDO.name());
    }

    @Test
    void itFollowsNothingElse() {
        for (String how : List.of("succeeds", "filters", "cancels")) {
            ext.varde().push(TaskDraft.of(CHECKOUT, how, how));
        }
        ext.varde().push(TaskDraft.of(CHECKOUT, "waits", "fails"));
        ext.varde().cancelPending(CHECKOUT, "waits");
        ext.tester().drain(CHECKOUT);
        ext.tester().step(UNDO);
        assertThat(keys).hasSize(3);
        assertThat(undone).isEmpty();
    }

    /** What the follow-up undid may have been done again. */
    @Test
    void aRevivedTaskThatFailsAgainGetsAnother() {
        long first = ext.varde().push(TaskDraft.of(CHECKOUT, "order-1", "gives up")).taskId();
        ext.tester().step(CHECKOUT);
        ext.varde().admin().tasks(first).revive();
        ext.tester().step(CHECKOUT);
        long second = ext.tester().task(CHECKOUT, "order-1").taskId();
        ext.tester().drain(UNDO);

        assertThat(keys).as("the revived task keeps its key").hasSize(2).containsOnly(keys.getFirst());
        assertThat(undone).extracting(Task::parentId).containsExactlyInAnyOrder(first, second);
        assertThat(undone).extracting(Task::idempotencyKey).doesNotHaveDuplicates().doesNotContain(keys.getFirst());
        assertThat(undone).extracting(Task::revivedFrom).containsOnlyNulls();
    }

    @Test
    void aBatchDoesNotWaitForIt() {
        long batch = ext.varde().batches().pushAll("import",
            List.of(TaskDraft.of(IMPORT, "row-1", "gives up"), TaskDraft.of(IMPORT, "row-2", "succeeds")), TaskDraft.of(DONE, "import")).batchId();
        ext.tester().drain(IMPORT);
        ext.tester().drain(DONE);
        assertThat(ext.varde().batches().get(batch).orElseThrow()).satisfies(info -> {
            assertThat(info.state()).isEqualTo(BatchInfo.State.COMPLETED);
            assertThat(info.total()).isEqualTo(2);
            assertThat(info.deadLettered()).isEqualTo(1);
        });
        assertThat(done).hasSize(1);

        ext.tester().drain(TELL);
        assertThat(told).singleElement().satisfies(tell -> {
            assertThat(tell.identifier()).isEqualTo("row-1");
            assertThat(tell.payload()).as("a key-only topic leaves it out").isNull();
            assertThat(tell.batchId()).isNull();
        });
    }
}

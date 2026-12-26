package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static io.github.khopland.varde.junit.VardeAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeAssertionsTest {

    @VardeName("orders")
    interface OrdersTopic extends TopicHandler<String> {}

    @VardeName("shipments")
    interface ShipmentsTopic extends TopicHandler<String> {}

    @VardeName("batch-items")
    interface BatchItemsTopic extends TopicHandler<String> {}

    @VardeName("batch-done")
    interface BatchDoneTopic extends TopicHandler<String> {}

    private final AtomicInteger failCount = new AtomicInteger();
    private final List<BatchSummary> summaries = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .handler(new OrdersTopic() {
                @Override
                public Decision handle(Task<String> task) {
                    String p = task.payload();
                    if ("skip".equals(p)) {
                        return Decision.filtered("not shippable");
                    }
                    if ("hold".equals(p)) {
                        return Decision.suspend("awaiting approval");
                    }
                    if ("boom".equals(p)) {
                        throw new IllegalStateException("payment gateway 503");
                    }
                    if ("flaky".equals(p) && failCount.incrementAndGet() <= 2) {
                        throw new IllegalArgumentException("transient glitch #" + failCount.get());
                    }
                    if ("detail".equals(p)) {
                        return Decision.success("processed fast");
                    }
                    task.push(TaskDraft.of(ShipmentsTopic.class, task.identifier(), "ship:" + p));
                    return Decision.success();
                }

                @Override
                public void configure(TopicOptions.Builder o) {
                    o.retryPolicy(RetryPolicy.exponential(Duration.ofMillis(10), Duration.ofMillis(100)).attempts(3));
                }
            })
            .handler((ShipmentsTopic) _ -> Decision.success())
            .handler((BatchItemsTopic) task -> "fail".equals(task.payload())
                ? Decision.deadLetter(new IllegalStateException("bad item"))
                : Decision.success())
            .handler((BatchDoneTopic) task -> {
                BatchSummary s = task.batchSummary();
                if (s != null) {
                    summaries.add(s);
                }
                return Decision.success();
            }));

    @Test
    void chainsAcrossTopicsTasksErrorsAndLineage() {
        ext.varde().push(TaskDraft.builder(OrdersTopic.class, "ok")
            .payload("item-1")
            .header("tenant", "acme")
            .build());
        ext.varde().push(OrdersTopic.class, "skipped", "skip");
        ext.varde().push(OrdersTopic.class, "held", "hold");
        ext.varde().push(OrdersTopic.class, "broken", "boom");
        ext.varde().push(OrdersTopic.class, "flaky-1", "flaky");
        ext.varde().push(OrdersTopic.class, "detailed", "detail");

        ext.tester().drain(OrdersTopic.class);

        assertThat(ext)
            .isHealthy()
            .topic(OrdersTopic.class)
                .wasPushed(6)
                .wasPushedWithIdentifiers("ok", "skipped", "held", "broken", "flaky-1", "detailed")
                .hasDeadLetters(1)
                .hasSuspended(1)
                .hasNoReady()
                .hasNoActive()
                .task("ok")
                    .succeeded()
                    .withNoFailures()
                    .withClaims(1)
                    .withHeader("tenant", "acme")
                    .withHeaders(Map.of("tenant", "acme"))
                    .andPushed(ShipmentsTopic.class, "ok")
                    .andTopic()
                .task("skipped")
                    .filteredWithReason("not shippable")
                    .andPushedNothing()
                    .andTopic()
                .task("held")
                    .suspendedWithReason("awaiting approval")
                    .andTopic()
                .task("broken")
                    .deadLettered()
                    .withError(IllegalStateException.class, "payment gateway 503")
                    .withFailures(3)
                    .withAttemptErrors(errors -> errors.hasSize(3))
                    .andTopic()
                .task("flaky-1")
                    .succeeded()
                    .withFailures(2)
                    .withClaims(3)
                    .andPushed(ShipmentsTopic.class)
                    .andTopic()
                .task("detailed")
                    .succeededWithDetail("processed fast")
                    .andTopic()
                .hasNoTask("never-pushed")
            .and()
            .topic(ShipmentsTopic.class)
                .wasPushed(2)
                .hasReady(2)
                .hasNoDeadLetters()
                .task("ok").isReady();

        assertThat(ext).topic(ShipmentsTopic.class)
            .pushedPayloads().containsExactly("ship:item-1", "ship:flaky");

        ext.tester().drain(ShipmentsTopic.class);

        assertThat(ext)
            .task(OrdersTopic.class, "ok")
                .lineage()
                    .hasSize(2)
                    .allSucceeded()
                    .hasNoDeadLetters()
                    .containsTopics(OrdersTopic.class, ShipmentsTopic.class)
                    .andTask()
                .and()
            .topic(ShipmentsTopic.class)
                .isEmpty()
                .hasNoDeadLetters();
    }

    @Test
    void worksWithVardeAndTopicEntryPoints() {
        Topic<String> orders = ext.varde().topic(OrdersTopic.class);
        orders.push("o-1", "item");
        ext.tester().drain(OrdersTopic.class);
        ext.tester().drain(ShipmentsTopic.class);

        assertThat(ext.varde())
            .isIdle()
            .hasNoDeadLetters()
            .task(orders, "o-1").succeeded().andPushed(ShipmentsTopic.class, "o-1");

        assertThat(orders)
            .isEmpty()
            .isNotPaused()
            .task("o-1").succeeded();

        VardeAdmin.TaskSummary summary = ext.tester().task(OrdersTopic.class, "o-1");
        assertThat(summary)
            .succeeded()
            .withNoFailures()
            .withClaims(1);
    }

    @Test
    void supportsPauseAndDiscardAssertions() {
        ext.varde().admin().topic(OrdersTopic.class).pause("maintenance", "alice");
        assertThat(ext).topic(OrdersTopic.class)
            .isPaused()
            .isPausedWithReason("maintenance");
        ext.varde().admin().topic(OrdersTopic.class).resume();
        assertThat(ext).topic(OrdersTopic.class).isNotPaused();

        ext.varde().push(OrdersTopic.class, "bad", "boom");
        ext.tester().drain(OrdersTopic.class);
        long taskId = ext.tester().task(OrdersTopic.class, "bad").taskId();
        ext.varde().admin().tasks(taskId).discard("duplicate", "bob");

        assertThat(ext)
            .hasNoDeadLetters()
            .task(OrdersTopic.class, "bad")
                .discarded()
                .discardedWithReason("duplicate");
    }

    @Test
    void assertsOnBatchesAndBatchSummaries() {
        long batchId = ext.varde().batches().create("import")
            .onComplete(BatchDoneTopic.class, "done", "done")
            .open();
        ext.varde().push(TaskDraft.builder(BatchItemsTopic.class, "a").payload("ok").batch(batchId).build());
        ext.varde().push(TaskDraft.builder(BatchItemsTopic.class, "b").payload("ok").batch(batchId).build());

        assertThat(ext).batch(batchId)
            .isOpen()
            .hasName("import")
            .hasTotal(2)
            .hasPending(2);

        ext.varde().batches().seal(batchId);

        assertThat(ext).batch(batchId).isSealed();

        ext.tester().drain(BatchItemsTopic.class);
        ext.tester().drain(BatchDoneTopic.class);

        assertThat(ext).batch(batchId)
            .isCompleted()
            .allSucceeded()
            .hasCounts(2, 0, 0, 0, 0)
            .and()
            .hasNoDeadLetters();

        assertThat(summaries.getFirst())
            .hasName("import")
            .allSucceeded()
            .hasTotal(2)
            .hasSucceeded(2)
            .hasDeadLettered(0);
    }

    @Test
    void failureMessagesIncludeRichStateDiagnostics() {
        ext.varde().push(OrdersTopic.class, "broken", "boom");
        ext.tester().drain(OrdersTopic.class);

        assertThatThrownBy(() -> assertThat(ext).task(OrdersTopic.class, "broken").succeeded())
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("Expected task 'broken' on topic 'orders' to be <succeeded>")
            .hasMessageContaining("but was <dead_letter>")
            .hasMessageContaining("--- Varde State Snapshot ---")
            .hasMessageContaining("Queue overview:")
            .hasMessageContaining("dead_letter=1")
            .hasMessageContaining("Attempt errors for orders/broken")
            .hasMessageContaining("IllegalStateException")
            .hasMessageContaining("Lineage (")
            .hasMessageContaining("Captured pushes (1):");

        assertThatThrownBy(() -> assertThat(ext).topic(OrdersTopic.class).task("typo-id").succeeded())
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("Expected task 'typo-id' to exist on topic 'orders'")
            .hasMessageContaining("--- Varde State Snapshot ---")
            .hasMessageContaining("Dead letters on 'orders'")
            .hasMessageContaining("broken");

        assertThatThrownBy(() -> assertThat(ext).hasNoDeadLetters())
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("Expected no dead letters across any topic")
            .hasMessageContaining("orders/broken")
            .hasMessageContaining("--- Varde State Snapshot ---");
    }

    @Test
    void capturedPushAssertionOnPlainVardeGivesClearError() {
        assertThatThrownBy(() -> assertThat(ext.varde()).topic(OrdersTopic.class).wasPushed(1))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("requires a VardeTester");
    }
}

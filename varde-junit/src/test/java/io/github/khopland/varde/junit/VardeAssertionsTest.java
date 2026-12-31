package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static io.github.khopland.varde.junit.VardeAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeAssertionsTest {

    static final TopicRef<String> ORDERS_TOPIC = TopicRef.of("orders", String.class);
    interface OrdersTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return ORDERS_TOPIC; }
    }

    static final TopicRef<String> SHIPMENTS_TOPIC = TopicRef.of("shipments", String.class);

    static final TopicRef<String> BATCH_ITEMS_TOPIC = TopicRef.of("batch-items", String.class);

    static final TopicRef<String> BATCH_DONE_TOPIC = TopicRef.of("batch-done", String.class);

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
                    task.push(TaskDraft.of(SHIPMENTS_TOPIC, task.identifier(), "ship:" + p));
                    return Decision.success();
                }

                @Override
                public void configure(TopicOptions.Builder o) {
                    o.retryPolicy(RetryPolicy.exponential(Duration.ofMillis(10), Duration.ofMillis(100)).attempts(3));
                }
            })
            .topic(SHIPMENTS_TOPIC, _ -> Decision.success())
            .topic(BATCH_ITEMS_TOPIC, task -> "fail".equals(task.payload())
                ? Decision.deadLetter(new IllegalStateException("bad item"))
                : Decision.success())
            .topic(BATCH_DONE_TOPIC, task -> {
                BatchSummary s = task.batchSummary();
                if (s != null) {
                    summaries.add(s);
                }
                return Decision.success();
            }));

    @Test
    void chainsAcrossTopicsTasksErrorsAndLineage() {
        ext.varde().push(TaskDraft.builder(ORDERS_TOPIC, "ok")
            .payload("item-1")
            .header("tenant", "acme")
            .build());
        ext.varde().push(ORDERS_TOPIC, "skipped", "skip");
        ext.varde().push(ORDERS_TOPIC, "held", "hold");
        ext.varde().push(ORDERS_TOPIC, "broken", "boom");
        ext.varde().push(ORDERS_TOPIC, "flaky-1", "flaky");
        ext.varde().push(ORDERS_TOPIC, "detailed", "detail");

        ext.tester().drain(ORDERS_TOPIC);

        assertThat(ext)
            .isHealthy()
            .topic(ORDERS_TOPIC)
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
                    .andPushed(SHIPMENTS_TOPIC, "ok")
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
                    .andPushed(SHIPMENTS_TOPIC)
                    .andTopic()
                .task("detailed")
                    .succeededWithDetail("processed fast")
                    .andTopic()
                .hasNoTask("never-pushed")
            .and()
            .topic(SHIPMENTS_TOPIC)
                .wasPushed(2)
                .hasReady(2)
                .hasNoDeadLetters()
                .task("ok").isReady();

        assertThat(ext).topic(SHIPMENTS_TOPIC)
            .pushedPayloads().containsExactly("ship:item-1", "ship:flaky");

        ext.tester().drain(SHIPMENTS_TOPIC);

        assertThat(ext)
            .task(ORDERS_TOPIC, "ok")
                .lineage()
                    .hasSize(2)
                    .allSucceeded()
                    .hasNoDeadLetters()
                    .containsTopics(ORDERS_TOPIC, SHIPMENTS_TOPIC)
                    .andTask()
                .and()
            .topic(SHIPMENTS_TOPIC)
                .isEmpty()
                .hasNoDeadLetters();
    }

    @Test
    void worksWithVardeAndTopicEntryPoints() {
        Topic<String> orders = ext.varde().topic(ORDERS_TOPIC);
        orders.push("o-1", "item");
        ext.tester().drain(ORDERS_TOPIC);
        ext.tester().drain(SHIPMENTS_TOPIC);

        assertThat(ext.varde())
            .isIdle()
            .hasNoDeadLetters()
            .task(orders, "o-1").succeeded().andPushed(SHIPMENTS_TOPIC, "o-1");

        assertThat(orders)
            .isEmpty()
            .isNotPaused()
            .task("o-1").succeeded();

        VardeAdmin.TaskSummary summary = ext.tester().task(ORDERS_TOPIC, "o-1");
        assertThat(summary)
            .succeeded()
            .withNoFailures()
            .withClaims(1);
    }

    @Test
    void supportsPauseAndDiscardAssertions() {
        ext.varde().admin().topic(ORDERS_TOPIC).pause("maintenance", "alice");
        assertThat(ext).topic(ORDERS_TOPIC)
            .isPaused()
            .isPausedWithReason("maintenance");
        ext.varde().admin().topic(ORDERS_TOPIC).resume();
        assertThat(ext).topic(ORDERS_TOPIC).isNotPaused();

        ext.varde().push(ORDERS_TOPIC, "bad", "boom");
        ext.tester().drain(ORDERS_TOPIC);
        long taskId = ext.tester().task(ORDERS_TOPIC, "bad").taskId();
        ext.varde().admin().tasks(taskId).discard("duplicate", "bob");

        assertThat(ext)
            .hasNoDeadLetters()
            .task(ORDERS_TOPIC, "bad")
                .discarded()
                .discardedWithReason("duplicate");
    }

    @Test
    void assertsOnBatchesAndBatchSummaries() {
        long batchId = ext.varde().batches().create("import")
            .onComplete(BATCH_DONE_TOPIC, "done", "done")
            .open();
        ext.varde().push(TaskDraft.builder(BATCH_ITEMS_TOPIC, "a").payload("ok").batch(batchId).build());
        ext.varde().push(TaskDraft.builder(BATCH_ITEMS_TOPIC, "b").payload("ok").batch(batchId).build());

        assertThat(ext).batch(batchId)
            .isOpen()
            .hasName("import")
            .hasTotal(2)
            .hasPending(2);

        ext.varde().batches().seal(batchId);

        assertThat(ext).batch(batchId).isSealed();

        ext.tester().drain(BATCH_ITEMS_TOPIC);
        ext.tester().drain(BATCH_DONE_TOPIC);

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
        ext.varde().push(ORDERS_TOPIC, "broken", "boom");
        ext.tester().drain(ORDERS_TOPIC);

        assertThatThrownBy(() -> assertThat(ext).task(ORDERS_TOPIC, "broken").succeeded())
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

        assertThatThrownBy(() -> assertThat(ext).topic(ORDERS_TOPIC).task("typo-id").succeeded())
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
        assertThatThrownBy(() -> assertThat(ext.varde()).topic(ORDERS_TOPIC).wasPushed(1))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("requires a VardeTester");
    }

    @Test
    void isDegradedAndIsDownDistinguishDegradedFromDown() {
        io.github.khopland.varde.Varde degraded = vardeWithStatus(io.github.khopland.varde.VardeHealth.Status.DEGRADED);
        io.github.khopland.varde.Varde down = vardeWithStatus(io.github.khopland.varde.VardeHealth.Status.DOWN);
        io.github.khopland.varde.Varde up = vardeWithStatus(io.github.khopland.varde.VardeHealth.Status.UP);

        assertThat(degraded).isDegraded();
        assertThatThrownBy(() -> assertThat(degraded).isDown()).isInstanceOf(AssertionError.class).hasMessageContaining("DEGRADED");

        assertThat(down).isDown();
        assertThatThrownBy(() -> assertThat(down).isDegraded()).isInstanceOf(AssertionError.class).hasMessageContaining("DOWN");

        assertThat(up).isHealthy();
        assertThatThrownBy(() -> assertThat(up).isDegraded()).isInstanceOf(AssertionError.class).hasMessageContaining("UP");
        assertThatThrownBy(() -> assertThat(up).isDown()).isInstanceOf(AssertionError.class).hasMessageContaining("UP");
    }

    private io.github.khopland.varde.Varde vardeWithStatus(io.github.khopland.varde.VardeHealth.Status status) {
        io.github.khopland.varde.VardeHealth health = io.github.khopland.varde.VardeHealth.builder(status).build();
        return (io.github.khopland.varde.Varde) java.lang.reflect.Proxy.newProxyInstance(
            io.github.khopland.varde.Varde.class.getClassLoader(),
            new Class<?>[] { io.github.khopland.varde.Varde.class },
            (_, method, _) -> switch (method.getName()) {
                case "health" -> health;
                case "isHealthy" -> status == io.github.khopland.varde.VardeHealth.Status.UP;
                case "admin" -> ext.varde().admin();
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }
}

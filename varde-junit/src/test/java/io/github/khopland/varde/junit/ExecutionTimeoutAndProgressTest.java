package io.github.khopland.varde.junit;


import io.github.khopland.varde.CompletedTask;
import io.github.khopland.varde.DeadLetterTask;
import io.github.khopland.varde.DecodeCheck;
import io.github.khopland.varde.QueueState;
import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.SelectorScope;
import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TopicRef;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TaskTimeoutException;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.BeforeEach;
import tools.jackson.databind.json.JsonMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link TopicOptions#executionTimeout()}, {@code Task.reportProgress}, and reviving dead letters with a raw payload. */
class ExecutionTimeoutAndProgressTest {

    record Order(String id, int amount) {}

    static final TopicRef<String> DIES_TOPIC = TopicRef.of("timeout-dies", String.class);
    interface DiesTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DIES_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .executionTimeout(Duration.ofMillis(150))
                .retryPolicy(RetryPolicy.none());
        }
    }

    static final TopicRef<String> RETRIES_TOPIC = TopicRef.of("timeout-retries", String.class);
    interface RetriesTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return RETRIES_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .executionTimeout(Duration.ofMillis(150))
                .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), Duration.ofMillis(1)).attempts(3));
        }
    }

    static final TopicRef<String> NOT_EXTENDED_TOPIC = TopicRef.of("timeout-not-extended", String.class);
    interface NotExtendedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return NOT_EXTENDED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .executionTimeout(Duration.ofMillis(150))
                .retryPolicy(RetryPolicy.none().deadLetterAt(TaskTimeoutException.class));
        }
    }

    static final TopicRef<String> PROGRESS_TOPIC = TopicRef.of("progress", String.class);
    interface ProgressTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return PROGRESS_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    static final TopicRef<Order> ORDERS_TOPIC = TopicRef.of("orders", Order.class);
    interface OrdersTopic extends TopicHandler<Order> {
        @Override default TopicRef<Order> topic() { return ORDERS_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).retryPolicy(RetryPolicy.none());
        }
    }

    private final AtomicInteger retriesCalls = new AtomicInteger();
    private final AtomicReference<Instant> extendedTo = new AtomicReference<>();
    private final CountDownLatch reported = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final AtomicReference<Order> lastOrder = new AtomicReference<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .heartbeatInterval(Duration.ofMillis(100))
        .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
        .handler((DiesTopic) _ -> {
            new CountDownLatch(1).await(); // until the timeout interrupts it
            return Decision.success();
        })
        .handler((RetriesTopic) _ -> {
            if (retriesCalls.incrementAndGet() == 1) {
                new CountDownLatch(1).await();
            }
            return Decision.success();
        })
        .handler((NotExtendedTopic) task -> {
            extendedTo.set(task.extendDeadline(Duration.ofHours(1)));
            new CountDownLatch(1).await();
            return Decision.success();
        })
        .handler((ProgressTopic) task -> {
            task.reportProgress(40, "halfway \"there\"");
            reported.countDown();
            release.await();
            return Decision.success();
        })
        .handler((OrdersTopic) task -> {
            Order order = task.payload();
            if (order == null || order.amount() < 0) {
                return Decision.deadLetter(new IllegalArgumentException("negative amount"));
            }
            lastOrder.set(order);
            return Decision.success();
        }));

    @BeforeEach
    void reset() {
        retriesCalls.set(0);
    }

    @Test
    void aHandlerPastItsExecutionTimeoutIsInterruptedAndFails() {
        ext.varde().push(TaskDraft.of(DIES_TOPIC, "hung", "x"));
        ext.awaitIdle(DIES_TOPIC, Duration.ofSeconds(10));

        List<DeadLetterTask> dead = ext.varde().admin().topic(DIES_TOPIC).deadLetters(5);
        assertThat(dead).hasSize(1);
        assertThat(dead.getFirst().lastError()).contains(TaskTimeoutException.class.getName())
            .contains("Execution timeout of PT0.15S exceeded");
    }

    @Test
    void aTimeoutIsRetriedByTheRetryPolicy() throws InterruptedException {
        ext.varde().push(TaskDraft.of(RETRIES_TOPIC, "slow-once", "x"));
        awaitOutcome(RETRIES_TOPIC); // the retry waits as scheduled, which awaitIdle does not wait for

        assertThat(retriesCalls.get()).isEqualTo(2);
        assertThat(ext.varde().admin().topic(RETRIES_TOPIC).recentOutcomes(5))
            .extracting(CompletedTask::outcome, CompletedTask::failures)
            .containsExactly(org.assertj.core.groups.Tuple.tuple(TaskOutcome.SUCCEEDED, 1));
    }

    private void awaitOutcome(TopicRef<?> topic) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (ext.varde().admin().topic(topic).recentOutcomes(1).isEmpty()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("The task did not finish");
            }
            Thread.sleep(20); // the next look
        }
    }

    @Test
    void extendDeadlineCannotMovePastTheExecutionTimeout() {
        Instant pushed = Instant.now();
        ext.varde().push(TaskDraft.of(NOT_EXTENDED_TOPIC, "greedy", "x"));
        ext.awaitIdle(NOT_EXTENDED_TOPIC, Duration.ofSeconds(10));

        assertThat(extendedTo.get()).isBefore(pushed.plusSeconds(60));
        assertThat(ext.varde().admin().topic(NOT_EXTENDED_TOPIC).deadLetters(5))
            .singleElement().satisfies(d -> assertThat(d.lastError()).contains("Execution timeout"));
    }

    @Test
    void timeoutMustBePositive() {
        assertThatThrownBy(() -> TopicOptions.builder().executionTimeout(Duration.ZERO).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(TopicOptions.builder().executionTimeout(Duration.ofSeconds(3)).build().toBuilder().build()
            .executionTimeout()).isEqualTo(Duration.ofSeconds(3));
    }

    @Test
    void progressShowsWithTheActiveTaskHereAndReachesTheDatabaseWithTheHeartbeat() throws Exception {
        long taskId = ext.varde().push(TaskDraft.of(PROGRESS_TOPIC, "p-1", "x")).taskId();
        try {
            assertThat(reported.await(10, TimeUnit.SECONDS)).isTrue();

            List<QueuedTask> active = ext.varde().admin().topic(PROGRESS_TOPIC).activeTasks(10);
            assertThat(active).singleElement().satisfies(task -> {
                assertThat(task.taskId()).isEqualTo(taskId);
                TaskProgress progress = task.progress();
                assertThat(progress).isNotNull();
                assertThat(progress.percent()).isEqualTo(40);
                assertThat(progress.detail()).isEqualTo("halfway \"there\"");
            });
            assertThat(ext.varde().admin().topic(PROGRESS_TOPIC).queuedTasks(QueueState.ACTIVE, 0, 10))
                .singleElement().satisfies(task -> assertThat(task.progress()).isNotNull());

            String stored = awaitStoredProgress(taskId);
            assertThat(stored).contains("\"p\": 40").contains("halfway \\\"there\\\"");
            try (Varde other = Varde.builder(ext.dataSource()).nodeName("other").producerOnly().build()) {
                other.start();
                assertThat(other.admin().topic(PROGRESS_TOPIC).activeTasks(10)).as("on another node").singleElement()
                    .satisfies(task -> assertThat(task.progress()).extracting(TaskProgress::percent, TaskProgress::detail)
                        .containsExactly(40, "halfway \"there\""));
            }
        } finally {
            release.countDown();
        }
        ext.awaitIdle(PROGRESS_TOPIC, Duration.ofSeconds(10));
        assertThat(ext.varde().admin().topic(PROGRESS_TOPIC).activeTasks(10)).isEmpty();
    }

    /** Waits for a heartbeat to write the task's progress to its node's row. */
    private String awaitStoredProgress(long taskId) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT (progress -> '" + taskId + "')::text FROM varde.node WHERE (progress -> '"
                     + taskId + "') IS NOT NULL")) {
                if (rs.next()) {
                    return rs.getString(1);
                }
            }
            Thread.sleep(20); // the next look; a heartbeat comes every 100 ms
        }
        throw new AssertionError("No heartbeat stored the progress of task " + taskId);
    }

    @Test
    void aDeadLetterIsRevivedWithAnEditedRawPayloadAndTheHistorySaysSo() {
        long dead = ext.varde().push(TaskDraft.of(ORDERS_TOPIC, "o-1", new Order("o-1", -5))).taskId();
        ext.awaitIdle(ORDERS_TOPIC, Duration.ofSeconds(10));
        VardeAdmin admin = ext.varde().admin().by("alice");

        assertThatThrownBy(() -> admin.reviveWithPayload(dead, "json", "{\"id\":".getBytes(StandardCharsets.UTF_8)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("cannot read");
        assertThat(admin.topic(ORDERS_TOPIC).deadLetters(5)).hasSize(1);

        Optional<Long> revived = admin.reviveWithPayload(dead, "json",
            "{\"id\":\"o-1\",\"amount\":5}".getBytes(StandardCharsets.UTF_8));
        assertThat(revived).isPresent();
        ext.awaitIdle(ORDERS_TOPIC, Duration.ofSeconds(10));

        assertThat(lastOrder.get()).isEqualTo(new Order("o-1", 5));
        assertThat(admin.topic(ORDERS_TOPIC).deadLetters(5)).isEmpty();
        assertThat(admin.reviveWithPayload(dead, "json", null)).isEmpty();
        assertThat(admin.find(revived.orElseThrow())).isPresent();
        assertThat(admin.reviveWithPayload(revived.orElseThrow(), "json", "{".getBytes(StandardCharsets.UTF_8))).as("no dead letter").isEmpty();
        assertThat(admin.history().ofTask(dead, null, 10)).anySatisfy(action -> {
            assertThat(action.kind()).isEqualTo(AdminAction.Kind.REVIVE);
            assertThat(action.who()).isEqualTo("alice");
            assertThat(action.detail()).isEqualTo("with a new payload");
        });
    }

    private void corruptPayload(long taskId, String json) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             java.sql.PreparedStatement st = conn.prepareStatement("UPDATE varde.task_outcome SET payload = ? WHERE task_id = ?")) {
            st.setBytes(1, json.getBytes(StandardCharsets.UTF_8));
            st.setLong(2, taskId);
            assertThat(st.executeUpdate()).isEqualTo(1);
        }
    }

    @Test
    void decodeCheckTellsWhichDeadLettersStillDecode() throws Exception {
        long good = ext.varde().push(TaskDraft.of(ORDERS_TOPIC, "good", new Order("good", -1))).taskId();
        long bad = ext.varde().push(TaskDraft.of(ORDERS_TOPIC, "bad", new Order("bad", -2))).taskId();
        ext.awaitIdle(ORDERS_TOPIC, Duration.ofSeconds(10));
        corruptPayload(bad, "{\"id\":\"bad\",\"amount\":\"lots\"}"); // as if the Order type had changed since

        List<DecodeCheck> checks =
            ext.varde().admin().checkDecode(SelectorScope.DEAD_LETTER, TaskSelector.builder(ORDERS_TOPIC).limit(10).build());

        assertThat(checks).extracting(DecodeCheck::taskId).containsExactly(good, bad);
        assertThat(checks.get(0).decodes()).isTrue();
        assertThat(checks.get(1).decodes()).isFalse();
        assertThat(checks.get(1).error()).isNotBlank();
        assertThat(ext.varde().admin().topic(ORDERS_TOPIC).deadLetters(5)).hasSize(2); // it changed nothing

        assertThatThrownBy(() -> ext.varde().admin().checkDecode(SelectorScope.DEAD_LETTER,
                TaskSelector.builder("nobody-runs-this").limit(1).build()))
            .isInstanceOf(IllegalStateException.class);
    }
}

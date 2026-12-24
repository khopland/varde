package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import io.github.khopland.varde.BatchContext;
import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A slow task occupies its own place in {@code concurrency} and nothing else: the tasks claimed with it are
 * committed without it, and the worker goes on claiming.
 *
 * <p>Every topic here has one worker slot, so nothing but that slot can pick up the work a slow task leaves.
 */
class SlowTaskTest {

    private static final Duration WAIT = Duration.ofSeconds(10);

    @VardeName("slow-fifo")
    interface FifoTopic extends TopicHandler<String> {}

    @VardeName("slow-singular")
    interface SingularTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.ordering(Ordering.SINGULAR);
        }
    }

    @VardeName("slow-context")
    interface ContextTopic extends TopicHandler<String> {}

    static final class Recorder implements BatchContext {
        private final Queue<Integer> batches;

        Recorder(Queue<Integer> batches) {
            this.batches = batches;
        }

        @Override
        public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
            batches.add(decisions.size());
            return Map.of();
        }
    }

    private final CountDownLatch release = new CountDownLatch(1);
    private final Map<String, Boolean> started = new ConcurrentHashMap<>();
    private final Queue<String> finished = new ConcurrentLinkedQueue<>();
    private final Queue<Integer> contextBatches = new ConcurrentLinkedQueue<>();
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger maxRunning = new AtomicInteger();
    private final AtomicInteger claimed = new AtomicInteger();
    private final AtomicInteger batchFinished = new AtomicInteger();

    private final TopicExtension counting = new TopicExtension() {
        @Override public String name() { return "counting"; }
        @Override public boolean appliesTo(String topic, TopicOptions options) { return topic.equals("slow-singular"); }
        @Override public @Nullable ClaimGate claimGate(String topic, TopicOptions options) {
            return new ClaimGate() {
                @Override public ClaimPermit beforeClaim(int maxTasks) { return ClaimPermit.allow(maxTasks); }
                @Override public void afterClaim(int allowed, int n) { claimed.addAndGet(n); }
                @Override public void onBatchFinished(int n) { batchFinished.addAndGet(n); }
            };
        }
    };

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .defaultTopicOptions(o -> o.concurrency(4).batchSize(10))
        .extension(counting)
        .batchContext(BatchContextRegistration.builder("recorder", (_, _) -> new Recorder(contextBatches))
            .bind(Recorder.class).topicNames("slow-context").build())
        .handler((FifoTopic) this::handle)
        .handler((SingularTopic) this::handle)
        .handler((ContextTopic) this::handle));

    private Decision handle(Task<String> task) throws InterruptedException {
        maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
        try {
            started.put(task.payload(), true);
            if (task.payload().startsWith("slow")) {
                release.await();
                if (task.payload().equals("slow-poison")) {
                    return Decision.deadLetter(new IllegalStateException("poison"));
                }
            } else if (task.payload().startsWith("brief")) {
                Thread.sleep(2);
            }
            finished.add(task.payload());
            return Decision.success();
        } finally {
            running.decrementAndGet();
        }
    }

    @AfterEach
    void releaseHandlers() {
        release.countDown();
    }

    @Test
    void tasksClaimedWithASlowTaskAreCommittedAndTheRestOfTheQueueRuns() {
        pushPaused(FifoTopic.class, "slow-fifo", 40);

        await(() -> finished.size() == 40);
        // Not only run but committed, while the slow task still runs
        await(() -> stats("slow-fifo").active() == 1 && stats("slow-fifo").ready() == 0);
        assertThat(started).containsKey("slow");
        assertThat(finished).doesNotContain("slow");

        release.countDown();
        ext.awaitIdle(FifoTopic.class, WAIT);
        assertThat(finished).hasSize(41).doesNotHaveDuplicates();
    }

    @Test
    void aSlowTaskClaimedAloneLeavesTheOtherPlacesFree() {
        ext.varde().push(FifoTopic.class, "k-slow", "slow");
        await(() -> started.containsKey("slow"));

        for (int i = 0; i < 10; i++) {
            ext.varde().push(FifoTopic.class, "k-" + i, "fast-" + i);
        }

        await(() -> finished.size() == 10);
        assertThat(finished).doesNotContain("slow");
    }

    @Test
    void slowTasksCountAgainstConcurrency() throws Exception {
        for (int i = 0; i < 3; i++) {
            ext.varde().push(FifoTopic.class, "s-" + i, "slow-" + i);
            String name = "slow-" + i;
            await(() -> started.containsKey(name));
        }
        for (int i = 0; i < 30; i++) {
            ext.varde().push(FifoTopic.class, "k-" + i, "brief-" + i);
        }
        await(() -> finished.size() == 30);
        assertThat(maxRunning).as("concurrency").hasValue(4);

        // The fourth place taken as well: nothing else may start
        ext.varde().push(FifoTopic.class, "s-3", "slow-3");
        await(() -> started.containsKey("slow-3"));
        ext.varde().push(FifoTopic.class, "late", "late");
        Thread.sleep(200);
        assertThat(started).doesNotContainKey("late");

        release.countDown();
        ext.awaitIdle(FifoTopic.class, WAIT);
        assertThat(finished).hasSize(35).doesNotHaveDuplicates();
        assertThat(maxRunning).hasValue(4);
    }

    @Test
    void singularKeyWaitsForItsSlowTaskAndOtherKeysDoNot() throws Exception {
        ext.varde().push(SingularTopic.class, "a", "slow");
        ext.varde().push(SingularTopic.class, "a", "after-slow");
        for (int i = 0; i < 20; i++) {
            ext.varde().push(SingularTopic.class, "b-" + i, "b-" + i);
        }
        await(() -> finished.size() == 20);
        Thread.sleep(100);
        assertThat(started).containsKey("slow").doesNotContainKey("after-slow");

        // Committing the straggler makes the key's next task claimable, without waiting for a poll (2 s)
        long released = System.nanoTime();
        release.countDown();
        await(() -> finished.contains("after-slow"));
        assertThat(Duration.ofNanos(System.nanoTime() - released)).isLessThan(Duration.ofMillis(1500));

        ext.awaitIdle(SingularTopic.class, WAIT);
        await(() -> batchFinished.get() == 22);
        assertThat(claimed).as("gate permits returned").hasValue(22);
    }

    @Test
    void aFailingSlowTaskIsRecordedWithoutTheTasksClaimedWithIt() {
        ext.varde().admin().topic("slow-fifo").pause();
        long poison = ext.varde().push(FifoTopic.class, "k-slow", "slow-poison").taskId();
        for (int i = 0; i < 3; i++) {
            ext.varde().push(FifoTopic.class, "k-" + i, "fast-" + i);
        }
        ext.varde().admin().topic("slow-fifo").resume();
        await(() -> finished.size() == 3 && stats("slow-fifo").active() == 1);

        release.countDown();
        ext.awaitIdle(FifoTopic.class, WAIT);

        assertThat(ext.varde().admin().topic("slow-fifo").deadLetters(10))
            .singleElement().satisfies(dead -> assertThat(dead.taskId()).isEqualTo(poison));
        assertThat(finished).hasSize(3);
    }

    @Test
    void cancellingASlowTaskInterruptsItAndFreesItsPlace() {
        long slow = ext.varde().push(FifoTopic.class, "k-slow", "slow").taskId();
        await(() -> started.containsKey("slow"));
        ext.varde().push(FifoTopic.class, "k", "fast");
        await(() -> finished.contains("fast"));

        assertThat(ext.varde().admin().tasks(slow).cancel()).isEqualTo(1);

        ext.awaitIdle(FifoTopic.class, WAIT);
        assertThat(running).hasValue(0);
        assertThat(finished).containsExactly("fast");
    }

    @Test
    void closeWaitsForASlowTaskAndCommitsIt() throws Exception {
        pushPaused(FifoTopic.class, "slow-fifo", 8);
        await(() -> finished.size() == 8);

        CompletableFuture<Void> closed = CompletableFuture.runAsync(() -> ext.varde().close());
        Thread.sleep(200);
        assertThat(closed).isNotDone();

        release.countDown();
        closed.get(10, TimeUnit.SECONDS);
        assertThat(finished).hasSize(9);
        try (var conn = ext.dataSource().getConnection(); var st = conn.createStatement();
             var rs = st.executeQuery("SELECT (SELECT count(*) FROM varde.run_queue), "
                 + "(SELECT count(*) FROM varde.task_outcome WHERE outcome = 1 AND claims = 1)")) {
            rs.next();
            assertThat(rs.getInt(1)).as("left in the queue").isZero();
            assertThat(rs.getInt(2)).as("succeeded on the first claim").isEqualTo(9);
        }
    }

    @Test
    void aBatchContextStillSpansItsWholeClaimedBatch() throws Exception {
        pushPaused(ContextTopic.class, "slow-context", 3);
        await(() -> finished.size() == 3);
        Thread.sleep(100);
        assertThat(contextBatches).isEmpty();

        release.countDown();
        ext.awaitIdle(ContextTopic.class, WAIT);
        assertThat(contextBatches).containsExactly(4);
    }

    /** Queues one slow task followed by {@code fast} others, so they are claimed together. */
    private void pushPaused(Class<? extends TopicSpec<String>> topic, String name, int fast) {
        ext.varde().admin().topic(name).pause();
        ext.varde().push(topic, "k-slow", "slow");
        for (int i = 0; i < fast; i++) {
            ext.varde().push(topic, "k-" + i, "fast-" + i);
        }
        ext.varde().admin().topic(name).resume();
    }

    private VardeAdmin.TopicStats stats(String topic) {
        return ext.varde().admin().topic(topic).stats();
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Condition not met within " + WAIT);
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted", e);
            }
        }
    }
}

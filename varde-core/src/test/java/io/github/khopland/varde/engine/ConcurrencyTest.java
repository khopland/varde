package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.ConcurrencyOverride;
import io.github.khopland.varde.extension.InternalTopic;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** The concurrency of a topic follows the database while nodes run, and nodes share out what is for all of them. */
class ConcurrencyTest {

    private static final long WAIT_NANOS = TimeUnit.SECONDS.toNanos(20);

    private HikariDataSource ds;
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger most = new AtomicInteger();
    private final AtomicInteger finished = new AtomicInteger();
    /** Each handler ends when it gets one. */
    private final Semaphore ends = new Semaphore(0);

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(20);
    }

    @AfterEach
    void closePool() {
        ds.close();
    }

    private Decision work() throws InterruptedException {
        most.accumulateAndGet(running.incrementAndGet(), Math::max);
        try {
            ends.acquire();
        } finally {
            running.decrementAndGet();
        }
        finished.incrementAndGet();
        return Decision.success();
    }

    private static TopicOptions options(int concurrency, int batchSize, @Nullable Integer cluster) {
        return TopicOptions.builder().concurrency(concurrency).batchSize(batchSize).clusterConcurrency(cluster)
            .pollInterval(Duration.ofMillis(20)).build();
    }

    private VardeEngine start(TopicOptions options) {
        return start(InternalTopic.of("mail", TestDb.STRING, options, _ -> work()));
    }

    private VardeEngine start(InternalTopic<String> topic) {
        VardeEngine varde = (VardeEngine) Varde.builder(ds).migrateSchema(false).listenNotifications(false)
            .heartbeatInterval(Duration.ofMillis(50)).nodeLease(Duration.ofSeconds(30)).internalTopic(topic).build();
        varde.start();
        return varde;
    }

    private static void push(Varde varde, int tasks) {
        varde.pushAll(IntStream.range(0, tasks).mapToObj(i -> TaskDraft.ofInternal("mail", TestDb.STRING, "k" + i, "v")).toList());
    }

    private static int concurrency(VardeEngine varde) {
        return varde.workers.values().iterator().next().concurrency();
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + WAIT_NANOS;
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("Timed out waiting for " + what).isLessThan(deadline);
            Thread.onSpinWait();
        }
    }

    private static void awaitShares(List<VardeEngine> nodes, Integer... shares) {
        await("the shares " + Arrays.toString(shares), () -> nodes.stream().map(ConcurrencyTest::concurrency).toList().equals(List.of(shares)));
    }

    /** Also from 1, where the only slot of the topic is in the middle of a handler. */
    @ParameterizedTest
    @CsvSource({ "1, 1", "1, 10", "3, 2", "4, 4" })
    void moreTasksRunWhileTheFirstOnesStillDo(int from, int batchSize) {
        try (VardeEngine varde = start(options(from, batchSize, null))) {
            push(varde, 40);
            await("the first tasks", () -> running.get() == from);

            varde.admin().topic("mail").setConcurrency(17, null);

            await("more tasks", () -> running.get() == 17);
            ends.release(40);
            await("all tasks", () -> finished.get() == 40);
            assertThat(most).hasValue(17);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 3, 10 })
    void fewerTasksRunOnceTheOldOnesAreDone(int batchSize) {
        try (VardeEngine varde = start(options(8, batchSize, null))) {
            push(varde, 30);
            await("the first tasks", () -> running.get() == 8);

            varde.admin().topic("mail").setConcurrency(2, null);

            await("the new limit", () -> concurrency(varde) == 2);
            assertThat(running).as("those that run are left alone").hasValue(8);
            ends.release(6);
            await("the tasks above the limit", () -> finished.get() == 6);
            await("what is left", () -> running.get() == 2);
            most.set(0);
            ends.release(20);
            await("more tasks", () -> finished.get() == 26 && running.get() == 2);
            assertThat(most).hasValueLessThanOrEqualTo(2);

            assertThat(varde.admin().topic("mail").clearConcurrency()).isTrue();
            await("the concurrency in the code", () -> concurrency(varde) == 8 && running.get() == 4);
            ends.release(4);
            await("all tasks", () -> finished.get() == 30);
        }
    }

    /** Whichever slots get done first, those that go on must not add to the old tasks that still run in the others. */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void oldTasksCountUntilTheyAreDone(boolean batches) {
        Set<String> free = ConcurrentHashMap.newKeySet();
        Set<String> runs = ConcurrentHashMap.newKeySet();
        Runnable work = () -> {
            String slot = Thread.currentThread().getName();
            runs.add(slot);
            while (!free.remove(slot) && !Thread.currentThread().isInterrupted()) {
                LockSupport.parkNanos(100_000);
            }
            runs.remove(slot);
            finished.incrementAndGet();
        };
        TopicOptions options = options(8, 1, null);
        try (VardeEngine varde = start(batches
                ? InternalTopic.batch("mail", TestDb.STRING, options, _ -> {
                    work.run();
                    return Map.of();
                })
                : InternalTopic.of("mail", TestDb.STRING, options, _ -> {
                    work.run();
                    return Decision.success();
                }))) {
            push(varde, 12);
            await("the first tasks", () -> runs.size() == 8);
            varde.admin().topic("mail").setConcurrency(2, null);
            await("the new limit", () -> concurrency(varde) == 2);

            IntStream.range(0, 6).forEach(slot -> free.add("varde-mail-" + slot));
            // A slot commits what it finished in the same transaction as its next claim
            await("six commits", () -> varde.admin().topic("mail").queuedTasks(null, 0, 20).size() == 6);
            assertThat(varde.admin().topic("mail").stats().active()).isEqualTo(2);
            free.add("varde-mail-6");
            await("a new task instead of the seventh", () -> finished.get() == 7 && runs.size() == 2);
            assertThat(runs).contains("varde-mail-7");
            free.add("varde-mail-7");
            await("both slots", () -> runs.equals(Set.of("varde-mail-0", "varde-mail-1")));
            await("the rest", () -> {
                free.addAll(runs);
                return finished.get() == 12;
            });
        }
    }

    @Test
    void aBatchHandlerCountsBatches() {
        InternalTopic<String> topic = InternalTopic.batch("mail", TestDb.STRING, options(1, 5, null), _ -> {
            work();
            return Map.of();
        });
        try (VardeEngine varde = start(topic)) {
            push(varde, 40);
            await("the first batch", () -> running.get() == 1);
            varde.admin().topic("mail").setConcurrency(3, null);
            await("three batches", () -> running.get() == 3);
            ends.release(40);
            await("all tasks", () -> varde.admin().topic("mail").stats().equals(new io.github.khopland.varde.VardeAdmin.TopicStats(0, 0, 0, 0, 0)));
            assertThat(most).hasValue(3);
        }
    }

    @Test
    void aNodeThatStartsLaterFollowsAtOnce() {
        try (VardeEngine first = start(options(8, 10, null))) {
            first.admin().topic("mail").setConcurrency(3, null);
        }
        try (VardeEngine second = start(options(8, 10, null))) {
            assertThat(concurrency(second)).isEqualTo(3);
        }
    }

    @Test
    void nodesShareOutALimitForTheCluster() {
        TopicOptions options = options(8, 10, 5);
        try (VardeEngine first = start(options)) {
            assertThat(concurrency(first)).isEqualTo(5);
            VardeEngine second = start(options);
            try (VardeEngine third = start(options)) {
                awaitShares(List.of(first, second, third), 2, 2, 1);

                first.admin().topic("mail").setConcurrency(null, 30);
                awaitShares(List.of(first, second, third), 8, 8, 8); // no more than each allows by itself
                first.admin().topic("mail").setConcurrency(20, 30);
                awaitShares(List.of(first, second, third), 10, 10, 10);
                first.admin().topic("mail").setConcurrency(4, 9);
                awaitShares(List.of(first, second, third), 3, 3, 3);

                second.close();
                awaitShares(List.of(first, third), 4, 4);
                push(first, 20);
                await("as many tasks as both may run", () -> running.get() == 8);
                ends.release(20);
                await("all tasks", () -> finished.get() == 20);
                assertThat(most).hasValue(8);
            } finally {
                second.close();
            }
        }
    }

    /** Nodes that run other topics take no share. */
    @Test
    void onlyNodesThatRunTheTopicCount() {
        try (VardeEngine _ = start(InternalTopic.of("other", TestDb.STRING, options(8, 10, null), _ -> Decision.success()));
             VardeEngine first = start(options(8, 10, 6)); VardeEngine second = start(options(8, 10, 6))) {
            awaitShares(List.of(first, second), 3, 3);
        }
    }

    @Test
    void aNodeWithoutAShareClaimsNothingUntilThereIsOne() {
        VardeEngine first = start(options(8, 10, 1));
        try (VardeEngine second = start(options(8, 10, 1))) {
            awaitShares(List.of(first, second), 1, 0);
            push(first, 3);
            await("the first task", () -> running.get() == 1);
            TopicWorker<?> worker = second.workers.values().iterator().next();
            await("the node without a share to rest", () -> !worker.isBusy());
            assertThat(worker.nextPoll()).as("it has no reason to look for tasks").isEmpty();
            long waiting = second.admin().topic("mail").queuedTasks(null, 0, 10).getLast().taskId();
            assertThat(second.admin().explain(waiting).orElseThrow().reasons())
                .filteredOn(reason -> reason.cause() == TaskExplanation.Cause.NODE_BUSY).singleElement()
                .satisfies(reason -> assertThat(reason.message()).contains("leaves none for this node"));

            ends.release(1);
            await("the first node to go on", () -> finished.get() == 1 && running.get() == 1);
            ends.release(2);
            await("the rest", () -> finished.get() == 3);
            assertThat(most).hasValue(1);
            first.close();
            await("the other node to take over", () -> concurrency(second) == 1);
            push(second, 1);
            ends.release(1);
            await("its task", () -> finished.get() == 4);
        } finally {
            first.close();
        }
    }

    @Test
    void theHistorySaysWhoChangedIt() {
        try (VardeEngine varde = start(options(8, 10, null))) {
            ConcurrencyOverride set = varde.admin().by("kari").topic("mail").setConcurrency(4, 9);
            assertThat(set).isEqualTo(varde.admin().topic("mail").concurrency().orElseThrow());
            assertThat(set.perNode()).isEqualTo(4);
            assertThat(set.cluster()).isEqualTo(9);
            assertThat(set.updatedBy()).isEqualTo("kari");
            assertThat(varde.admin().topic("mail").setConcurrency(null, 7).perNode()).as("it replaces all of it").isNull();
            assertThat(varde.admin().cluster().concurrencies()).extracting(ConcurrencyOverride::cluster).containsExactly(7);
            assertThat(varde.admin().topic("mail").clearConcurrency()).isTrue();
            assertThat(varde.admin().cluster().concurrencies()).isEmpty();
            Map<AdminAction.Kind, @Nullable String> details = new HashMap<>();
            varde.admin().history().latest(null, 10).reversed().forEach(action -> details.putIfAbsent(action.kind(), action.detail()));
            assertThat(details).containsEntry(AdminAction.Kind.SET_CONCURRENCY, "4 per node, 9 in the cluster")
                .containsEntry(AdminAction.Kind.CLEAR_CONCURRENCY, null);
        }
    }
}

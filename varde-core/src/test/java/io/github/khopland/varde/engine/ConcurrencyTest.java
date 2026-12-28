package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.ConcurrencyOverride;
import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.extension.InternalTopic;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** The concurrency of a topic follows the database while nodes run. */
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

    private static TopicOptions options(int concurrency, int batchSize) {
        return TopicOptions.builder().concurrency(concurrency).batchSize(batchSize)
            .pollInterval(Duration.ofMillis(20)).build();
    }

    private VardeEngine start(TopicOptions options) {
        return start(InternalTopic.of("mail", TestDb.STRING, options, _ -> work()));
    }

    private VardeEngine start(InternalTopic<String> topic) {
        return start(topic, builder -> builder);
    }

    private VardeEngine start(InternalTopic<String> topic, UnaryOperator<Varde.Builder> more) {
        VardeEngine varde = (VardeEngine) more.apply(Varde.builder(ds).migrateSchema(false).listenNotifications(false)
            .heartbeatInterval(Duration.ofMillis(50)).nodeLease(Duration.ofSeconds(30)).internalTopic(topic)).build();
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

    /** Also from 1, where the only slot of the topic is in the middle of a handler. */
    @ParameterizedTest
    @CsvSource({ "1, 1", "1, 10", "3, 2", "4, 4" })
    void moreTasksRunWhileTheFirstOnesStillDo(int from, int batchSize) {
        try (VardeEngine varde = start(options(from, batchSize))) {
            push(varde, 40);
            await("the first tasks", () -> running.get() == from);

            varde.admin().topic("mail").setConcurrency(17);

            await("more tasks", () -> running.get() == 17);
            ends.release(40);
            await("all tasks", () -> finished.get() == 40);
            assertThat(most).hasValue(17);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 3, 10 })
    void fewerTasksRunOnceTheOldOnesAreDone(int batchSize) {
        try (VardeEngine varde = start(options(8, batchSize))) {
            push(varde, 30);
            await("the first tasks", () -> running.get() == 8);

            varde.admin().topic("mail").setConcurrency(2);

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
        TopicOptions options = options(8, 1);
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
            varde.admin().topic("mail").setConcurrency(2);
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

    /** With a context, a slot takes nothing more until its batch is done, so it must not keep the room for that. */
    @Test
    void aSlotWithHalfABatchLeavesTheRestOfItsRoomToOthers() {
        Map<String, String> slots = new ConcurrentHashMap<>();
        Set<String> free = ConcurrentHashMap.newKeySet();
        Set<String> runs = ConcurrentHashMap.newKeySet();
        InternalTopic<String> topic = InternalTopic.of("mail", TestDb.STRING, options(6, 2), task -> {
            runs.add(task.identifier());
            while (!free.contains(task.identifier()) && !Thread.currentThread().isInterrupted()) {
                LockSupport.parkNanos(100_000);
            }
            runs.remove(task.identifier());
            return Decision.success();
        });
        try (VardeEngine varde = start(topic, builder -> builder.claimContext(ClaimContextRegistration.of(Batch.class, (_, tasks) -> {
            tasks.forEach(task -> slots.put(task.identifier(), Thread.currentThread().getName()));
            return new Batch();
        })))) {
            push(varde, 6);
            await("three full slots", () -> runs.size() == 6);
            varde.admin().topic("mail").setConcurrency(4);
            await("the new limit", () -> concurrency(varde) == 4);
            slots.forEach((task, slot) -> {
                if (!slot.equals("varde-mail-2")) {
                    free.add(task);
                }
            });
            await("only the tasks above the limit", () -> varde.admin().topic("mail").queuedTasks(null, 0, 20).size() == 2);

            varde.push(TaskDraft.ofInternal("mail", TestDb.STRING, "one", "v"));
            await("half a batch", () -> runs.contains("one"));
            varde.push(TaskDraft.ofInternal("mail", TestDb.STRING, "two", "v"));
            await("half a batch in the other slot", () -> runs.contains("two"));
            assertThat(runs).hasSize(4);
            assertThat(slots.get("two")).isNotEqualTo(slots.get("one")).isNotEqualTo("varde-mail-2");
            free.addAll(runs);
        }
    }

    private static final class Batch implements ClaimContext {}

    @Test
    void aBatchHandlerCountsBatches() {
        InternalTopic<String> topic = InternalTopic.batch("mail", TestDb.STRING, options(1, 5), _ -> {
            work();
            return Map.of();
        });
        try (VardeEngine varde = start(topic)) {
            push(varde, 40);
            await("the first batch", () -> running.get() == 1);
            varde.admin().topic("mail").setConcurrency(3);
            await("three batches", () -> running.get() == 3);
            ends.release(40);
            await("all tasks", () -> varde.admin().topic("mail").stats().equals(new io.github.khopland.varde.VardeAdmin.TopicStats(0, 0, 0, 0, 0)));
            assertThat(most).hasValue(3);
        }
    }

    @Test
    void aNodeThatStartsLaterFollowsAtOnce() {
        try (VardeEngine first = start(options(8, 10))) {
            first.admin().topic("mail").setConcurrency(3);
        }
        try (VardeEngine second = start(options(8, 10))) {
            assertThat(concurrency(second)).isEqualTo(3);
        }
    }

    @Test
    void theHistorySaysWhoChangedIt() {
        try (VardeEngine varde = start(options(8, 10))) {
            ConcurrencyOverride set = varde.admin().by("kari").topic("mail").setConcurrency(4);
            assertThat(set).isEqualTo(varde.admin().topic("mail").concurrency().orElseThrow());
            assertThat(set.perNode()).isEqualTo(4);
            assertThat(set.updatedBy()).isEqualTo("kari");
            assertThat(varde.admin().topic("mail").setConcurrency(7).perNode()).isEqualTo(7);
            assertThat(varde.admin().cluster().concurrencies()).extracting(ConcurrencyOverride::perNode).containsExactly(7);
            assertThat(varde.admin().topic("mail").clearConcurrency()).isTrue();
            assertThat(varde.admin().cluster().concurrencies()).isEmpty();
            Map<AdminAction.Kind, @Nullable String> details = new HashMap<>();
            varde.admin().history().latest(null, 10).reversed().forEach(action -> details.putIfAbsent(action.kind(), action.detail()));
            assertThat(details).containsEntry(AdminAction.Kind.SET_CONCURRENCY, "4 per node")
                .containsEntry(AdminAction.Kind.CLEAR_CONCURRENCY, null);
        }
    }
}

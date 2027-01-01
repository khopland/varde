package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.ConcurrencyOverride;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicStats;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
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
import org.junit.jupiter.api.RepeatedTest;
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
    /** What {@link #untilFree} runs now, which of it may end, and in which slot each task was claimed. */
    private final Set<String> runs = ConcurrentHashMap.newKeySet();
    private final Set<String> free = ConcurrentHashMap.newKeySet();
    private final Map<String, String> slots = new ConcurrentHashMap<>();
    /** How many tasks each claim got. */
    private final List<Integer> claims = new CopyOnWriteArrayList<>();
    private final VardeObserver observer = new VardeObserver() {
        @Override
        public void onEvent(TaskEvent event) {
            if (event instanceof TaskEvent.Claimed claimed) {
                claimed.runs().forEach(run -> slots.put(run.identifier(), Thread.currentThread().getName()));
                claims.add(claimed.runs().size());
            }
        }
    };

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

    private static int batchSize(VardeEngine varde) {
        return varde.workers.values().iterator().next().batchSize();
    }

    private static boolean isBusy(VardeEngine varde) {
        return varde.workers.values().iterator().next().isBusy();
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

    /**
     * With a context, a slot takes nothing more until its batch is done, so it must not keep the room for that. Often the
     * other slot looks while the claim is under way, and has to hear of the room that this leaves.
     */
    @RepeatedTest(5)
    void aSlotWithHalfABatchLeavesTheRestOfItsRoomToOthers() {
        try (VardeEngine varde = start(untilFree(options(6, 2)), builder -> builder.observer(observer)
                .claimContext(ClaimContextRegistration.of(Batch.class, (_, _) -> new Batch())))) {
            push(varde, 6);
            await("three full slots", () -> runs.size() == 6);
            varde.admin().topic("mail").setConcurrency(4);
            await("the new limit", () -> concurrency(varde) == 4);
            free.addAll(tasksOf(0));
            free.addAll(tasksOf(1));
            await("only the tasks above the limit", () -> unfinished(varde) == 2);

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

    private InternalTopic<String> untilFree(TopicOptions options) {
        return InternalTopic.of("mail", TestDb.STRING, options, task -> {
            runs.add(task.identifier());
            while (!free.contains(task.identifier()) && !Thread.currentThread().isInterrupted()) {
                LockSupport.parkNanos(100_000);
            }
            runs.remove(task.identifier());
            return Decision.success();
        });
    }

    private List<String> tasksOf(int slot) {
        return slots.entrySet().stream().filter(e -> e.getValue().equals("varde-mail-" + slot)).map(Map.Entry::getKey).toList();
    }

    private static int unfinished(VardeEngine varde) {
        return varde.admin().topic("mail").queuedTasks(null, 0, 200).size();
    }

    @Test
    void aSlotWithSeveralOldTasksCountsEachOfThem() {
        try (VardeEngine varde = start(untilFree(options(8, 4)), builder -> builder.observer(observer))) {
            push(varde, 12);
            await("two full slots", () -> runs.size() == 8);
            List<String> first = tasksOf(0);
            List<String> second = tasksOf(1);
            assertThat(List.of(first, second)).allSatisfy(tasks -> assertThat(tasks).hasSize(4));
            varde.admin().topic("mail").setConcurrency(2);
            await("the new limit", () -> concurrency(varde) == 2);

            // A slot commits what it finished in the same transaction as its next claim
            free.add(first.getFirst());
            await("one commit", () -> unfinished(varde) == 11);
            free.addAll(first);
            await("four commits", () -> unfinished(varde) == 8);
            assertThat(varde.admin().topic("mail").stats().active()).as("only those of the other slot").isEqualTo(4);

            int before = claims.size();
            free.addAll(second.subList(0, 3));
            await("a new task beside the last old one", () -> claims.size() > before);
            assertThat(claims.getLast()).isEqualTo(1);
            await("the rest", () -> {
                free.addAll(runs);
                return unfinished(varde) == 0;
            });
        }
    }

    /** What a slot is about to claim is not in any list of running tasks yet, and no other slot may use that room. */
    @Test
    void aClaimThatIsUnderWayCountsAsWell() {
        HeldGate gate = new HeldGate();
        try (VardeEngine varde = start(untilFree(options(9, 3)), builder -> builder.observer(observer).extension(gate))) {
            push(varde, 20);
            await("three full slots", () -> runs.size() == 9);
            List<List<String>> old = List.of(tasksOf(0), tasksOf(1));
            varde.admin().topic("mail").setConcurrency(6);
            await("the new limit", () -> concurrency(varde) == 6);
            free.addAll(old.get(0).subList(0, 2));
            free.add(old.get(1).getFirst());
            await("as many as the limit allows", () -> unfinished(varde) == 17);

            gate.holds = true;
            free.add(old.get(1).get(1));
            await("a claim for the one that is done", () -> gate.held != null);
            int other = "varde-mail-0".equals(gate.held) ? 1 : 0;
            String last = old.get(other).getLast();
            free.add(last);
            // It commits that in the same transaction as its next claim
            await("the other slot", () -> varde.admin().topic("mail").queuedTasks(null, 0, 200).stream()
                .noneMatch(task -> task.identifier().equals(last)));
            assertThat(gate.asked).as("one for each that is done").containsExactly(1, 1);
            gate.holds = false;
            await("the rest", () -> {
                free.addAll(runs);
                return unfinished(varde) == 0;
            });
        } finally {
            gate.holds = false;
        }
    }

    /** Keeps the first slot that asks waiting for as long as it holds. */
    private static final class HeldGate implements TopicExtension {
        private final List<Integer> asked = new CopyOnWriteArrayList<>();
        private volatile boolean holds;
        private volatile @Nullable String held;

        @Override
        public String name() {
            return "held";
        }

        @Override
        public ClaimGate claimGate(String topic, TopicOptions options) {
            return max -> {
                if (holds && isFirst(max)) {
                    while (holds && !Thread.currentThread().isInterrupted()) {
                        LockSupport.parkNanos(100_000);
                    }
                }
                return ClaimGate.ClaimPermit.allow(max);
            };
        }

        private synchronized boolean isFirst(int max) {
            asked.add(max);
            if (held != null) {
                return false;
            }
            held = Thread.currentThread().getName();
            return true;
        }
    }

    @Test
    void anOldBatchCountsAsOne() {
        InternalTopic<String> topic = InternalTopic.batch("mail", TestDb.STRING, options(3, 2), tasks -> {
            String slot = Thread.currentThread().getName();
            runs.add(slot);
            claims.add(tasks.size());
            while (!free.remove(slot) && !Thread.currentThread().isInterrupted()) {
                LockSupport.parkNanos(100_000);
            }
            runs.remove(slot);
            return Map.of();
        });
        try (VardeEngine varde = start(topic)) {
            push(varde, 10);
            await("three batches", () -> claims.size() == 3);
            varde.admin().topic("mail").setConcurrency(2);
            await("the new limit", () -> concurrency(varde) == 2);
            free.addAll(List.of("varde-mail-0", "varde-mail-1"));
            await("a new batch beside the old one", () -> claims.size() == 4);
            assertThat(claims).as("full batches").containsExactly(2, 2, 2, 2);
            assertThat(runs).hasSize(2).contains("varde-mail-2");
            await("the rest", () -> {
                free.addAll(runs);
                return unfinished(varde) == 0;
            });
        }
    }

    /** One slot runs all that the topic may, and smaller batches leave room for more slots. */
    @Test
    void oldTasksCountAlsoWhenOnlyTheBatchesGetSmaller() {
        try (VardeEngine varde = start(untilFree(options(4, 4)), builder -> builder.observer(observer))) {
            push(varde, 12);
            await("a full slot", () -> runs.size() == 4);
            int before = claims.size();
            varde.admin().topic("mail").setConcurrency(s -> s.batchSize(2));
            await("the new batch size", () -> batchSize(varde) == 2);
            free.add(tasksOf(0).getFirst());
            await("the next claim", () -> claims.size() > before);
            assertThat(claims.get(before)).as("beside the three old ones").isEqualTo(1);
            await("the rest", () -> {
                free.addAll(runs);
                return unfinished(varde) == 0;
            });
        }
    }

    /** With heartbeats so far apart that only the test says what the worker is to follow. */
    private VardeEngine startAlone(TopicOptions options) {
        return start(InternalTopic.of("mail", TestDb.STRING, options, _ -> work()),
            builder -> builder.heartbeatInterval(Duration.ofMinutes(1)).nodeLease(Duration.ofMinutes(5)));
    }

    @Test
    void saysWhetherWhatItFollowsHasChanged() {
        ConcurrencyOverride share = ConcurrencyOverride.builder("mail", Instant.now()).globalMax(5).build();
        ConcurrencyOverride own = ConcurrencyOverride.builder("mail", Instant.now()).perNode(5).build();
        try (VardeEngine varde = startAlone(options(8, 1))) {
            TopicWorker<?> worker = varde.workers.values().iterator().next();
            assertThat(worker.applyOverride(null, 3, 1)).as("no limit to share").isFalse();
            assertThat(worker.applyOverride(share, 3, 1)).isTrue();
            assertThat(worker.concurrency()).isEqualTo(2);
            assertThat(worker.applyOverride(share, 3, 1)).as("nothing new").isFalse();
            assertThat(worker.applyOverride(share, 3, 0)).as("another rank, same share").isTrue();
            assertThat(worker.applyOverride(share, 4, 0)).as("another node, same share").isTrue();
            assertThat(worker.concurrency()).isEqualTo(2);
            assertThat(worker.applyOverride(share, 1, 0)).as("alone").isTrue();
            assertThat(worker.concurrency()).isEqualTo(5);
            assertThat(worker.applyOverride(own, 1, 0)).as("another limit, same concurrency").isTrue();
            assertThat(worker.applyOverride(own, 2, 1)).as("no limit to share").isFalse();
            assertThat(worker.applyOverride(null, 2, 1)).isTrue();
            assertThat(worker.concurrency()).isEqualTo(8);
        }
    }

    @Test
    void aSlotThatTheLimitLeavesNothingWaitsAndDoesNotCount() {
        ClosedGate closed = new ClosedGate();
        try (VardeEngine varde = start(untilFree(options(2, 1)), builder -> builder.extension(closed))) {
            TopicWorker<?> worker = varde.workers.values().iterator().next();
            await("the gate", () -> worker.gatedUntil().isPresent());
            varde.admin().topic("mail").setConcurrency(1);
            await("the new limit", () -> concurrency(varde) == 1);
            for (int i = 0; i < 3; i++) { // so that the other slot has looked as well
                int before = closed.asked.get();
                worker.wakeAll();
                await("the slot in use asks again", () -> closed.asked.get() > before);
            }
            await("the gate, which holds back the only slot in use", () -> worker.gatedUntil().isPresent());
            await("both slots sleep", () -> !worker.isBusy());
        }
    }

    @Test
    void batchesFillATopicWhenAllSlotsHaveOne() {
        InternalTopic<String> topic = InternalTopic.batch("mail", TestDb.STRING, options(2, 2), _ -> {
            work();
            return Map.of();
        });
        try (VardeEngine varde = start(topic)) {
            TopicWorker<?> worker = varde.workers.values().iterator().next();
            push(varde, 2);
            await("one batch", () -> running.get() == 1);
            assertThat(worker.isFull()).isFalse();
            push(varde, 2);
            await("two batches", () -> running.get() == 2);
            assertThat(worker.isFull()).isTrue();
            ends.release(4);
        }
    }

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
            await("all tasks", () -> varde.admin().topic("mail").stats().equals(new TopicStats(0, 0, 0, 0, 0)));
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

    @Test
    void partialOverridesAndHistoryDetailsAndLegacyJsonbRowsWork() throws Exception {
        try (VardeEngine varde = start(options(8, 10))) {
            ConcurrencyOverride full = varde.admin().by("kari").topic("mail")
                .setConcurrency(s -> s.perNode(40).globalMax(120).batchSize(20));
            assertThat(full.perNode()).isEqualTo(40);
            assertThat(full.globalMax()).isEqualTo(120);
            assertThat(full.batchSize()).isEqualTo(20);
            assertThat(full.updatedBy()).isEqualTo("kari");
            assertThat(varde.admin().topic("mail").concurrency()).contains(full);

            ConcurrencyOverride globalOnly = varde.admin().topic("mail").setConcurrency(s -> s.globalMax(60));
            assertThat(globalOnly.perNode()).isNull();
            assertThat(globalOnly.globalMax()).isEqualTo(60);
            assertThat(globalOnly.batchSize()).isNull();

            ConcurrencyOverride batchOnly = varde.admin().topic("mail").setConcurrency(s -> s.batchSize(15));
            assertThat(batchOnly.perNode()).isNull();
            assertThat(batchOnly.globalMax()).isNull();
            assertThat(batchOnly.batchSize()).isEqualTo(15);

            List<String> details = varde.admin().history().ofTopic("mail", null, 10).stream()
                .filter(a -> a.kind() == AdminAction.Kind.SET_CONCURRENCY)
                .map(AdminAction::detail)
                .toList();
            assertThat(details).containsExactly("batch 15", "60 global", "40 per node, 120 global, batch 20");

            // Backwards compatibility with legacy JSONB rows containing only per_node
            try (var conn = ds.getConnection(); var st = conn.createStatement()) {
                st.execute("""
                    UPDATE varde.topic
                    SET concurrency = '{"per_node": 5, "updated_at": "2026-01-01T00:00:00Z", "updated_by": "legacy"}'::jsonb
                    WHERE name = 'mail'
                    """);
            }
            ConcurrencyOverride legacy = varde.admin().topic("mail").concurrency().orElseThrow();
            assertThat(legacy.perNode()).isEqualTo(5);
            assertThat(legacy.globalMax()).isNull();
            assertThat(legacy.batchSize()).isNull();
            assertThat(legacy.updatedBy()).isEqualTo("legacy");
            await("worker follows legacy row", () -> concurrency(varde) == 5 && batchSize(varde) == 10);
        }
    }

    @Test
    void batchSizeOverrideChangesClaimSizeDynamicallyForTaskHandler() {
        // Start with batchSize=1 (inline execution) and raise to 4, then lower to 2, then clear
        try (VardeEngine varde = start(untilFree(options(8, 1)), builder -> builder.observer(observer))) {
            varde.admin().topic("mail").setConcurrency(s -> s.batchSize(4));
            await("raised batch size", () -> batchSize(varde) == 4 && !isBusy(varde));
            assertThat(concurrency(varde)).isEqualTo(8);

            push(varde, 8);
            await("all eight running concurrently", () -> runs.size() == 8);
            assertThat(claims).as("claimed in batches up to 4").anyMatch(c -> c == 4);
            assertThat(claims).allSatisfy(c -> assertThat(c).isLessThanOrEqualTo(4));

            claims.clear();
            varde.admin().topic("mail").setConcurrency(s -> s.batchSize(2));
            await("lowered batch size", () -> batchSize(varde) == 2);
            free.addAll(runs);
            await("first eight done", () -> unfinished(varde) == 0 && !isBusy(varde));
            free.clear();

            push(varde, 8);
            await("next eight running", () -> runs.size() == 8);
            assertThat(claims).as("claims capped at overridden batchSize=2").allSatisfy(c -> assertThat(c).isLessThanOrEqualTo(2));

            assertThat(varde.admin().topic("mail").clearConcurrency()).isTrue();
            await("reverted batch size", () -> batchSize(varde) == 1 && concurrency(varde) == 8);
            free.addAll(runs);
            await("all done", () -> unfinished(varde) == 0);
        }
    }

    @Test
    void batchSizeOverrideChangesDeliveredBatchSizeForBatchHandler() {
        InternalTopic<String> topic = InternalTopic.batch("mail", TestDb.STRING, options(1, 2), tasks -> {
            claims.add(tasks.size());
            work();
            return Map.of();
        });
        try (VardeEngine varde = start(topic)) {
            varde.admin().topic("mail").setConcurrency(s -> s.batchSize(5));
            await("batch size 5", () -> batchSize(varde) == 5 && !isBusy(varde));

            push(varde, 10);
            await("first batch of 5", () -> claims.size() == 1);
            assertThat(claims).containsExactly(5);

            varde.admin().topic("mail").setConcurrency(s -> s.batchSize(2));
            await("batch size 2", () -> batchSize(varde) == 2);
            ends.release(10);
            await("all drained", () -> unfinished(varde) == 0);
            assertThat(claims.subList(1, claims.size())).allSatisfy(size -> assertThat(size).isLessThanOrEqualTo(2));
        }
    }

    @Test
    void globalMaxOverrideFairSharesAcrossLiveNodesAndAdaptsWhenNodeLeaves() {
        VardeEngine first = start(options(8, 2));
        try {
            VardeEngine second = start(options(8, 2));
            try {
                first.admin().topic("mail").setConcurrency(s -> s.globalMax(5));
                await("fair share across two nodes",
                    () -> concurrency(first) + concurrency(second) == 5 && !isBusy(first) && !isBusy(second));
                assertThat(List.of(concurrency(first), concurrency(second))).containsExactlyInAnyOrder(3, 2);

                push(first, 15);
                await("five running across both nodes", () -> running.get() == 5);
                ends.release(10);
                await("ten finished while five stay active", () -> finished.get() == 10 && running.get() == 5);
                assertThat(most).as("never exceeds globalMax=5 across cluster").hasValue(5);

                // Combining perNode + globalMax takes the minimum on each node
                first.admin().topic("mail").setConcurrency(s -> s.perNode(2).globalMax(10));
                await("perNode caps below fair share", () -> concurrency(first) == 2 && concurrency(second) == 2);

                // globalMax smaller than node count stays >= 1 per node so work does not stall
                first.admin().topic("mail").setConcurrency(s -> s.globalMax(1));
                await("minimum of 1 per node", () -> concurrency(first) == 1 && concurrency(second) == 1);

                first.admin().topic("mail").setConcurrency(s -> s.globalMax(5));
                await("back to 5 global", () -> concurrency(first) + concurrency(second) == 5);
                ends.release(5);
                await("all fifteen finished", () -> finished.get() == 15);
            } finally {
                second.close();
            }
            // Once node 2 stops, node 1 gets the full globalMax=5
            await("node 1 absorbs full globalMax", () -> concurrency(first) == 5);

            assertThat(first.admin().topic("mail").clearConcurrency()).isTrue();
            await("node 1 returns to code concurrency", () -> concurrency(first) == 8);
        } finally {
            first.close();
        }
    }
}

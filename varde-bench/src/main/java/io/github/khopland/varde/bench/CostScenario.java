package io.github.khopland.varde.bench;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;

import org.jspecify.annotations.Nullable;

/**
 * The {@code cost} scenario: a fixed mix of work whose database cost per task barely depends on the machine,
 * so two builds of the engine can be compared on a noisy CI runner ({@code scripts/bench-ab.sh}).
 *
 * <p>Each phase pushes all its tasks with no worker running (the push window), then starts one worker node and
 * drains them (the drain window), and {@link CostProbe} measures each window. Pushing first means every claim
 * finds a full batch, so the number of claims doesn't depend on timing. Phases, as shares of {@code --tasks}:
 *
 * <ul>
 *   <li>{@code fifo} 40%: plain FIFO tasks</li>
 *   <li>{@code retry} 10%: FIFO tasks that fail once and are retried at once</li>
 *   <li>{@code singular} 35%: SINGULAR tasks over one key per six tasks</li>
 *   <li>{@code singular-kept} 10% on top: the same on a topic that keeps succeeded outcomes</li>
 *   <li>{@code coalesce} 10%: COALESCE pushes, 20 per key (most merge into a pending task)</li>
 *   <li>{@code batch} 10%: fan-in batches of 100 children, each with an {@code onCompleted} callback</li>
 * </ul>
 */
final class CostScenario {

    private static final TypeRef<byte[]> BYTES = TypeRef.of(byte[].class);

    private CostScenario() {}

    record Options(int tasks, int payloadBytes, int batchSize, int concurrency, boolean batchHandler) {
        Options {
            if (tasks < 100) {
                throw new IllegalArgumentException("the cost scenario needs --tasks of at least 100: " + tasks);
            }
        }

        static Options of(int tasks, Claiming claiming) {
            return new Options(tasks, 256, claiming.batchSize(), claiming.concurrency(), claiming.batchHandler());
        }
    }

    /**
     * One phase's two windows.
     *
     * @param name the phase
     * @param pushed drafts pushed
     * @param enqueued drafts that became tasks (the rest coalesced)
     * @param executed handler calls that succeeded
     * @param pushSeconds how long the push window took (machine-dependent; for orientation only)
     * @param drainSeconds how long the drain window took (machine-dependent; for orientation only)
     * @param push the push window's cost, per draft pushed
     * @param drain the drain window's cost, per task executed
     */
    record Phase(
        String name,
        long pushed,
        long enqueued,
        long executed,
        double pushSeconds,
        double drainSeconds,
        CostProbe.Cost push,
        CostProbe.Cost drain
    ) {}

    /**
     * The scenario's summary.
     *
     * @param scenario always {@code cost}
     * @param options what ran
     * @param walinspect whether WAL record counts were available
     * @param statements whether statement and buffer counts were available
     * @param metrics every per-unit figure, flattened as {@code <phase>.<push|drain>.<metric>}, plus {@code all.*}
     *     over every phase: what {@code compare} reads
     * @param phases each phase in full
     * @param notes anything that limited the measurement
     */
    record Result(
        String scenario,
        Options options,
        boolean walinspect,
        boolean statements,
        Map<String, Double> metrics,
        List<Phase> phases,
        List<String> notes
    ) {}

    static Result run(VardeBenchmark.Config cfg, Options opt) throws Exception {
        List<String> notes = Collections.synchronizedList(new ArrayList<>());
        try (BenchDb db = BenchDb.open(cfg)) {
            Varde migrator = Varde.builder(db.dataSource()).nodeName("bench-cost-migrate").processingEnabled(false).build();
            migrator.start();
            migrator.close();

            CostProbe probe = new CostProbe(db, notes);
            if (!probe.checkpoint(notes)) {
                notes.add("No CHECKPOINT before the run: full-page-image bytes may be higher in the first phase.");
            }
            // Declared before the pushes, or the drain would also convert tasks that were pushed as FIFO
            TopicOptions singular = topicOptions(opt, Ordering.SINGULAR);
            List<InternalTopic<byte[]>> declared = List.of(
                InternalTopic.producerOnly("cost-singular-kept", BYTES, singular.toBuilder().succeededRetentionDays(1).build()),
                InternalTopic.producerOnly("cost-coalesce", BYTES, singular),
                InternalTopic.producerOnly("cost-singular", BYTES, singular),
                InternalTopic.producerOnly("cost-fifo", BYTES, topicOptions(opt, Ordering.FIFO)),
                InternalTopic.producerOnly("cost-retry", BYTES, topicOptions(opt, Ordering.FIFO)));
            Varde.Builder declaring = producer(db);
            declared.forEach(declaring::internalTopic);
            try (Varde varde = declaring.build()) {
                varde.start();
            }
            numberTopics(db, declared);
            Varde.Builder builder = producer(db);
            declared.forEach(builder::internalTopic);
            Varde producer = builder.build();
            producer.start();
            try {
                byte[] payload = new byte[opt.payloadBytes()];
                new Random(42L).nextBytes(payload);
                int fifo = share(opt.tasks(), 45);
                int retry = share(opt.tasks(), 10);
                int singularTasks = share(opt.tasks(), 35);
                int coalesce = share(opt.tasks(), 10);

                List<Phase> phases = new ArrayList<>();
                phases.add(fifoPhase("fifo", db, probe, producer, opt, payload, fifo, false));
                phases.add(fifoPhase("retry", db, probe, producer, opt, payload, retry, true));
                phases.add(singularPhase("singular", db, probe, producer, opt, payload, singularTasks, 0));
                phases.add(coalescePhase(db, probe, producer, opt, payload, coalesce));
                phases.add(singularPhase("singular-kept", db, probe, producer, opt, payload, share(opt.tasks(), 10), 1));

                return new Result("cost", opt, probe.walinspectAvailable(), probe.statementsAvailable(),
                    flatten(phases), List.copyOf(phases), List.copyOf(notes));
            } finally {
                producer.close();
            }
        }
    }

    /**
     * Gives the topics the same ids in every run, and none that a node can have on a version that counts its nodes from 1.
     * Postgres leaves out of an UPDATE's WAL record what the old and the new row have in common at the start and the end.
     * If a claim writes a {@code node_id} that happens to equal the {@code topic_id}, the rows look alike for 16 bytes more,
     * and a SINGULAR drain seems 4% cheaper than it is.
     */
    private static void numberTopics(BenchDb db, List<InternalTopic<byte[]>> topics) throws SQLException {
        try (Connection connection = db.raw().getConnection();
             PreparedStatement update = connection.prepareStatement("UPDATE varde.topic SET id = ? WHERE name = ?")) {
            int id = 100;
            for (InternalTopic<byte[]> topic : topics) {
                update.setInt(1, ++id);
                update.setString(2, topic.name());
                update.executeUpdate();
            }
        }
    }

    private static Varde.Builder producer(BenchDb db) {
        return Varde.builder(db.dataSource())
            .nodeName("bench-cost-producer")
            .migrateSchema(false)
            .listenNotifications(false)
            .processingEnabled(false);
    }

    private static int share(int tasks, int percent) {
        return Math.max(10, tasks * percent / 100);
    }

    private static Phase fifoPhase(
        String name, BenchDb db, CostProbe probe, Varde producer, Options opt, byte[] payload, int count,
        boolean failOnce
    ) throws Exception {
        String topic = "cost-" + name;
        List<TaskDraft<byte[]>> drafts = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            drafts.add(TaskDraft.ofInternal(topic, BYTES, name + "-" + i, payload));
        }
        AtomicLong executed = new AtomicLong();
        TaskHandler<byte[]> handler = task -> {
            if (failOnce && task.failures() == 0) {
                return Decision.retryAfter(Duration.ZERO, new IllegalStateException("varde-bench cost retry"));
            }
            executed.incrementAndGet();
            return Decision.success();
        };
        return measure(name, db, probe, opt, drafts.size(), () -> pushChunks(producer, drafts),
            b -> b.internalTopic(topic(topic, opt, Ordering.FIFO, handler)), executed);
    }

    private static Phase singularPhase(
        String name, BenchDb db, CostProbe probe, Varde producer, Options opt, byte[] payload, int count,
        int keepSucceededDays
    ) throws Exception {
        String topic = "cost-" + name;
        TopicOptions options = topicOptions(opt, Ordering.SINGULAR).toBuilder()
            .succeededRetentionDays(keepSucceededDays).build();
        int keys = Math.max(1, count / 6);
        List<TaskDraft<byte[]>> drafts = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            drafts.add(TaskDraft.ofInternal(topic, BYTES, "s-" + (i % keys), payload));
        }
        AtomicLong executed = new AtomicLong();
        return measure(name, db, probe, opt, drafts.size(), () -> pushChunks(producer, drafts),
            b -> b.internalTopic(topic(topic, opt, options, task -> {
                executed.incrementAndGet();
                return Decision.success();
            })), executed);
    }

    private static Phase coalescePhase(
        BenchDb db, CostProbe probe, Varde producer, Options opt, byte[] payload, int count
    ) throws Exception {
        String topic = "cost-coalesce";
        int keys = Math.max(1, count / 20);
        List<TaskDraft<byte[]>> drafts = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            drafts.add(TaskDraft.builderInternal(topic, BYTES, "c-" + (i % keys))
                .payload(payload)
                .insertion(Insertion.COALESCE)
                .build());
        }
        AtomicLong executed = new AtomicLong();
        return measure("coalesce", db, probe, opt, drafts.size(), () -> pushChunks(producer, drafts),
            b -> b.internalTopic(topic(topic, opt, Ordering.SINGULAR, task -> {
                executed.incrementAndGet();
                return Decision.success();
            })), executed);
    }

    @FunctionalInterface
    private interface PushCall {
        /** Pushes the phase's drafts and returns how many became tasks. */
        long push() throws Exception;
    }

    private static long pushChunks(Varde producer, List<TaskDraft<byte[]>> drafts) {
        long enqueued = 0;
        for (int i = 0; i < drafts.size(); i += 200) {
            for (PushResult r : producer.pushAll(drafts.subList(i, Math.min(drafts.size(), i + 200)))) {
                if (r.status() == PushResult.Status.ENQUEUED) {
                    enqueued++;
                }
            }
        }
        return enqueued;
    }

    /**
     * The phase's topic: {@code handler} as is, or with {@code --handler=batch} a batch handler that runs it for each
     * task of the claimed batch.
     */
    private static InternalTopic<byte[]> topic(String name, Options opt, Ordering ordering, TaskHandler<byte[]> handler) {
        return topic(name, opt, topicOptions(opt, ordering), handler);
    }

    private static InternalTopic<byte[]> topic(
        String name, Options opt, TopicOptions options, TaskHandler<byte[]> handler
    ) {
        if (!opt.batchHandler()) {
            return InternalTopic.of(name, BYTES, options, handler);
        }
        return InternalTopic.batch(name, BYTES, options, batch -> {
            Map<Long, Decision> decisions = HashMap.newHashMap(batch.size());
            for (Task<byte[]> task : batch) {
                decisions.put(task.id(), handler.handle(task));
            }
            return decisions;
        });
    }

    private static TopicOptions topicOptions(Options opt, Ordering ordering) {
        return TopicOptions.builder()
            .ordering(ordering)
            .concurrency(opt.concurrency())
            .batchSize(opt.batchSize())
            .pollInterval(Duration.ofMillis(200))
            .build();
    }

    private static Phase measure(
        String name,
        BenchDb db,
        CostProbe probe,
        Options opt,
        long pushed,
        PushCall push,
        Consumer<Varde.Builder> topics,
        AtomicLong executed
    ) throws Exception {
        CostProbe.Mark beforePush = probe.mark();
        long t0 = System.nanoTime();
        long enqueued = push.push();
        double pushSeconds = (System.nanoTime() - t0) / 1e9;
        CostProbe.Mark afterPush = probe.mark();

        Varde.Builder builder = Varde.builder(db.dataSource())
            .nodeName("bench-cost-" + name)
            .migrateSchema(false)
            .listenNotifications(false)
            // Long heartbeats keep the node's own bookkeeping out of the measurement
            .heartbeatInterval(Duration.ofSeconds(30))
            .nodeLease(Duration.ofSeconds(90))
            .maxDbInFlight(Math.max(16, opt.concurrency()));
        topics.accept(builder);
        Varde worker = builder.build();

        CostProbe.Mark beforeDrain = probe.mark();
        long t1 = System.nanoTime();
        worker.start();
        try {
            awaitCount(name, executed, enqueued);
            double drainSeconds = (System.nanoTime() - t1) / 1e9;
            CostProbe.Mark afterDrain = probe.mark();
            return new Phase(name, pushed, enqueued, executed.get(), pushSeconds, drainSeconds,
                probe.cost(beforePush, afterPush, pushed), probe.cost(beforeDrain, afterDrain, Math.max(1, executed.get())));
        } finally {
            worker.close();
        }
    }

    private static void awaitCount(String phase, AtomicLong counter, long expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofMinutes(10).toNanos();
        while (counter.get() < expected) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException(String.format(Locale.ROOT,
                    "cost phase %s did not drain within 10 minutes: %d of %d", phase, counter.get(), expected));
            }
            Thread.sleep(1);
        }
    }

    /** {@code <phase>.<window>.<metric>} for every phase, plus {@code all.<window>.<metric>} over all of them. */
    static Map<String, Double> flatten(List<Phase> phases) {
        Map<String, Double> out = new LinkedHashMap<>();
        List<CostProbe.Cost> pushes = new ArrayList<>();
        List<CostProbe.Cost> drains = new ArrayList<>();
        for (Phase p : phases) {
            p.push().perUnit().forEach((k, v) -> out.put(p.name() + ".push." + k, v));
            p.drain().perUnit().forEach((k, v) -> out.put(p.name() + ".drain." + k, v));
            pushes.add(p.push());
            drains.add(p.drain());
        }
        sum(pushes).perUnit().forEach((k, v) -> out.put("all.push." + k, v));
        sum(drains).perUnit().forEach((k, v) -> out.put("all.drain." + k, v));
        return out;
    }

    private static CostProbe.Cost sum(List<CostProbe.Cost> costs) {
        long units = costs.stream().mapToLong(CostProbe.Cost::units).sum();
        long walBytes = costs.stream().mapToLong(CostProbe.Cost::walBytes).sum();
        long roundTrips = costs.stream().mapToLong(CostProbe.Cost::roundTrips).sum();
        return new CostProbe.Cost(units, walBytes, total(costs, CostProbe.Cost::walRecordBytes),
            total(costs, CostProbe.Cost::walFpiBytes), total(costs, CostProbe.Cost::walRecords),
            total(costs, CostProbe.Cost::commits), total(costs, CostProbe.Cost::btreeInserts),
            total(costs, CostProbe.Cost::heapInserts), total(costs, CostProbe.Cost::heapUpdates), roundTrips,
            total(costs, CostProbe.Cost::statementCalls), total(costs, CostProbe.Cost::sharedBuffers),
            total(costs, CostProbe.Cost::claimCalls), total(costs, CostProbe.Cost::claimBuffers),
            total(costs, CostProbe.Cost::claimRows), total(costs, CostProbe.Cost::claimMicros), List.of());
    }

    /** The sum, or null if any window lacks the metric. */
    private static @Nullable Long total(List<CostProbe.Cost> costs, Function<CostProbe.Cost, @Nullable Long> metric) {
        long sum = 0;
        for (CostProbe.Cost c : costs) {
            Long v = metric.apply(c);
            if (v == null) {
                return null;
            }
            sum += v;
        }
        return sum;
    }
}

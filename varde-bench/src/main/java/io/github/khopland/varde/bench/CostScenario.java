package io.github.khopland.varde.bench;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;

import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.BatchResult;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;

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
 *   <li>{@code singular} 30%: SINGULAR tasks over one key per six tasks</li>
 *   <li>{@code coalesce} 10%: COALESCE pushes, 20 per key (most merge into a pending task)</li>
 *   <li>{@code batch} 10%: fan-in batches of 100 children, each with an {@code onCompleted} callback</li>
 * </ul>
 */
final class CostScenario {

    private CostScenario() {}

    record Options(int tasks, int payloadBytes, int batchSize, int concurrency) {
        Options {
            if (tasks < 100) {
                throw new IllegalArgumentException("the cost scenario needs --tasks of at least 100: " + tasks);
            }
        }

        static Options of(int tasks) {
            return new Options(tasks, 256, 16, 64);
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
        try (VardeBenchmark.BenchDb db = VardeBenchmark.openDb(cfg)) {
            Varde migrator = Varde.builder(db.dataSource()).nodeName("bench-cost-migrate").processingEnabled(false).build();
            migrator.start();
            migrator.close();

            CostProbe probe = new CostProbe(db, notes);
            if (!probe.checkpoint(notes)) {
                notes.add("No CHECKPOINT before the run: full-page-image bytes may be higher in the first phase.");
            }
            Varde producer = Varde.builder(db.dataSource())
                .nodeName("bench-cost-producer")
                .migrateSchema(false)
                .managePartitions(false)
                .listenNotifications(false)
                .processingEnabled(false)
                .build();
            producer.start();
            try {
                byte[] payload = new byte[opt.payloadBytes()];
                new Random(42L).nextBytes(payload);
                int fifo = share(opt.tasks(), 40);
                int retry = share(opt.tasks(), 10);
                int singular = share(opt.tasks(), 30);
                int coalesce = share(opt.tasks(), 10);
                int batch = Math.max(100, share(opt.tasks(), 10) / 100 * 100);

                List<Phase> phases = new ArrayList<>();
                phases.add(fifoPhase("fifo", db, probe, producer, opt, payload, fifo, false));
                phases.add(fifoPhase("retry", db, probe, producer, opt, payload, retry, true));
                phases.add(singularPhase(db, probe, producer, opt, payload, singular));
                phases.add(coalescePhase(db, probe, producer, opt, payload, coalesce));
                phases.add(batchPhase(db, probe, producer, opt, payload, batch));

                return new Result("cost", opt, probe.walinspectAvailable(), probe.statementsAvailable(),
                    flatten(phases), List.copyOf(phases), List.copyOf(notes));
            } finally {
                producer.close();
            }
        }
    }

    private static int share(int tasks, int percent) {
        return Math.max(10, tasks * percent / 100);
    }

    private static Phase fifoPhase(
        String name, VardeBenchmark.BenchDb db, CostProbe probe, Varde producer, Options opt, byte[] payload, int count,
        boolean failOnce
    ) throws Exception {
        TopicRef<byte[]> topic = TopicRef.of("cost-" + name, byte[].class);
        List<TaskDraft<byte[]>> drafts = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            drafts.add(TaskDraft.of(topic, name + "-" + i, payload));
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
            b -> b.topic(topic, topicOptions(opt, Ordering.FIFO), handler), executed);
    }

    private static Phase singularPhase(
        VardeBenchmark.BenchDb db, CostProbe probe, Varde producer, Options opt, byte[] payload, int count
    ) throws Exception {
        TopicRef<byte[]> topic = TopicRef.of("cost-singular", byte[].class);
        int keys = Math.max(1, count / 6);
        List<TaskDraft<byte[]>> drafts = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            drafts.add(TaskDraft.of(topic, "s-" + (i % keys), payload));
        }
        AtomicLong executed = new AtomicLong();
        return measure("singular", db, probe, opt, drafts.size(), () -> pushChunks(producer, drafts),
            b -> b.topic(topic, topicOptions(opt, Ordering.SINGULAR), task -> {
                executed.incrementAndGet();
                return Decision.success();
            }), executed);
    }

    private static Phase coalescePhase(
        VardeBenchmark.BenchDb db, CostProbe probe, Varde producer, Options opt, byte[] payload, int count
    ) throws Exception {
        TopicRef<byte[]> topic = TopicRef.of("cost-coalesce", byte[].class);
        int keys = Math.max(1, count / 20);
        List<TaskDraft<byte[]>> drafts = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            drafts.add(TaskDraft.builder(topic, "c-" + (i % keys)).payload(payload).insertion(Insertion.COALESCE).build());
        }
        AtomicLong executed = new AtomicLong();
        return measure("coalesce", db, probe, opt, drafts.size(), () -> pushChunks(producer, drafts),
            b -> b.topic(topic, topicOptions(opt, Ordering.SINGULAR), task -> {
                executed.incrementAndGet();
                return Decision.success();
            }), executed);
    }

    private static Phase batchPhase(
        VardeBenchmark.BenchDb db, CostProbe probe, Varde producer, Options opt, byte[] payload, int children
    ) throws Exception {
        TopicRef<byte[]> topic = TopicRef.of("cost-batch", byte[].class);
        TopicRef<byte[]> done = TopicRef.of("cost-batch-done", byte[].class);
        int batches = children / 100;
        AtomicLong executed = new AtomicLong();
        PushCall push = () -> {
            long enqueued = 0;
            for (int b = 0; b < batches; b++) {
                BatchDraft.Builder builder = BatchDraft.builder();
                for (int i = 0; i < 100; i++) {
                    builder.add(TaskDraft.of(topic, "b-" + b + "-" + i, payload));
                }
                builder.onCompleted(TaskDraft.of(done, "b-" + b, payload));
                BatchResult result = producer.pushBatch(builder.build());
                enqueued += result.children().size() + 1;
            }
            return enqueued;
        };
        TaskHandler<byte[]> handler = task -> {
            executed.incrementAndGet();
            return Decision.success();
        };
        return measure("batch", db, probe, opt, (long) batches * 101, push,
            b -> b.topic(topic, topicOptions(opt, Ordering.FIFO), handler)
                .topic(done, topicOptions(opt, Ordering.FIFO), handler), executed);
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
        VardeBenchmark.BenchDb db,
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
            .managePartitions(false)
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

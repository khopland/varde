package io.github.khopland.varde.bench;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;

/**
 * The {@code singular-sweep} scenario: what a SINGULAR claim costs as the number of running tasks and the number of
 * keys grow. The claim builds {@code active_idents} from every running task in the shards it locked and checks each
 * candidate against it, so its cost may grow with the active count; this measures by how much.
 *
 * <p>For each cell (keys K × active A) on a fresh topic:
 * <ol>
 *   <li>a holder node claims A tasks on keys of their own and keeps them running (its handler waits);</li>
 *   <li>{@code --tasks} measured tasks are pushed over K other keys, with the holder still full;</li>
 *   <li>a second node drains them with a no-op handler, and {@link CostProbe} measures that window;</li>
 *   <li>the holders are released.</li>
 * </ol>
 * Holder keys and measured keys never overlap, so measured tasks are never blocked by a holder: what changes
 * between cells is only how many running tasks every claim has to look past. Pushing before draining means every
 * claim finds full batches, so claim counts don't depend on timing.
 *
 * <p>Metrics are flattened as {@code k<K>.a<A>.<metric>}, so {@code compare} can A/B two engine builds cell by cell,
 * plus {@code k<K>.growth.<metric>}: the largest active count's value over the smallest's.
 */
final class SweepScenario {

    private static final TypeRef<byte[]> BYTES = TypeRef.of(byte[].class);

    private SweepScenario() {}

    /**
     * What to sweep.
     *
     * @param keys measured key counts ({@code --sweep-keys}, default 100,1k,10k,100k)
     * @param active running-task counts ({@code --sweep-active}, default 64,1k,10k)
     * @param tasks measured tasks per cell ({@code --tasks})
     * @param concurrency the measuring node's concurrency
     * @param batchSize the measuring node's claim batch size
     * @param payloadBytes payload size
     */
    record Options(List<Integer> keys, List<Integer> active, int tasks, int concurrency, int batchSize, int payloadBytes) {

        static final List<Integer> DEFAULT_KEYS = List.of(100, 1_000, 10_000, 100_000);
        static final List<Integer> DEFAULT_ACTIVE = List.of(64, 1_000, 10_000);

        Options {
            keys = List.copyOf(keys);
            active = List.copyOf(active);
            if (keys.isEmpty() || active.isEmpty()) {
                throw new IllegalArgumentException("singular-sweep needs at least one key count and one active count");
            }
            if (keys.stream().anyMatch(k -> k < 1) || active.stream().anyMatch(a -> a < 1)) {
                throw new IllegalArgumentException("--sweep-keys and --sweep-active must be positive");
            }
            if (tasks < 100) {
                throw new IllegalArgumentException("singular-sweep needs --tasks of at least 100: " + tasks);
            }
        }

        /** Reads {@code --sweep-keys} and {@code --sweep-active} from the run's arguments (the last of each wins). */
        static Options from(List<String> args, int tasks) {
            List<Integer> keys = DEFAULT_KEYS;
            List<Integer> active = DEFAULT_ACTIVE;
            for (String arg : args) {
                if (arg.startsWith("--sweep-keys=")) {
                    keys = counts(arg);
                } else if (arg.startsWith("--sweep-active=")) {
                    active = counts(arg);
                }
            }
            return new Options(keys, active, tasks, 64, 16, 256);
        }

        private static List<Integer> counts(String arg) {
            List<Integer> out = new ArrayList<>();
            for (String part : arg.substring(arg.indexOf('=') + 1).split(",", -1)) {
                if (!part.isBlank()) {
                    out.add(Math.toIntExact(VardeBenchmark.parseCount(part)));
                }
            }
            return out;
        }
    }

    /**
     * One cell.
     *
     * @param keys measured keys
     * @param active tasks held running during the measurement
     * @param executed measured tasks executed
     * @param drainSeconds how long the drain took (machine-dependent)
     * @param tasksPerSecond executed over drain seconds (machine-dependent)
     * @param drain the drain window's cost, per measured task
     */
    record Cell(int keys, int active, long executed, double drainSeconds, double tasksPerSecond, CostProbe.Cost drain) {}

    /**
     * The scenario's summary.
     *
     * @param scenario always {@code singular-sweep}
     * @param options what ran
     * @param statements whether claim statistics were available (without them there is little to report)
     * @param metrics per cell as {@code k<K>.a<A>.<metric>}, and {@code k<K>.growth.<metric>}: what {@code compare} reads
     * @param cells each cell in full
     * @param notes anything that limited the measurement
     */
    record Result(
        String scenario, Options options, boolean statements, Map<String, Double> metrics, List<Cell> cells,
        List<String> notes
    ) {}

    static Result run(VardeBenchmark.Config cfg, Options opt) throws Exception {
        List<String> notes = Collections.synchronizedList(new ArrayList<>());
        try (VardeBenchmark.BenchDb db = VardeBenchmark.openDb(cfg)) {
            Varde migrator = Varde.builder(db.dataSource()).nodeName("bench-sweep-migrate").processingEnabled(false).build();
            migrator.start();
            migrator.close();
            CostProbe probe = new CostProbe(db, notes);
            if (!probe.statementsAvailable()) {
                notes.add("Without pg_stat_statements there are no buffers, rows or time per claim: only throughput.");
            }
            Varde producer = Varde.builder(db.dataSource())
                .nodeName("bench-sweep-producer")
                .migrateSchema(false)
                .listenNotifications(false)
                .processingEnabled(false)
                .build();
            producer.start();
            try {
                byte[] payload = new byte[opt.payloadBytes()];
                new Random(42L).nextBytes(payload);
                List<Cell> cells = new ArrayList<>();
                for (int active : opt.active()) {
                    for (int keys : opt.keys()) {
                        Cell cell = cell(db, probe, producer, opt, payload, keys, active);
                        cells.add(cell);
                        System.out.printf(Locale.ROOT, "  keys %,7d  active %,6d  %,8.0f tasks/s  %s%n", keys, active,
                            cell.tasksPerSecond(), claimSummary(cell.drain()));
                    }
                }
                return new Result("singular-sweep", opt, probe.statementsAvailable(), flatten(opt, cells),
                    List.copyOf(cells), List.copyOf(notes));
            } finally {
                producer.close();
            }
        }
    }

    private static String claimSummary(CostProbe.Cost drain) {
        Map<String, Double> m = drain.perUnit();
        return String.format(Locale.ROOT, "%,9.0f buf/claim  %,7.1f rows/claim  %,7.3f ms/claim",
            m.getOrDefault("buffersPerClaim", Double.NaN), m.getOrDefault("rowsPerClaim", Double.NaN),
            m.getOrDefault("msPerClaim", Double.NaN));
    }

    private static Cell cell(
        VardeBenchmark.BenchDb db, CostProbe probe, Varde producer, Options opt, byte[] payload, int keys, int active
    ) throws Exception {
        String topic = "sweep-k" + keys + "-a" + active;
        CountDownLatch release = new CountDownLatch(1);
        AtomicLong holding = new AtomicLong();
        AtomicLong measuredOnHolder = new AtomicLong();
        AtomicLong executed = new AtomicLong();

        // The holder tasks go in first, then the holder node starts with exactly `active` slots, each claiming one
        // task. batchSize 1 matters: a worker loop runs its whole claimed batch before it claims again, so a loop
        // that got a partial batch of tasks that never finish would leave its other slots empty for good.
        List<TaskDraft<byte[]>> holders = new ArrayList<>(active);
        for (int i = 0; i < active; i++) {
            holders.add(TaskDraft.ofInternal(topic, BYTES, "h-" + i, payload));
        }
        push(producer, holders);
        Varde holder = node(db, "bench-sweep-holder", topic, TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .concurrency(active)
            .batchSize(1)
            .pollInterval(Duration.ofMillis(200))
            .batchDeadline(Duration.ofHours(2))
            .build(), task -> {
                if (!task.identifier().startsWith("h-")) {
                    measuredOnHolder.incrementAndGet();
                    executed.incrementAndGet();
                    return Decision.success();
                }
                holding.incrementAndGet();
                release.await();
                return Decision.success();
            }, active);
        holder.start();
        Varde measurer = null;
        try {
            await("holders of " + topic, holding, active, Duration.ofMinutes(10));

            List<TaskDraft<byte[]>> measured = new ArrayList<>(opt.tasks());
            for (int i = 0; i < opt.tasks(); i++) {
                measured.add(TaskDraft.ofInternal(topic, BYTES, "m-" + (i % keys), payload));
            }
            push(producer, measured);
            // Every cell starts from the same state: no dead rows left by earlier cells, and statistics that know
            // about the rows just pushed. Without this a cell's cost depended on the cells that ran before it.
            vacuumAnalyze(db);

            measurer = node(db, "bench-sweep-measure", topic, TopicOptions.builder()
                .ordering(Ordering.SINGULAR)
                .concurrency(opt.concurrency())
                .batchSize(opt.batchSize())
                .pollInterval(Duration.ofMillis(200))
                .build(), task -> {
                    executed.incrementAndGet();
                    return Decision.success();
                }, opt.concurrency());
            CostProbe.Mark before = probe.mark();
            long t0 = System.nanoTime();
            measurer.start();
            await("measured tasks of " + topic, executed, opt.tasks(), Duration.ofMinutes(30));
            double seconds = (System.nanoTime() - t0) / 1e9;
            CostProbe.Mark after = probe.mark();
            if (measuredOnHolder.get() > 0) {
                System.out.printf(Locale.ROOT, "  note: the holder node ran %d measured tasks in %s%n",
                    measuredOnHolder.get(), topic);
            }
            long done = executed.get();
            return new Cell(keys, active, done, seconds, done / Math.max(seconds, 1e-9),
                probe.cost(before, after, Math.max(1, done)));
        } finally {
            if (measurer != null) {
                measurer.close();
            }
            release.countDown();
            holder.close();
        }
    }

    private static void vacuumAnalyze(VardeBenchmark.BenchDb db) throws SQLException {
        try (Connection c = db.raw().getConnection(); Statement st = c.createStatement()) {
            c.setAutoCommit(true);
            st.execute("VACUUM (ANALYZE) varde.run_queue");
        }
    }

    private static Varde node(
        VardeBenchmark.BenchDb db, String name, String topic, TopicOptions options,
        io.github.khopland.varde.TaskHandler<byte[]> handler, int concurrency
    ) {
        return Varde.builder(db.dataSource())
            .nodeName(name)
            .migrateSchema(false)
            .listenNotifications(false)
            // Long heartbeats keep the nodes' own bookkeeping out of the measurement
            .heartbeatInterval(Duration.ofSeconds(30))
            .nodeLease(Duration.ofSeconds(90))
            .maxDbInFlight(Math.max(16, Math.min(concurrency, 64)))
            .internalTopic(InternalTopic.of(topic, BYTES, options, handler))
            .build();
    }

    private static void push(Varde producer, List<TaskDraft<byte[]>> drafts) {
        for (int i = 0; i < drafts.size(); i += 500) {
            for (PushResult r : producer.pushAll(drafts.subList(i, Math.min(drafts.size(), i + 500)))) {
                if (r.status() != PushResult.Status.ENQUEUED) {
                    throw new IllegalStateException("singular-sweep push was not enqueued: " + r.status());
                }
            }
        }
    }

    private static void await(String what, AtomicLong counter, long expected, Duration timeout)
        throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (counter.get() < expected) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException(String.format(Locale.ROOT,
                    "singular-sweep: %s not reached within %s: %d of %d", what, timeout, counter.get(), expected));
            }
            Thread.sleep(5);
        }
    }

    /** {@code k<K>.a<A>.<metric>} per cell, and {@code k<K>.growth.<metric>} from the smallest to the largest A. */
    static Map<String, Double> flatten(Options opt, List<Cell> cells) {
        Map<String, Double> out = new LinkedHashMap<>();
        for (Cell c : cells) {
            c.drain().perUnit().forEach((k, v) -> out.put("k" + c.keys() + ".a" + c.active() + "." + k, v));
        }
        int lo = opt.active().stream().mapToInt(Integer::intValue).min().orElseThrow();
        int hi = opt.active().stream().mapToInt(Integer::intValue).max().orElseThrow();
        if (lo != hi) {
            for (int keys : opt.keys()) {
                for (String metric : List.of("buffersPerClaim", "rowsPerClaim", "msPerClaim")) {
                    Double a = out.get("k" + keys + ".a" + lo + "." + metric);
                    Double b = out.get("k" + keys + ".a" + hi + "." + metric);
                    if (a != null && b != null && a > 0) {
                        out.put("k" + keys + ".growth." + metric, b / a);
                    }
                }
            }
        }
        return out;
    }
}

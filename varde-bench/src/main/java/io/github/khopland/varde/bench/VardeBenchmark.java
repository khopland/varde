package io.github.khopland.varde.bench;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.Nullable;

/**
 * Self-contained Postgres 17 end-to-end benchmark harness for Varde.
 *
 * <p>Run directly via:
 * <pre>
 *   mvn -pl varde-bench -am test-compile exec:java -Dexec.args="--tasks=5000"
 * </pre>
 * Or point at an external Postgres 17 instance:
 * <pre>
 *   mvn -pl varde-bench -am test-compile exec:java \
 *       -Dexec.args="--jdbc-url=jdbc:postgresql://localhost:5432/varde_bench --user=postgres --password=postgres --tasks=20000"
 * </pre>
 * With {@code --duration} it runs the sustained-load benchmark instead ({@link SustainedBenchmark}):
 * <pre>
 *   mvn -pl varde-bench -am test-compile exec:java -Dexec.args="--duration=1h --rate=1000 --nodes=2"
 * </pre>
 * {@code --prepare-threshold=<n>} sets pgjdbc's {@code prepareThreshold} on the benchmark pool (default: pgjdbc's 5).
 *
 * <p>{@code --simulated-rtt-ms=<ms>} adds that much latency to every database round trip the engines make
 * (see {@link RoundTripDataSource}), so a localhost run shows what a cloud database 1-2 ms away would do:
 * <pre>
 *   mvn -pl varde-bench -am test-compile exec:java -Dexec.args="--simulated-rtt-ms=1.5"
 * </pre>
 * Every run reports {@code RT/push} and {@code RT/task}: database round trips per pushed and per executed
 * task. Unlike throughput they do not depend on the machine, so a change that adds a round trip to a hot
 * path shows up even on localhost.
 */
public final class VardeBenchmark {

    private static final TypeRef<byte[]> BYTES = TypeRef.of(byte[].class);
    private static final TypeRef<String> STRING = TypeRef.of(String.class);

    private VardeBenchmark() {}

    /**
     * Everything the command line sets. The short constructors keep older callers and tests working; the
     * load-run settings ({@code role} onwards) are described on {@link BenchArgs#parseArgs}.
     */
    public record Config(
        int tasks,
        int latencySamples,
        int nodes,
        @Nullable String jdbcUrl,
        @Nullable String user,
        @Nullable String password,
        @Nullable Path jsonOut,
        @Nullable Duration duration,
        int rate,
        @Nullable Integer prepareThreshold,
        double simulatedRttMs,
        String scenario,
        @Nullable Path outDir,
        SustainedBenchmark.Role role,
        String runId,
        Duration warmup,
        long seedReady,
        Duration sampleInterval,
        Map<String, String> fingerprintExtras,
        boolean dropAfter,
        double maxLoad,
        boolean allowAnyDatabase,
        List<String> args
    ) {
        public Config {
            if (simulatedRttMs < 0) {
                throw new IllegalArgumentException("--simulated-rtt-ms must be >= 0");
            }
            fingerprintExtras = Map.copyOf(fingerprintExtras);
            args = List.copyOf(args);
        }

        public Config(
            int tasks,
            int latencySamples,
            int nodes,
            @Nullable String jdbcUrl,
            @Nullable String user,
            @Nullable String password,
            @Nullable Path jsonOut,
            @Nullable Duration duration,
            int rate,
            @Nullable Integer prepareThreshold,
            double simulatedRttMs
        ) {
            this(tasks, latencySamples, nodes, jdbcUrl, user, password, jsonOut, duration, rate, prepareThreshold,
                simulatedRttMs, duration == null ? "matrix" : "sustained", null, SustainedBenchmark.Role.ALL, "local",
                Duration.ZERO, 0, Duration.ofSeconds(10), Map.of(), false, -1, false, List.of());
        }

        public Config(
            int tasks,
            int latencySamples,
            int nodes,
            @Nullable String jdbcUrl,
            @Nullable String user,
            @Nullable String password,
            @Nullable Path jsonOut,
            @Nullable Duration duration,
            int rate,
            @Nullable Integer prepareThreshold
        ) {
            this(tasks, latencySamples, nodes, jdbcUrl, user, password, jsonOut, duration, rate, prepareThreshold, 0.0);
        }

        public Config(
            int tasks,
            int latencySamples,
            int nodes,
            @Nullable String jdbcUrl,
            @Nullable String user,
            @Nullable String password,
            @Nullable Path jsonOut,
            @Nullable Duration duration,
            int rate
        ) {
            this(tasks, latencySamples, nodes, jdbcUrl, user, password, jsonOut, duration, rate, null);
        }

        public Config(
            int tasks,
            int latencySamples,
            int nodes,
            @Nullable String jdbcUrl,
            @Nullable String user,
            @Nullable String password,
            @Nullable Path jsonOut
        ) {
            this(tasks, latencySamples, nodes, jdbcUrl, user, password, jsonOut, null, 1_000);
        }

        /** Whether this run owns the database: it resets the schema on start. Workers join someone else's. */
        boolean resetsSchema() {
            return role != SustainedBenchmark.Role.WORKER;
        }
    }

    public record ScenarioResult(
        String name,
        int pushed,
        int executed,
        int coalesced,
        double pushPerSec,
        double drainPerSec,
        double walBytesPerTask,
        long runQueueBytes,
        long taskBodyBytes,
        long taskOutcomeBytes,
        double p50Ms,
        double p95Ms,
        double p99Ms,
        int singularOverlaps,
        double pushRoundTripsPerTask,
        double drainRoundTripsPerTask
    ) {}

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && !args[0].startsWith("--")) {
            String[] rest = Arrays.copyOfRange(args, 1, args.length);
            switch (args[0]) {
                case "run" -> run(rest);
                case "compare" -> System.exit(Compare.run(rest));
                case "merge" -> Merge.run(rest);
                case "report" -> ReportGenerator.run(rest);
                case "fingerprint" -> fingerprint(rest);
                default -> throw new IllegalArgumentException(
                    "Unknown command: " + args[0] + " (run, compare, merge, report or fingerprint)");
            }
            return;
        }
        run(args);
    }

    private static void run(String[] args) throws Exception {
        Config cfg = BenchArgs.parseArgs(args);
        checkIdle(cfg);
        Scenarios.Kind kind = Scenarios.kind(cfg.scenario());
        Bundle bundle = Bundle.open(cfg.outDir(), cfg.runId(), cfg.scenario(),
            cfg.role().name().toLowerCase(Locale.ROOT), cfg.args());
        switch (kind) {
            case MATRIX -> {
                List<ScenarioResult> results = runAll(cfg);
                printTable(results);
                bundle.fingerprint(Fingerprint.collect(null, cfg.fingerprintExtras()));
                bundle.summary(results);
                writeJsonOut(cfg, BenchJson.pretty(results));
            }
            case COST -> {
                CostScenario.Result result = CostScenario.run(cfg, CostScenario.Options.of(cfg.tasks(), Claiming.from(cfg.args())));
                printCost(result);
                bundle.fingerprint(Fingerprint.collect(null, cfg.fingerprintExtras()));
                bundle.summary(result);
                writeJsonOut(cfg, BenchJson.pretty(result));
            }
            case WORKFLOW -> {
                CostScenario.Result result = WorkflowScenario.run(cfg);
                printCost(result);
                WorkflowScenario.printRates(result);
                bundle.fingerprint(Fingerprint.collect(null, cfg.fingerprintExtras()));
                bundle.summary(result);
                writeJsonOut(cfg, BenchJson.pretty(result));
            }
            case SWEEP -> {
                SweepScenario.Result result = SweepScenario.run(cfg, SweepScenario.Options.from(cfg.args(), cfg.tasks()));
                for (String note : result.notes()) {
                    System.out.println("Note: " + note);
                }
                bundle.fingerprint(Fingerprint.collect(null, cfg.fingerprintExtras()));
                bundle.summary(result);
                writeJsonOut(cfg, BenchJson.pretty(result));
            }
            case LOAD -> {
                Duration duration = cfg.duration();
                if (duration == null) {
                    throw new IllegalArgumentException("scenario " + cfg.scenario() + " needs --duration");
                }
                SustainedBenchmark.Options opt = SustainedBenchmark.Options.from(cfg, duration);
                if (cfg.role() == SustainedBenchmark.Role.WORKER) {
                    SustainedReport.WorkerReport report = SustainedBenchmark.runWorker(cfg, opt, bundle, cfg.scenario());
                    SustainedReport.print(report);
                    bundle.summary(report);
                    writeJsonOut(cfg, BenchJson.pretty(report));
                } else {
                    SustainedReport.Report report = SustainedBenchmark.run(cfg, opt, bundle, cfg.scenario());
                    SustainedReport.print(report);
                    bundle.summary(report);
                    writeJsonOut(cfg, SustainedReport.toJson(report));
                }
            }
        }
        Path out = bundle.dir();
        if (out != null) {
            System.out.println("Wrote bundle to: " + out.toAbsolutePath());
        }
    }

    private static void writeJsonOut(Config cfg, String json) throws IOException {
        Path jsonOut = cfg.jsonOut();
        if (jsonOut != null) {
            Files.writeString(jsonOut, json, StandardCharsets.UTF_8);
            System.out.println("Wrote JSON report to: " + jsonOut.toAbsolutePath());
        }
    }

    /** {@code fingerprint [--jdbc-url=... --user=... --password=...] [--fingerprint=k=v]}: prints the JSON. */
    private static void fingerprint(String[] args) throws Exception {
        Config cfg = BenchArgs.parseArgs(args);
        if (cfg.jdbcUrl() == null) {
            System.out.print(BenchJson.pretty(Fingerprint.collect(null, cfg.fingerprintExtras())));
            return;
        }
        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(cfg.jdbcUrl());
        if (cfg.user() != null) {
            hc.setUsername(cfg.user());
        }
        if (cfg.password() != null) {
            hc.setPassword(cfg.password());
        }
        hc.setMaximumPoolSize(1);
        try (HikariDataSource ds = new HikariDataSource(hc)) {
            System.out.print(BenchJson.pretty(Fingerprint.collect(ds, cfg.fingerprintExtras())));
        }
    }

    /** With {@code --max-load}, refuses to start while this machine is busier than that (load average per CPU). */
    private static void checkIdle(Config cfg) {
        if (cfg.maxLoad() < 0) {
            return;
        }
        double load = SustainedBenchmark.loadAverage();
        if (load > cfg.maxLoad()) {
            throw new IllegalStateException(String.format(Locale.ROOT,
                "This machine is busy: load average %.2f per CPU is above --max-load=%.2f. Wait, or raise the limit.",
                load, cfg.maxLoad()));
        }
    }

    private static void printCost(CostScenario.Result r) {
        System.out.println();
        System.out.printf(Locale.ROOT, "Cost per unit (push: per draft pushed; drain: per task executed), %,d tasks%n",
            r.options().tasks());
        System.out.printf(Locale.ROOT, "%-18s %9s %8s %8s %8s %8s %9s %9s %9s %8s%n", "Window", "Units", "WAL rec B",
            "Records", "Commits", "B-tree", "RT", "Stmts", "Buffers", "Buf/claim");
        System.out.println("-".repeat(108));
        for (CostScenario.Phase p : r.phases()) {
            printCostRow(p.name() + ".push", p.push());
            printCostRow(p.name() + ".drain", p.drain());
        }
        for (String note : r.notes()) {
            System.out.println("Note: " + note);
        }
        System.out.println();
    }

    private static void printCostRow(String name, CostProbe.Cost c) {
        Map<String, Double> m = c.perUnit();
        System.out.printf(Locale.ROOT, "%-18s %9d %8s %8s %8s %8s %9s %9s %9s %8s%n", name, c.units(),
            fmt(m.get("walRecordBytes"), "%.0f"), fmt(m.get("walRecords"), "%.2f"), fmt(m.get("commits"), "%.3f"),
            fmt(m.get("btreeInserts"), "%.2f"), fmt(m.get("roundTrips"), "%.3f"), fmt(m.get("statements"), "%.3f"),
            fmt(m.get("sharedBuffers"), "%.1f"), fmt(m.get("buffersPerClaim"), "%.1f"));
    }

    private static String fmt(@Nullable Double value, String format) {
        return value == null ? "-" : String.format(Locale.ROOT, format, value);
    }

    public static List<ScenarioResult> runAll(Config cfg) throws Exception {
        List<ScenarioResult> results = new ArrayList<>();
        results.add(runThroughputScenario("fifo-256b", Ordering.FIFO, 256, 50, 4, cfg.tasks(), cfg.tasks(), cfg));
        results.add(runThroughputScenario("fifo-2kb", Ordering.FIFO, 2048, 50, 4, cfg.tasks(), cfg.tasks(), cfg));
        results.add(runThroughputScenario("singular-64shard", Ordering.SINGULAR, 256, 10, 6, 100, cfg.tasks(), cfg));
        results.add(runCoalesceScenario("singular-coalesce", 256, Math.max(500, cfg.tasks() / 2), 16, cfg));
        results.add(runLatencyScenario("wakeup-notify", true, Duration.ofSeconds(5), cfg.latencySamples(), cfg));
        results.add(runLatencyScenario("wakeup-poll-50ms", false, Duration.ofMillis(50), cfg.latencySamples(), cfg));
        return results;
    }

    private static ScenarioResult runThroughputScenario(
        String name,
        Ordering ordering,
        int payloadBytes,
        int batchSize,
        int concurrency,
        int distinctKeys,
        int totalTasks,
        Config cfg
    ) throws Exception {
        String topic = "bench-" + name;
        byte[] payload = new byte[payloadBytes];
        new Random(42L + payloadBytes).nextBytes(payload);

        try (BenchDb db = BenchDb.open(cfg)) {
            CountDownLatch allDone = new CountDownLatch(totalTasks);
            Set<String> activeKeys = ConcurrentHashMap.newKeySet();
            AtomicInteger overlaps = new AtomicInteger();
            AtomicInteger executed = new AtomicInteger();

            List<Varde> engines = new ArrayList<>(cfg.nodes());
            for (int n = 0; n < cfg.nodes(); n++) {
                Varde engine = Varde.builder(db.dataSource())
                    .nodeName("bench-" + name + "-" + n)
                    .migrateSchema(n == 0 && cfg.jdbcUrl() != null)
                    .listenNotifications(true)
                    .maxDbInFlight(Math.max(16, concurrency * 2))
                    .heartbeatInterval(Duration.ofSeconds(2))
                    .nodeLease(Duration.ofSeconds(15))
                    .internalTopic(InternalTopic.of(topic, BYTES, TopicOptions.builder()
                        .ordering(ordering)
                        // `concurrency` here = claim loops; each loop runs a full batch in parallel
                        .concurrency(concurrency * batchSize)
                        .batchSize(batchSize)
                        .pollInterval(Duration.ofMillis(10))
                        .build(), task -> {
                        if (ordering == Ordering.SINGULAR && !activeKeys.add(task.identifier())) {
                            overlaps.incrementAndGet();
                        }
                        try {
                            executed.incrementAndGet();
                            allDone.countDown();
                            return Decision.success();
                        } finally {
                            if (ordering == Ordering.SINGULAR) {
                                activeKeys.remove(task.identifier());
                            }
                        }
                    }))
                    .build();
                engines.add(engine);
            }

            try {
                // Start first engine so topic exists, then pause workers? Instead push first while stopped, then measure drain!
                // Wait: pushing via a producer-only Varde lets us measure push rate and drain rate cleanly & separately.
                Varde producer = Varde.builder(db.dataSource())
                    .nodeName("bench-producer")
                    .migrateSchema(cfg.jdbcUrl() != null)
                    .listenNotifications(false)
                    .build();
                producer.start();

                long walBefore = walLsnBytes(db.raw());
                long rtPushStart = db.roundTrips();
                long pushStart = System.nanoTime();
                int chunk = 200;
                for (int i = 0; i < totalTasks; i += chunk) {
                    int end = Math.min(totalTasks, i + chunk);
                    List<TaskDraft<byte[]>> batch = new ArrayList<>(end - i);
                    for (int j = i; j < end; j++) {
                        String key = "k-" + (j % distinctKeys);
                        batch.add(TaskDraft.ofInternal(topic, BYTES, key, payload));
                    }
                    producer.pushAll(batch);
                }
                long pushElapsedNs = Math.max(1L, System.nanoTime() - pushStart);
                long rtPush = db.roundTrips() - rtPushStart;
                producer.close();

                long rtDrainStart = db.roundTrips();
                long drainStart = System.nanoTime();
                for (Varde engine : engines) {
                    engine.start();
                }
                if (!allDone.await(120, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Benchmark " + name + " timed out with remaining=" + allDone.getCount());
                }
                // Wait briefly for the final commit transaction(s) to land
                awaitEmptyQueue(db.raw());
                long drainElapsedNs = Math.max(1L, System.nanoTime() - drainStart);
                long rtDrain = db.roundTrips() - rtDrainStart;
                long walAfter = walLsnBytes(db.raw());

                TableSizes sizes = tableSizes(db.raw());
                double pushPerSec = totalTasks / (pushElapsedNs / 1e9);
                double drainPerSec = executed.get() / (drainElapsedNs / 1e9);
                double walPerTask = (walAfter - walBefore) / (double) Math.max(1, totalTasks);

                return new ScenarioResult(
                    name,
                    totalTasks,
                    executed.get(),
                    0,
                    pushPerSec,
                    drainPerSec,
                    walPerTask,
                    sizes.runQueueBytes(),
                    sizes.taskBodyBytes(),
                    sizes.taskOutcomeBytes(),
                    0.0,
                    0.0,
                    0.0,
                    overlaps.get(),
                    rtPush / (double) Math.max(1, totalTasks),
                    rtDrain / (double) Math.max(1, executed.get())
                );
            } finally {
                for (Varde engine : engines) {
                    engine.close();
                }
            }
        }
    }

    private static ScenarioResult runCoalesceScenario(
        String name,
        int payloadBytes,
        int totalPushes,
        int hotKeys,
        Config cfg
    ) throws Exception {
        String topic = "bench-" + name;
        byte[] payload = new byte[payloadBytes];
        new Random(99L + payloadBytes).nextBytes(payload);

        try (BenchDb db = BenchDb.open(cfg)) {
            AtomicInteger executed = new AtomicInteger();
            AtomicInteger overlaps = new AtomicInteger();
            Set<String> activeKeys = ConcurrentHashMap.newKeySet();

            Varde engine = Varde.builder(db.dataSource())
                .nodeName("bench-" + name)
                .migrateSchema(cfg.jdbcUrl() != null)
                .listenNotifications(true)
                .internalTopic(InternalTopic.of(topic, BYTES, TopicOptions.builder()
                    .ordering(Ordering.SINGULAR)
                    .concurrency(4)
                    .batchSize(1)
                    .pollInterval(Duration.ofMillis(10))
                    .build(), task -> {
                    if (!activeKeys.add(task.identifier())) {
                        overlaps.incrementAndGet();
                    }
                    try {
                        executed.incrementAndGet();
                        return Decision.success();
                    } finally {
                        activeKeys.remove(task.identifier());
                    }
                }))
                .build();

            engine.start();
            try {
                long walBefore = walLsnBytes(db.raw());
                long rtStart = db.roundTrips();
                long t0 = System.nanoTime();
                int coalesced = 0;
                int chunk = 50;
                for (int i = 0; i < totalPushes; i += chunk) {
                    int end = Math.min(totalPushes, i + chunk);
                    List<TaskDraft<byte[]>> batch = new ArrayList<>(end - i);
                    for (int j = i; j < end; j++) {
                        batch.add(TaskDraft.builderInternal(topic, BYTES, "hot-" + (j % hotKeys))
                            .payload(payload)
                            .insertion(Insertion.COALESCE)
                            .build());
                    }
                    List<PushResult> res = engine.pushAll(batch);
                    for (PushResult r : res) {
                        if (r.status() == PushResult.Status.COALESCED) {
                            coalesced++;
                        }
                    }
                }
                long pushNs = Math.max(1L, System.nanoTime() - t0);
                long rtAfterPush = db.roundTrips();
                awaitEmptyQueue(db.raw());
                long totalNs = Math.max(1L, System.nanoTime() - t0);
                long rtEnd = db.roundTrips();
                long walAfter = walLsnBytes(db.raw());
                TableSizes sizes = tableSizes(db.raw());

                return new ScenarioResult(
                    name,
                    totalPushes,
                    executed.get(),
                    coalesced,
                    totalPushes / (pushNs / 1e9),
                    totalPushes / (totalNs / 1e9),
                    (walAfter - walBefore) / (double) Math.max(1, totalPushes),
                    sizes.runQueueBytes(),
                    sizes.taskBodyBytes(),
                    sizes.taskOutcomeBytes(),
                    0.0,
                    0.0,
                    0.0,
                    overlaps.get(),
                    // the worker drains while pushes run, so the push figure includes some drain work
                    (rtAfterPush - rtStart) / (double) Math.max(1, totalPushes),
                    (rtEnd - rtAfterPush) / (double) Math.max(1, executed.get())
                );
            } finally {
                engine.close();
            }
        }
    }

    private static ScenarioResult runLatencyScenario(
        String name,
        boolean listenNotifications,
        Duration pollInterval,
        int samples,
        Config cfg
    ) throws Exception {
        String topic = "bench-" + name;
        try (BenchDb db = BenchDb.open(cfg)) {
            AtomicLong startHolder = new AtomicLong();
            AtomicLong latencyHolder = new AtomicLong();
            var latchHolder = new java.util.concurrent.atomic.AtomicReference<CountDownLatch>();

            Varde worker = Varde.builder(db.dataSource())
                .nodeName("bench-worker-" + name)
                .migrateSchema(cfg.jdbcUrl() != null)
                .listenNotifications(listenNotifications)
                .internalTopic(InternalTopic.of(topic, STRING, TopicOptions.builder()
                    .concurrency(2)
                    .batchSize(1)
                    .pollInterval(pollInterval)
                    .build(), task -> {
                    latencyHolder.set(System.nanoTime() - startHolder.get());
                    CountDownLatch l = latchHolder.get();
                    if (l != null) {
                        l.countDown();
                    }
                    return Decision.success();
                }))
                .build();

            // Separate producer node so we measure REAL cross-node LISTEN/NOTIFY vs polling wake-up latency!
            Varde producer = Varde.builder(db.dataSource())
                .nodeName("bench-prod-" + name)
                .migrateSchema(false)
                .listenNotifications(listenNotifications)
                .build();

            worker.start();
            producer.start();
            try {
                // Brief settle so LISTEN connection is subscribed before timing
                Thread.sleep(50);

                // Warmup 5 tasks
                for (int i = 0; i < 5; i++) {
                    CountDownLatch l = new CountDownLatch(1);
                    latchHolder.set(l);
                    startHolder.set(System.nanoTime());
                    producer.push(TaskDraft.ofInternal(topic, STRING, "warm-" + i, "w"));
                    if (!l.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Warmup timed out on " + name);
                    }
                }

                long walBefore = walLsnBytes(db.raw());
                long rtStart = db.roundTrips();
                double[] latMs = new double[samples];
                long wallStart = System.nanoTime();
                for (int i = 0; i < samples; i++) {
                    // Brief pause between pushes so the worker actually goes back to sleep (measures true wake-up latency)
                    Thread.sleep(5);
                    CountDownLatch l = new CountDownLatch(1);
                    latchHolder.set(l);
                    startHolder.set(System.nanoTime());
                    producer.push(TaskDraft.ofInternal(topic, STRING, "lat-" + i, "x"));
                    if (!l.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Latency sample timed out on " + name);
                    }
                    latMs[i] = latencyHolder.get() / 1_000_000.0;
                }
                long wallNs = Math.max(1L, System.nanoTime() - wallStart);
                long rtTotal = db.roundTrips() - rtStart;
                awaitEmptyQueue(db.raw());
                long walAfter = walLsnBytes(db.raw());
                TableSizes sizes = tableSizes(db.raw());

                Arrays.sort(latMs);
                return new ScenarioResult(
                    name,
                    samples,
                    samples,
                    0,
                    samples / (wallNs / 1e9),
                    samples / (wallNs / 1e9),
                    (walAfter - walBefore) / (double) Math.max(1, samples),
                    sizes.runQueueBytes(),
                    sizes.taskBodyBytes(),
                    sizes.taskOutcomeBytes(),
                    percentile(latMs, 50),
                    percentile(latMs, 95),
                    percentile(latMs, 99),
                    0,
                    0.0,
                    // push + wake-up + claim + complete, plus idle polls between samples
                    rtTotal / (double) Math.max(1, samples)
                );
            } finally {
                producer.close();
                worker.close();
            }
        }
    }

    private static double percentile(double[] sorted, int pct) {
        if (sorted.length == 0) {
            return 0.0;
        }
        int idx = Math.clamp((int) Math.ceil((pct / 100.0) * sorted.length) - 1, 0, sorted.length - 1);
        return sorted[idx];
    }

    private static void awaitEmptyQueue(DataSource ds) throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            try (Connection conn = ds.getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT count(*) FROM varde.run_queue")) {
                rs.next();
                if (rs.getLong(1) == 0L) {
                    return;
                }
            }
            Thread.sleep(10);
        }
    }

    private static long walLsnBytes(DataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private record TableSizes(long runQueueBytes, long taskBodyBytes, long taskOutcomeBytes) {}

    private static TableSizes tableSizes(DataSource ds) throws SQLException {
        String sql = """
            SELECT
                pg_total_relation_size('varde.run_queue')::bigint,
                0::bigint,
                pg_total_relation_size('varde.task_outcome')::bigint
            """;
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return new TableSizes(rs.getLong(1), rs.getLong(2), rs.getLong(3));
        }
    }

    private static void printTable(List<ScenarioResult> results) {
        System.out.println();
        System.out.printf(Locale.ROOT,
            "%-19s %7s %7s %6s %9s %9s %8s %7s %7s %7s %8s %7s %7s%n",
            "Scenario", "Pushed", "Exec", "Coal", "Push/s", "Drain/s", "WAL B/t", "p50 ms", "p95 ms", "p99 ms", "RQ KB",
            "RT/push", "RT/task");
        System.out.println("-".repeat(122));
        for (ScenarioResult r : results) {
            System.out.printf(Locale.ROOT,
                "%-19s %7d %7d %6d %9.0f %9.0f %8.0f %7.2f %7.2f %7.2f %8.0f %7.3f %7.3f%n",
                r.name(), r.pushed(), r.executed(), r.coalesced(),
                r.pushPerSec(), r.drainPerSec(), r.walBytesPerTask(),
                r.p50Ms(), r.p95Ms(), r.p99Ms(), r.runQueueBytes() / 1024.0,
                r.pushRoundTripsPerTask(), r.drainRoundTripsPerTask());
        }
        System.out.println();
    }
}

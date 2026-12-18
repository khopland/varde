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
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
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
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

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
     * load-run settings ({@code role} onwards) are described on {@link #parseArgs}.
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
        Config cfg = parseArgs(args);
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
                    SustainedBenchmark.WorkerReport report = SustainedBenchmark.runWorker(cfg, opt, bundle, cfg.scenario());
                    SustainedBenchmark.print(report);
                    bundle.summary(report);
                    writeJsonOut(cfg, BenchJson.pretty(report));
                } else {
                    SustainedBenchmark.Report report = SustainedBenchmark.run(cfg, opt, bundle, cfg.scenario());
                    SustainedBenchmark.print(report);
                    bundle.summary(report);
                    writeJsonOut(cfg, SustainedBenchmark.toJson(report));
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
        Config cfg = parseArgs(args);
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

        try (BenchDb db = openDb(cfg)) {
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

        try (BenchDb db = openDb(cfg)) {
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
        try (BenchDb db = openDb(cfg)) {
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
                COALESCE((SELECT sum(pg_total_relation_size(c.oid)) FROM pg_inherits i
                          JOIN pg_class c ON c.oid = i.inhrelid
                          WHERE i.inhparent = to_regclass('varde.task_body')), 0)::bigint,
                COALESCE((SELECT sum(pg_total_relation_size(c.oid)) FROM pg_inherits i
                          JOIN pg_class c ON c.oid = i.inhrelid
                          WHERE i.inhparent = 'varde.task_outcome'::regclass), 0)::bigint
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

    /**
     * How workers claim and handle in load and {@code cost} runs: {@code --batch-size} (16), {@code --concurrency} and
     * {@code --handler=task|batch} (task). With {@code task} the topics get a {@code TaskHandler}, and concurrency is how
     * many tasks a node runs at once (64, or the batch size if that is larger, since a claim never fetches more). With
     * {@code batch} they get a {@code BatchHandler}, as a {@code BatchTopicHandler} would: one call per claimed batch,
     * and concurrency is how many batches run at once, by default enough for the same tasks in flight as {@code task}
     * (4 batches of 16, or 1 of 100).
     */
    record Claiming(int batchSize, int concurrency, boolean batchHandler) {

        static final Claiming DEFAULT = new Claiming(16, 64);

        Claiming {
            if (batchSize < 1 || concurrency < 1 || (!batchHandler && concurrency < batchSize)) {
                throw new IllegalArgumentException("--batch-size must be at least 1 and at most --concurrency: "
                    + batchSize + " > " + concurrency);
            }
        }

        Claiming(int batchSize, int concurrency) {
            this(batchSize, concurrency, false);
        }

        static Claiming from(List<String> args) {
            Integer batch = null;
            Integer concurrency = null;
            boolean batchHandler = false;
            for (String arg : args) {
                if (arg.startsWith("--batch-size=")) {
                    batch = Integer.parseInt(value(arg));
                } else if (arg.startsWith("--concurrency=")) {
                    concurrency = Integer.parseInt(value(arg));
                } else if (arg.startsWith("--handler=")) {
                    batchHandler = switch (value(arg)) {
                        case "task" -> false;
                        case "batch" -> true;
                        default -> throw new IllegalArgumentException("--handler must be task or batch: " + value(arg));
                    };
                }
            }
            int b = batch == null ? DEFAULT.batchSize() : batch;
            if (concurrency != null) {
                return new Claiming(b, concurrency, batchHandler);
            }
            int tasks = Math.max(DEFAULT.concurrency(), b);
            return new Claiming(b, batchHandler ? Math.ceilDiv(tasks, Math.max(1, b)) : tasks, batchHandler);
        }
    }

    /**
     * Parses the command line, after putting the {@code --scenario} preset's arguments in front so any argument
     * given overrides them (see {@link Scenarios}). Besides the matrix flags:
     *
     * <ul>
     *   <li>{@code --scenario=<name>}: a preset ({@code matrix}, {@code cost}, {@code smoke}, {@code sustained},
     *       {@code soak-1h}, {@code soak-24h}, {@code backlog}, {@code backlog-10m})</li>
     *   <li>{@code --out=<dir>}: write a result bundle there (see {@link Bundle})</li>
     *   <li>{@code --role=all|producer|worker} and {@code --run-id=<id>}: split a load run over several JVMs</li>
     *   <li>{@code --warmup=<duration>}: push at the rate this long before measuring</li>
     *   <li>{@code --seed-ready=<n>}: push n ready tasks before any worker starts ({@code 10m}, {@code 500k} work)</li>
     *   <li>{@code --sample-interval=<duration>}: time-series resolution (default 10 s)</li>
     *   <li>{@code --fingerprint=<key>=<value>}: add a fact to the fingerprint (repeatable)</li>
     *   <li>{@code --sweep-keys=<n,...>} and {@code --sweep-active=<n,...>}: the cells of {@code singular-sweep}</li>
     *   <li>{@code --singular-share=<0..1>} (0.3), {@code --retry-share=<0..1>} (0.02), {@code --dead-letter-share}
     *       (0) and {@code --listen=false}: the load mix, and whether workers hold a {@code LISTEN} connection</li>
     *   <li>{@code --keep-succeeded-days=<n>} (0): record succeeded tasks in {@code task_outcome} and keep them n days</li>
     *   <li>{@code --batch-size=<n>} (16) and {@code --concurrency=<n>} (64, or the batch size if that is larger): the
     *       most tasks one claim fetches, and the most one node runs at once, in load and {@code cost} runs</li>
     *   <li>{@code --handler=task|batch} (task): run the topics with a {@code TaskHandler} or a {@code BatchHandler}
     *       (one call per claimed batch; {@code --concurrency} then counts batches), in load and {@code cost} runs</li>
     *   <li>{@code --handler-ms=<n>} (0): load-run handlers sleep this long, standing in for I/O; a batch handler sleeps
     *       once per batch</li>
     *   <li>{@code --ramp-step=<n>}, {@code --ramp-every=<duration>} (5m) and {@code --ramp-max-p99=<ms>} (1000): step
     *       the rate up from {@code --rate} until it stops being healthy, and report the knee</li>
     *   <li>{@code --max-load=<x>}: refuse to start above this load average per CPU</li>
     *   <li>{@code --drop-after}: drop the {@code varde} and {@code varde_bench} schemas when done</li>
     *   <li>{@code --allow-any-database}: allow a database whose name doesn't contain {@code bench}</li>
     * </ul>
     */
    private static final java.util.regex.Pattern LOAD_MIX_FLAGS =
        java.util.regex.Pattern.compile(
            "--(singular-share|retry-share|dead-letter-share|listen|keep-succeeded-days|batch-size|concurrency|handler|handler-ms)=");

    static Config parseArgs(String[] rawArgs) {
        List<String> args = Scenarios.expand(Arrays.asList(rawArgs));
        int tasks = 5_000;
        int latencySamples = 60;
        int nodes = 1;
        String jdbcUrl = null;
        String user = null;
        String password = null;
        Path jsonOut = null;
        Duration duration = null;
        int rate = 1_000;
        Integer prepareThreshold = null;
        double simulatedRttMs = 0.0;
        String scenario = null;
        Path outDir = null;
        SustainedBenchmark.Role role = SustainedBenchmark.Role.ALL;
        String runId = null;
        Duration warmup = Duration.ZERO;
        long seedReady = 0;
        Duration sampleInterval = Duration.ofSeconds(10);
        Map<String, String> fingerprint = new TreeMap<>();
        boolean dropAfter = false;
        double maxLoad = -1;
        boolean allowAnyDatabase = false;

        for (String arg : args) {
            if (arg.startsWith("--tasks=")) {
                tasks = Integer.parseInt(value(arg));
            } else if (arg.startsWith("--latency-samples=")) {
                latencySamples = Integer.parseInt(value(arg));
            } else if (arg.startsWith("--nodes=")) {
                nodes = Integer.parseInt(value(arg));
            } else if (arg.startsWith("--jdbc-url=")) {
                jdbcUrl = value(arg);
            } else if (arg.startsWith("--user=")) {
                user = value(arg);
            } else if (arg.startsWith("--password=")) {
                password = value(arg);
            } else if (arg.startsWith("--json-out=")) {
                jsonOut = Path.of(value(arg));
            } else if (arg.startsWith("--duration=")) {
                duration = parseDuration(value(arg));
            } else if (arg.startsWith("--rate=")) {
                rate = parseRate(value(arg));
            } else if (arg.startsWith("--prepare-threshold=")) {
                prepareThreshold = Integer.parseInt(value(arg));
            } else if (arg.startsWith("--simulated-rtt-ms=")) {
                simulatedRttMs = Double.parseDouble(value(arg));
            } else if (arg.startsWith("--scenario=")) {
                scenario = value(arg);
            } else if (arg.startsWith("--out=")) {
                outDir = Path.of(value(arg));
            } else if (arg.startsWith("--role=")) {
                role = SustainedBenchmark.Role.valueOf(value(arg).toUpperCase(Locale.ROOT));
            } else if (arg.startsWith("--run-id=")) {
                runId = value(arg);
            } else if (arg.startsWith("--warmup=")) {
                String w = value(arg).trim();
                warmup = w.equals("0") ? Duration.ZERO : parseDuration(w);
            } else if (arg.startsWith("--seed-ready=")) {
                seedReady = parseCount(value(arg));
            } else if (arg.startsWith("--sample-interval=")) {
                sampleInterval = parseDuration(value(arg));
            } else if (arg.startsWith("--fingerprint=")) {
                String kv = value(arg);
                int eq = kv.indexOf('=');
                if (eq <= 0) {
                    throw new IllegalArgumentException("--fingerprint takes key=value: " + arg);
                }
                fingerprint.put(kv.substring(0, eq).trim().toLowerCase(Locale.ROOT), kv.substring(eq + 1).trim());
            } else if (arg.equals("--drop-after")) {
                dropAfter = true;
            } else if (arg.startsWith("--max-load=")) {
                maxLoad = Double.parseDouble(value(arg));
            } else if (arg.equals("--allow-any-database")) {
                allowAnyDatabase = true;
            } else if (!arg.startsWith("--sweep-keys=") && !arg.startsWith("--sweep-active=")
                && !arg.startsWith("--ramp-") && !LOAD_MIX_FLAGS.matcher(arg).lookingAt()) {
                // Read from Config.args() by SweepScenario, SustainedBenchmark.Ramp and SustainedBenchmark.Options.from
                throw new IllegalArgumentException("Unknown argument: " + arg);
            }
        }
        String resolvedScenario = scenario != null ? scenario : duration != null ? "sustained" : "matrix";
        Scenarios.kind(resolvedScenario);
        String resolvedRunId = runId != null ? runId
            : resolvedScenario + "-" + java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss", Locale.ROOT)
                .withZone(java.time.ZoneOffset.UTC).format(java.time.Instant.now());
        if (role == SustainedBenchmark.Role.WORKER && runId == null) {
            throw new IllegalArgumentException("--role=worker needs the producer's --run-id");
        }
        return new Config(tasks, latencySamples, nodes, jdbcUrl, user, password, jsonOut, duration, rate, prepareThreshold,
            simulatedRttMs, resolvedScenario, outDir, role, resolvedRunId, warmup, seedReady, sampleInterval, fingerprint,
            // The preset's flags too: scenarios read --ramp-*, --sweep-* and the load mix from here
            dropAfter, maxLoad, allowAnyDatabase, args.stream().map(VardeBenchmark::redact).toList());
    }

    private static String value(String arg) {
        return arg.substring(arg.indexOf('=') + 1);
    }

    private static String redact(String arg) {
        return arg.startsWith("--password=") ? "--password=***" : arg;
    }

    /** {@code 1000}, {@code 500k} or {@code 10m} (millions). */
    static long parseCount(String text) {
        String t = text.trim().toLowerCase(Locale.ROOT).replace("_", "");
        long multiplier = 1;
        if (t.endsWith("k")) {
            multiplier = 1_000;
            t = t.substring(0, t.length() - 1);
        } else if (t.endsWith("m")) {
            multiplier = 1_000_000;
            t = t.substring(0, t.length() - 1);
        }
        try {
            long n = Long.parseLong(t) * multiplier;
            if (n < 0) {
                throw new IllegalArgumentException("count must not be negative: " + text);
            }
            return n;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Not a count: " + text, e);
        }
    }

    /**
     * {@code 90s}, {@code 10m}, {@code 1h}, {@code 500ms}, or ISO-8601 ({@code PT1H}).
     *
     * @throws IllegalArgumentException if the text is blank, malformed, or not a positive duration
     */
    static Duration parseDuration(String text) {
        String t = text.trim().toLowerCase(Locale.ROOT);
        if (t.isEmpty()) {
            throw new IllegalArgumentException("--duration must not be empty (e.g. 90s, 10m, 1h, 500ms or PT1H)");
        }
        Duration duration;
        try {
            if (t.startsWith("pt")) {
                duration = Duration.parse(t);
            } else if (t.endsWith("ms")) {
                duration = Duration.ofMillis(Long.parseLong(t.substring(0, t.length() - 2)));
            } else {
                long value = Long.parseLong(t.substring(0, t.length() - 1));
                duration = switch (t.charAt(t.length() - 1)) {
                    case 's' -> Duration.ofSeconds(value);
                    case 'm' -> Duration.ofMinutes(value);
                    case 'h' -> Duration.ofHours(value);
                    default -> throw new IllegalArgumentException("Unsupported duration: " + text);
                };
            }
        } catch (NumberFormatException | DateTimeParseException | ArithmeticException e) {
            throw new IllegalArgumentException("Unsupported duration: " + text, e);
        }
        if (duration.isNegative() || duration.isZero()) {
            throw new IllegalArgumentException("--duration must be positive: " + text);
        }
        return duration;
    }

    static int parseRate(String text) {
        int rate;
        try {
            rate = Integer.parseInt(text.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--rate must be a whole number of tasks per second: " + text, e);
        }
        if (rate < 0) {
            throw new IllegalArgumentException("--rate must not be negative: " + text);
        }
        return rate;
    }

    /**
     * Opens the benchmark database. Engines use {@link BenchDb#dataSource()}, which counts round trips
     * and adds {@code --simulated-rtt-ms} to each; the harness's own measurement queries use
     * {@link BenchDb#raw()}.
     */
    static BenchDb openDb(Config cfg) throws SQLException, IOException {
        RawDb raw = openRawDb(cfg);
        Duration rtt = Duration.ofNanos(Math.round(cfg.simulatedRttMs() * 1_000_000.0));
        return new BenchDb(new RoundTripDataSource(raw.dataSource(), rtt), raw.dataSource(), raw.closer());
    }

    private record RawDb(DataSource dataSource, Runnable closer) {}

    private static RawDb openRawDb(Config cfg) throws SQLException, IOException {
        Integer prepareThreshold = cfg.prepareThreshold();
        if (cfg.jdbcUrl() == null) {
            EmbeddedVardePostgres.TestDatabase embedded = EmbeddedVardePostgres.createDatabase();
            if (prepareThreshold == null) {
                return new RawDb(embedded.dataSource(), embedded::close);
            }
            HikariDataSource base = embedded.dataSource();
            HikariConfig hc = new HikariConfig();
            hc.setJdbcUrl(base.getJdbcUrl());
            hc.setUsername(base.getUsername());
            hc.setPassword(base.getPassword());
            hc.setMaximumPoolSize(base.getMaximumPoolSize());
            hc.addDataSourceProperty("prepareThreshold", prepareThreshold);
            HikariDataSource ds = new HikariDataSource(hc);
            return new RawDb(ds, () -> {
                ds.close();
                embedded.close();
            });
        }
        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(cfg.jdbcUrl());
        if (prepareThreshold != null) {
            hc.addDataSourceProperty("prepareThreshold", prepareThreshold);
        }
        if (cfg.user() != null) {
            hc.setUsername(cfg.user());
        }
        if (cfg.password() != null) {
            hc.setPassword(cfg.password());
        }
        hc.setMaximumPoolSize(32);
        HikariDataSource ds = new HikariDataSource(hc);
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            String database;
            try (ResultSet rs = st.executeQuery("/*bench*/ SELECT current_database()")) {
                rs.next();
                database = rs.getString(1);
            }
            if (!cfg.allowAnyDatabase() && !database.toLowerCase(Locale.ROOT).contains("bench")) {
                ds.close();
                throw new IllegalStateException("Refusing to use database " + database + ": the benchmark drops its "
                    + "varde schema. Use a database whose name contains 'bench', or pass --allow-any-database.");
            }
            if (cfg.resetsSchema()) {
                st.execute("/*bench*/ DROP SCHEMA IF EXISTS varde CASCADE");
            }
        } catch (SQLException | RuntimeException e) {
            ds.close();
            throw e;
        }
        return new RawDb(ds, ds::close);
    }

    /** Drops what a run created in an external database ({@code --drop-after}). */
    static void dropSchemas(DataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("/*bench*/ DROP SCHEMA IF EXISTS varde CASCADE");
            st.execute("/*bench*/ DROP SCHEMA IF EXISTS varde_bench CASCADE");
        }
    }

    record BenchDb(RoundTripDataSource dataSource, DataSource raw, Runnable closer) implements AutoCloseable {

        /** Round trips the engines have made so far. */
        long roundTrips() {
            return dataSource.roundTrips();
        }

        @Override
        public void close() {
            closer.run();
        }
    }
}

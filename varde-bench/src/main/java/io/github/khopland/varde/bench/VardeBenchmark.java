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
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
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

    private VardeBenchmark() {}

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
        double simulatedRttMs
    ) {
        public Config {
            if (simulatedRttMs < 0) {
                throw new IllegalArgumentException("--simulated-rtt-ms must be >= 0");
            }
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
        Config cfg = parseArgs(args);
        Duration duration = cfg.duration();
        if (duration != null) {
            SustainedBenchmark.Report report =
                SustainedBenchmark.run(cfg, SustainedBenchmark.Options.of(duration, cfg.rate(), cfg.nodes()));
            SustainedBenchmark.print(report);
            if (cfg.jsonOut() != null) {
                Files.writeString(cfg.jsonOut(), SustainedBenchmark.toJson(report), StandardCharsets.UTF_8);
                System.out.println("Wrote JSON sustained report to: " + cfg.jsonOut().toAbsolutePath());
            }
            return;
        }
        List<ScenarioResult> results = runAll(cfg);
        printTable(results);
        if (cfg.jsonOut() != null) {
            Files.writeString(cfg.jsonOut(), toJson(results), StandardCharsets.UTF_8);
            System.out.println("Wrote JSON benchmark report to: " + cfg.jsonOut().toAbsolutePath());
        }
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
        TopicRef<byte[]> topic = TopicRef.of("bench-" + name, byte[].class);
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
                    .managePartitions(false)
                    .listenNotifications(true)
                    .maxDbInFlight(Math.max(16, concurrency * 2))
                    .heartbeatInterval(Duration.ofSeconds(2))
                    .nodeLease(Duration.ofSeconds(15))
                    .topic(topic, TopicOptions.builder()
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
                    })
                    .build();
                engines.add(engine);
            }

            try {
                // Start first engine so topic exists, then pause workers? Instead push first while stopped, then measure drain!
                // Wait: pushing via a producer-only Varde lets us measure push rate and drain rate cleanly & separately.
                Varde producer = Varde.builder(db.dataSource())
                    .nodeName("bench-producer")
                    .migrateSchema(cfg.jdbcUrl() != null)
                    .managePartitions(false)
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
                        batch.add(TaskDraft.of(topic, key, payload));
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
        TopicRef<byte[]> topic = TopicRef.of("bench-" + name, byte[].class);
        byte[] payload = new byte[payloadBytes];
        new Random(99L + payloadBytes).nextBytes(payload);

        try (BenchDb db = openDb(cfg)) {
            AtomicInteger executed = new AtomicInteger();
            AtomicInteger overlaps = new AtomicInteger();
            Set<String> activeKeys = ConcurrentHashMap.newKeySet();

            Varde engine = Varde.builder(db.dataSource())
                .nodeName("bench-" + name)
                .migrateSchema(cfg.jdbcUrl() != null)
                .managePartitions(false)
                .listenNotifications(true)
                .topic(topic, TopicOptions.builder()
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
                })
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
                        batch.add(TaskDraft.builder(topic, "hot-" + (j % hotKeys))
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
        TopicRef<String> topic = TopicRef.of("bench-" + name, String.class);
        try (BenchDb db = openDb(cfg)) {
            AtomicLong startHolder = new AtomicLong();
            AtomicLong latencyHolder = new AtomicLong();
            var latchHolder = new java.util.concurrent.atomic.AtomicReference<CountDownLatch>();

            Varde worker = Varde.builder(db.dataSource())
                .nodeName("bench-worker-" + name)
                .migrateSchema(cfg.jdbcUrl() != null)
                .managePartitions(false)
                .listenNotifications(listenNotifications)
                .topic(topic, TopicOptions.builder()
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
                })
                .build();

            // Separate producer node so we measure REAL cross-node LISTEN/NOTIFY vs polling wake-up latency!
            Varde producer = Varde.builder(db.dataSource())
                .nodeName("bench-prod-" + name)
                .migrateSchema(false)
                .managePartitions(false)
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
                    producer.push(TaskDraft.of(topic, "warm-" + i, "w"));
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
                    producer.push(TaskDraft.of(topic, "lat-" + i, "x"));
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
                          WHERE i.inhparent = 'varde.task_body'::regclass), 0)::bigint,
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

    private static String toJson(List<ScenarioResult> results) {
        StringBuilder sb = new StringBuilder("[\n");
        for (int i = 0; i < results.size(); i++) {
            ScenarioResult r = results.get(i);
            if (i > 0) {
                sb.append(",\n");
            }
            sb.append(String.format(Locale.ROOT,
                "  {\"name\":\"%s\",\"pushed\":%d,\"executed\":%d,\"coalesced\":%d,"
                    + "\"pushPerSec\":%.1f,\"drainPerSec\":%.1f,\"walBytesPerTask\":%.1f,"
                    + "\"runQueueBytes\":%d,\"taskBodyBytes\":%d,\"taskOutcomeBytes\":%d,"
                    + "\"p50Ms\":%.2f,\"p95Ms\":%.2f,\"p99Ms\":%.2f,\"singularOverlaps\":%d,"
                    + "\"pushRoundTripsPerTask\":%.3f,\"drainRoundTripsPerTask\":%.3f}",
                r.name(), r.pushed(), r.executed(), r.coalesced(),
                r.pushPerSec(), r.drainPerSec(), r.walBytesPerTask(),
                r.runQueueBytes(), r.taskBodyBytes(), r.taskOutcomeBytes(),
                r.p50Ms(), r.p95Ms(), r.p99Ms(), r.singularOverlaps(),
                r.pushRoundTripsPerTask(), r.drainRoundTripsPerTask()));
        }
        return sb.append("\n]\n").toString();
    }

    static Config parseArgs(String[] args) {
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

        for (String arg : args) {
            if (arg.startsWith("--tasks=")) {
                tasks = Integer.parseInt(arg.substring("--tasks=".length()));
            } else if (arg.startsWith("--latency-samples=")) {
                latencySamples = Integer.parseInt(arg.substring("--latency-samples=".length()));
            } else if (arg.startsWith("--nodes=")) {
                nodes = Integer.parseInt(arg.substring("--nodes=".length()));
            } else if (arg.startsWith("--jdbc-url=")) {
                jdbcUrl = arg.substring("--jdbc-url=".length());
            } else if (arg.startsWith("--user=")) {
                user = arg.substring("--user=".length());
            } else if (arg.startsWith("--password=")) {
                password = arg.substring("--password=".length());
            } else if (arg.startsWith("--json-out=")) {
                jsonOut = Path.of(arg.substring("--json-out=".length()));
            } else if (arg.startsWith("--duration=")) {
                duration = parseDuration(arg.substring("--duration=".length()));
            } else if (arg.startsWith("--rate=")) {
                rate = parseRate(arg.substring("--rate=".length()));
            } else if (arg.startsWith("--prepare-threshold=")) {
                prepareThreshold = Integer.parseInt(arg.substring("--prepare-threshold=".length()));
            } else if (arg.startsWith("--simulated-rtt-ms=")) {
                simulatedRttMs = Double.parseDouble(arg.substring("--simulated-rtt-ms=".length()));
            } else {
                throw new IllegalArgumentException("Unknown argument: " + arg);
            }
        }
        return new Config(tasks, latencySamples, nodes, jdbcUrl, user, password, jsonOut, duration, rate, prepareThreshold,
            simulatedRttMs);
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
        if (rate <= 0) {
            throw new IllegalArgumentException("--rate must be positive: " + text);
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
            st.execute("DROP SCHEMA IF EXISTS varde CASCADE");
        }
        return new RawDb(ds, ds::close);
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

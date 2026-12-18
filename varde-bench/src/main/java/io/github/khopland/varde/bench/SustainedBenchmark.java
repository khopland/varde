package io.github.khopland.varde.bench;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;

import com.zaxxer.hikari.HikariDataSource;
import org.HdrHistogram.Histogram;
import org.jspecify.annotations.Nullable;

/**
 * Load runs: pushes at a fixed rate for a fixed time while workers drain, then reports what the load cost
 * Postgres per task, from statistics snapshots before and after the measured window, plus a time series.
 *
 * <p>The workload mixes a FIFO topic and a SINGULAR topic, and retries a share of first attempts after one
 * second so the scheduled path (fail, promote, claim again) carries load too.
 *
 * <p><b>Roles.</b> {@code --role=all} (the default) runs the producer and {@code --nodes} worker nodes in this
 * JVM. To spread the load over several JVMs (pods), start one {@code --role=producer} and any number of
 * {@code --role=worker}, all with the same {@code --run-id} and {@code --jdbc-url}. They coordinate through
 * {@code varde_bench.control}: the producer resets the schema, seeds any backlog, then marks the run
 * {@code ready}; workers wait for that before starting their nodes, and stop when the producer marks it
 * {@code done}. {@code merge} then combines the producer's bundle with the workers' latency histograms.
 *
 * <p><b>Latency</b> is push to handler start, measured from each task's intended push time (see
 * {@link LatencyRecorder}). Tasks pushed during {@code --warmup} aren't counted at all; tasks from the
 * backlog seeder count as executed but have no latency (they wait on purpose).
 */
final class SustainedBenchmark {

    private SustainedBenchmark() {}

    enum Role { ALL, PRODUCER, WORKER }

    record Options(
        Duration duration,
        int rate,
        int nodes,
        double singularShare,
        int singularKeys,
        double retryShare,
        int payloadBytes,
        Duration warmup,
        long seedReady,
        Role role,
        String runId,
        Duration sampleInterval,
        Duration statementsInterval,
        int concurrency,
        int batchSize,
        Duration drainTimeout,
        double deadLetterShare,
        boolean listen,
        int keepSucceededDays,
        Duration handlerTime,
        boolean batchHandler
    ) {
        Options {
            if (duration.isNegative() || duration.isZero()) {
                throw new IllegalArgumentException("duration must be positive: " + duration);
            }
            if (rate < 0) {
                throw new IllegalArgumentException("rate must not be negative: " + rate);
            }
            if (rate == 0 && seedReady == 0 && role != Role.WORKER) {
                throw new IllegalArgumentException("--rate=0 needs --seed-ready: there would be nothing to run");
            }
            if (payloadBytes < PAYLOAD_HEADER) {
                throw new IllegalArgumentException("payload must be at least " + PAYLOAD_HEADER + " bytes: " + payloadBytes);
            }
            if (keepSucceededDays < 0) {
                throw new IllegalArgumentException("--keep-succeeded-days must not be negative: " + keepSucceededDays);
            }
            if (handlerTime.isNegative()) {
                throw new IllegalArgumentException("--handler-ms must not be negative: " + handlerTime);
            }
            if (warmup.isNegative() || seedReady < 0) {
                throw new IllegalArgumentException("warmup and seed-ready must not be negative");
            }
            if (!(singularShare >= 0 && singularShare <= 1) || retryShare < 0 || deadLetterShare < 0
                || retryShare + deadLetterShare > 1) {
                throw new IllegalArgumentException("--singular-share must be in 0..1, and --retry-share plus "
                    + "--dead-letter-share at most 1");
            }
        }

        Options withRate(int newRate) {
            return new Options(duration, newRate, nodes, singularShare, singularKeys, retryShare, payloadBytes, warmup,
                seedReady, role, runId, sampleInterval, statementsInterval, concurrency, batchSize, drainTimeout,
                deadLetterShare, listen, keepSucceededDays, handlerTime, batchHandler);
        }

        static Options of(Duration duration, int rate, int nodes) {
            return new Options(duration, rate, Math.max(1, nodes), 0.3, 1_000, 0.02, 256, Duration.ZERO, 0, Role.ALL,
                "local", Duration.ofSeconds(10), Duration.ofMinutes(5), 64, 16, Duration.ofMinutes(10), 0, true, 0,
                Duration.ZERO, false);
        }

        /**
         * The load options from the command line: {@code --singular-share} (0.3), {@code --retry-share} (0.02, fail
         * the first attempt and retry after 1 s), {@code --dead-letter-share} (0: fail twice, then dead-letter),
         * {@code --listen=false} (workers poll instead of holding a {@code LISTEN} connection) and
         * {@code --keep-succeeded-days} (0, Varde's default: succeeded tasks leave no {@code task_outcome} row) and
         * {@code --handler-ms} (0: each handler call sleeps this long first, standing in for I/O, so
         * {@code --concurrency} matters as it does for a handler that calls another service; a batch handler sleeps once
         * per batch) and {@code --handler=batch} (see {@link VardeBenchmark.Claiming}).
         */
        static Options from(VardeBenchmark.Config cfg, Duration duration) {
            double singular = 0.3;
            double retry = 0.02;
            double deadLetter = 0;
            boolean listen = true;
            int keepSucceededDays = 0;
            Duration handlerTime = Duration.ZERO;
            VardeBenchmark.Claiming claiming = VardeBenchmark.Claiming.from(cfg.args());
            for (String arg : cfg.args()) {
                String value = arg.substring(arg.indexOf('=') + 1).trim();
                if (arg.startsWith("--singular-share=")) {
                    singular = Double.parseDouble(value);
                } else if (arg.startsWith("--retry-share=")) {
                    retry = Double.parseDouble(value);
                } else if (arg.startsWith("--dead-letter-share=")) {
                    deadLetter = Double.parseDouble(value);
                } else if (arg.startsWith("--listen=")) {
                    listen = Boolean.parseBoolean(value);
                } else if (arg.startsWith("--keep-succeeded-days=")) {
                    keepSucceededDays = Integer.parseInt(value);
                } else if (arg.startsWith("--handler-ms=")) {
                    handlerTime = Duration.ofNanos(Math.round(Double.parseDouble(value) * 1e6));
                }
            }
            return new Options(duration, cfg.rate(), cfg.nodes(), singular, 1_000, retry, 256, cfg.warmup(),
                cfg.seedReady(), cfg.role(), cfg.runId(), cfg.sampleInterval(), Duration.ofMinutes(5),
                claiming.concurrency(), claiming.batchSize(),
                Duration.ofMinutes(10), deadLetter, listen, keepSucceededDays, handlerTime, claiming.batchHandler());
        }
    }

    /**
     * Bytes 0-7: intended push time (epoch nanos); byte 8: the task's kind, {@link #WARMUP} (not counted),
     * {@link #MEASURED} (counted, latency recorded) or {@link #SEEDED} (counted, no latency: it waited on purpose).
     */
    static final int PAYLOAD_HEADER = 9;

    static final byte WARMUP = 0;
    static final byte MEASURED = 1;
    static final byte SEEDED = 2;

    /**
     * A stepped rate ({@code --ramp-step}): start at {@code --rate}, add {@code step} tasks/s every {@code every}, and
     * stop at the first step whose p99 is over {@code maxP99Ms}, once the ready backlog has grown by more than a
     * second of work for three steps in a row, when the producer falls behind, or at {@code --duration}.
     *
     * @param step tasks/s added per step
     * @param every how long each step lasts
     * @param maxP99Ms the p99 that ends the ramp
     */
    record Ramp(int step, Duration every, double maxP99Ms) {
        Ramp {
            if (step <= 0 || every.isNegative() || every.isZero() || maxP99Ms <= 0) {
                throw new IllegalArgumentException("--ramp-step, --ramp-every and --ramp-max-p99 must be positive");
            }
        }

        /** {@code --ramp-step=<n>} (required for a ramp), {@code --ramp-every} (5m), {@code --ramp-max-p99} (1000 ms). */
        static @Nullable Ramp from(List<String> args) {
            Integer step = null;
            Duration every = Duration.ofMinutes(5);
            double maxP99 = 1000;
            for (String arg : args) {
                String value = arg.substring(arg.indexOf('=') + 1);
                if (arg.startsWith("--ramp-step=")) {
                    step = Integer.parseInt(value.trim());
                } else if (arg.startsWith("--ramp-every=")) {
                    every = VardeBenchmark.parseDuration(value);
                } else if (arg.startsWith("--ramp-max-p99=")) {
                    maxP99 = Double.parseDouble(value.trim().replace("ms", ""));
                }
            }
            return step == null ? null : new Ramp(step, every, maxP99);
        }
    }

    /**
     * One step of a ramp.
     *
     * @param rate tasks/s offered
     * @param seconds how long the step ran
     * @param target tasks the step should have pushed
     * @param pushed tasks it pushed (fewer when the producer fell behind)
     * @param completedPerSec tasks executed per second during the step
     * @param p50Ms push-to-start p50 of tasks that started during the step
     * @param p99Ms push-to-start p99
     * @param maxMs push-to-start max
     * @param readyAtEnd ready backlog when the step ended
     * @param healthy p99 within the limit, backlog under two seconds of work, and nearly every task pushed
     */
    record Step(
        int rate, double seconds, long target, long pushed, double completedPerSec, double p50Ms, double p99Ms,
        double maxMs, long readyAtEnd, boolean healthy
    ) {}

    record TableStat(
        String table,
        long inserted,
        long updated,
        long hotUpdated,
        long deleted,
        long deadTuplesEnd,
        long autovacuums,
        long autoanalyzes
    ) {}

    record IndexStat(String index, long scans, long tuplesRead, long bytesEnd, long bytesPeak) {}

    record FunctionStat(String function, long calls, double totalMs) {}

    record StatementStat(String query, long calls, long rows, double meanMs) {}

    record WalRecordStat(String recordType, long count, long bytes) {}

    /** WAL block references in the window for one Varde relation (partitions roll up to their parent). */
    record WalRelationStat(String relation, String recordType, long count) {}

    /**
     * One line of {@code series.jsonl}.
     *
     * @param t seconds since sampling began (seed and warmup included)
     * @param phase {@code seed}, {@code warmup}, {@code run} or {@code drain}: which part of the run the sample is from
     * @param ready ready tasks
     * @param active tasks running
     * @param scheduled tasks waiting for a retry or a delay
     * @param completedPerSec tasks executed per second since the previous sample (by this process's workers; a
     *     producer without workers counts {@code task_outcome} inserts instead)
     * @param p50Ms push-to-start p50 over this interval (this JVM's workers; 0 without any)
     * @param p99Ms push-to-start p99 over this interval
     * @param maxMs push-to-start max over this interval
     * @param runQueueBytes {@code run_queue} with its indexes and TOAST
     * @param indexBytes the {@code run_queue} indexes alone
     * @param deadTuples dead tuples in {@code run_queue}
     * @param autovacuums autovacuum runs on Varde tables so far
     * @param walBytes WAL written since the run started
     * @param checkpoints checkpoints since the run started; null where the server doesn't report them
     * @param loadAverage this machine's one-minute load average divided by its processors
     */
    record Sample(
        double t,
        String phase,
        long ready,
        long active,
        long scheduled,
        double completedPerSec,
        double p50Ms,
        double p99Ms,
        double maxMs,
        long runQueueBytes,
        long indexBytes,
        long deadTuples,
        long autovacuums,
        long walBytes,
        @Nullable Long checkpoints,
        double loadAverage,
        Map<String, Integer> waits,
        double oldestXactSeconds,
        Map<String, Long> indexReads
    ) {}

    record StatementsSnapshot(double t, List<StatementDelta> statements) {}

    record StatementDelta(String query, long calls, long rows, double totalMs, double meanMs, long sharedBuffers) {}

    record Report(
        String scenario,
        String role,
        String runId,
        String server,
        Map<String, String> settings,
        Options options,
        double seedSeconds,
        double seedPerSec,
        double warmupSeconds,
        double seconds,
        long pushed,
        long executed,
        long retried,
        long deadLettered,
        double drainSecondsAfterStop,
        double p50Ms,
        double p95Ms,
        double p99Ms,
        double p999Ms,
        double maxMs,
        @Nullable String latencyHistogram,
        long maxReady,
        long maxRunQueueBytes,
        int singularOverlaps,
        long transactions,
        long walBytes,
        long walRecords,
        long walFpi,
        long roundTrips,
        long purgedOutcomeRows,
        List<TableStat> tables,
        List<IndexStat> indexes,
        List<FunctionStat> functions,
        List<StatementStat> statements,
        long walWindowTasks,
        List<WalRecordStat> walWindow,
        List<WalRelationStat> walByRelation,
        List<String> notes,
        List<Sample> samples,
        List<Step> steps,
        @Nullable Integer kneeRate,
        @Nullable String rampStop
    ) {
        double perTask(long value) {
            return value / (double) Math.max(1, executed);
        }
    }

    /** What a {@code --role=worker} JVM reports: its share of executions and its latency histogram. */
    record WorkerReport(
        String scenario,
        String role,
        String runId,
        int nodes,
        double seconds,
        long executed,
        long retried,
        long deadLettered,
        int singularOverlaps,
        double p50Ms,
        double p99Ms,
        double maxMs,
        @Nullable String latencyHistogram,
        long roundTrips,
        List<String> notes
    ) {}

    private static final Duration WAL_WINDOW = Duration.ofSeconds(60);
    private static final long WAL_CHUNK_BYTES = 32L << 20;
    private static final TypeRef<byte[]> BYTES = TypeRef.of(byte[].class);
    private static final String FIFO = "sustained-fifo";
    private static final String SINGULAR = "sustained-singular";

    static Report run(VardeBenchmark.Config cfg, Options opt) throws Exception {
        return run(cfg, opt, Bundle.open(null, opt.runId(), "sustained", opt.role().name().toLowerCase(Locale.ROOT),
            List.of()), "sustained");
    }

    /** Runs the producer side ({@code all} or {@code producer}). */
    static Report run(VardeBenchmark.Config cfg, Options opt, Bundle bundle, String scenario) throws Exception {
        if (opt.role() == Role.WORKER) {
            throw new IllegalArgumentException("use runWorker for --role=worker");
        }
        Ramp ramp = Ramp.from(cfg.args());
        if (ramp != null && opt.role() != Role.ALL) {
            throw new IllegalArgumentException("--ramp-step needs --role=all: the ramp reads the workers' latency");
        }
        List<String> notes = Collections.synchronizedList(new ArrayList<>());
        try (VardeBenchmark.BenchDb db = VardeBenchmark.openDb(cfg)) {
            DataSource ds = db.raw();
            DataSource engineDs = db.dataSource();
            Varde migrator = Varde.builder(engineDs).nodeName("bench-migrate").processingEnabled(false).build();
            migrator.start();
            migrator.close();
            Control control = Control.create(ds, opt.runId());
            prepareStatistics(ds, cfg.jdbcUrl() == null, notes);
            bundle.fingerprint(Fingerprint.collect(ds, cfg.fingerprintExtras()));

            WorkerState workers = new WorkerState(opt);
            Varde producer = Varde.builder(engineDs)
                .nodeName("bench-producer")
                .migrateSchema(false)
                .processingEnabled(false)
                .build();
            ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
            List<Varde> nodes = List.of();
            boolean nodesClosed = false;
            try {
                producer.start();
                Monitor monitor = new Monitor(ds, bundle, workers.latency, notes,
                    opt.role() == Role.ALL ? workers.executed::get : null);

                // Seed the backlog before any worker runs, so it really is a backlog
                double seedSeconds = 0;
                if (opt.seedReady() > 0) {
                    monitor.phase("seed");
                    ScheduledFuture<?> seedSampling = sampler.scheduleAtFixedRate(monitor::sample, 0,
                        opt.sampleInterval().toMillis(), TimeUnit.MILLISECONDS);
                    long t0 = System.nanoTime();
                    seed(producer, opt, notes);
                    seedSeconds = (System.nanoTime() - t0) / 1e9;
                    seedSampling.cancel(false);
                }
                if (opt.role() == Role.ALL) {
                    nodes = workers.startNodes(engineDs, "bench-sustained-");
                }
                control.mark("ready");

                long startEpoch = LatencyRecorder.epochNanos();
                double warmupSeconds = 0;
                if (!opt.warmup().isZero() && opt.rate() > 0) {
                    monitor.phase("warmup");
                    ScheduledFuture<?> warmSampling = sampler.scheduleAtFixedRate(monitor::sample, 0,
                        opt.sampleInterval().toMillis(), TimeUnit.MILLISECONDS);
                    long t0 = System.nanoTime();
                    produce(producer, opt, startEpoch, startEpoch + opt.warmup().toNanos(), 0, WARMUP);
                    warmupSeconds = (System.nanoTime() - t0) / 1e9;
                    warmSampling.cancel(false);
                    startEpoch = LatencyRecorder.epochNanos();
                }

                workers.latency.reset();
                Snapshot before = Snapshot.take(ds);
                resetStatements(ds);
                long roundTripsBefore = db.roundTrips();
                long startNs = System.nanoTime();
                monitor.start("run");
                List<ScheduledFuture<?>> timers = new ArrayList<>();
                timers.add(sampler.scheduleAtFixedRate(monitor::sample, 0, opt.sampleInterval().toMillis(),
                    TimeUnit.MILLISECONDS));
                timers.add(sampler.scheduleAtFixedRate(monitor::statements, opt.statementsInterval().toMillis(),
                    opt.statementsInterval().toMillis(), TimeUnit.MILLISECONDS));

                Duration windowStart = opt.duration().multipliedBy(2).dividedBy(5);
                AtomicReference<@Nullable WalMark> windowMark = new AtomicReference<>();
                AtomicReference<@Nullable WalWindow> window = new AtomicReference<>();
                AtomicLong measuredExecuted = workers.executed;
                if (opt.duration().compareTo(WAL_WINDOW.multipliedBy(2)) >= 0 && opt.role() == Role.ALL) {
                    timers.add(sampler.schedule(() -> windowMark.set(WalMark.take(ds, measuredExecuted.get())),
                        windowStart.toMillis(), TimeUnit.MILLISECONDS));
                    // Decode the window as soon as it closes: on a long run its WAL is recycled soon after
                    timers.add(sampler.schedule(
                        () -> window.set(WalWindow.read(ds, windowMark.get(), measuredExecuted.get(), notes)),
                        windowStart.plus(WAL_WINDOW).toMillis(), TimeUnit.MILLISECONDS));
                } else if (opt.role() == Role.ALL) {
                    notes.add("No WAL record window: runs shorter than 2 minutes skip it.");
                }

                long pushed = 0;
                RampOutcome rampOutcome = null;
                if (ramp != null) {
                    rampOutcome = ramp(producer, opt, ramp, startEpoch, monitor, workers);
                    pushed = rampOutcome.pushed();
                } else if (opt.rate() > 0) {
                    pushed = produce(producer, opt, startEpoch, startEpoch + opt.duration().toNanos(), 0, MEASURED);
                }
                long stopNs = System.nanoTime();
                monitor.phase("drain");
                // A ramp ends past the knee, and a seeded run with live pushes may still hold most of its seed
                Duration drainLimit = opt.rate() <= 0 ? opt.duration()
                    : ramp != null ? Duration.ofMinutes(30)
                    : opt.seedReady() > 0 ? opt.drainTimeout().plus(opt.duration()) : opt.drainTimeout();
                awaitDrained(ds, drainLimit);
                double drainSeconds = (System.nanoTime() - stopNs) / 1e9;
                double seconds = (opt.rate() > 0 ? stopNs : System.nanoTime()) - startNs;
                seconds /= 1e9;
                if (opt.rate() == 0) {
                    pushed = opt.seedReady();
                }
                control.mark("done");

                for (ScheduledFuture<?> timer : timers) {
                    timer.cancel(false);
                }
                sampler.shutdown();
                if (!sampler.awaitTermination(30, TimeUnit.SECONDS)) {
                    notes.add("Sampler did not stop within 30 s.");
                }
                monitor.sample();
                // Stop every node before the final snapshot so their last commits are counted
                nodesClosed = true;
                closeNodes(producer, nodes);
                long roundTrips = db.roundTrips() - roundTripsBefore;
                // Closing the pool's idle connections ends their backends, which flushes their statistics
                if (ds instanceof HikariDataSource hikari && hikari.getHikariPoolMXBean() != null) {
                    hikari.getHikariPoolMXBean().softEvictConnections();
                }
                Thread.sleep(1_500);
                Snapshot after = Snapshot.take(ds);
                if (monitor.missed.get() > 0) {
                    notes.add(monitor.missed.get() + " sample(s) failed.");
                }
                if (opt.role() == Role.PRODUCER) {
                    notes.add("Producer role: latency, executions and SINGULAR overlaps come from the workers' bundles "
                        + "(run merge). Per-task figures here divide by tasks pushed.");
                }

                WalWindow walWindow = Optional.ofNullable(window.get()).orElse(WalWindow.EMPTY);
                Histogram latency = workers.latency.total();
                long executed = opt.role() == Role.ALL ? workers.executed.get() : pushed;
                Report report = new Report(
                    scenario,
                    opt.role().name().toLowerCase(Locale.ROOT),
                    opt.runId(),
                    serverVersion(ds),
                    settings(ds),
                    opt,
                    seedSeconds,
                    seedSeconds > 0 ? opt.seedReady() / seedSeconds : 0,
                    warmupSeconds,
                    seconds,
                    pushed,
                    executed,
                    workers.retried.get(),
                    workers.deadLettered.get(),
                    drainSeconds,
                    LatencyRecorder.ms(latency, 50),
                    LatencyRecorder.ms(latency, 95),
                    LatencyRecorder.ms(latency, 99),
                    LatencyRecorder.ms(latency, 99.9),
                    LatencyRecorder.maxMs(latency),
                    latency.getTotalCount() > 0 ? LatencyRecorder.encode(latency) : null,
                    monitor.maxReady.get(),
                    monitor.maxRunQueueBytes.get(),
                    workers.overlaps.get(),
                    after.transactions() - before.transactions(),
                    after.walBytes() - before.walBytes(),
                    after.walRecords() - before.walRecords(),
                    after.walFpi() - before.walFpi(),
                    roundTrips,
                    deleted(after, before, "task_outcome"),
                    tableDiff(before, after),
                    indexDiff(before, after, monitor.indexPeak),
                    functionDiff(before, after),
                    statements(ds, notes),
                    walWindow.tasks(),
                    walWindow.records(),
                    walWindow.relations(),
                    List.copyOf(notes),
                    monitor.samples(),
                    rampOutcome == null ? List.of() : rampOutcome.steps(),
                    rampOutcome == null ? null : rampOutcome.knee(),
                    rampOutcome == null ? null : rampOutcome.stop());
                if (cfg.dropAfter() && cfg.jdbcUrl() != null) {
                    VardeBenchmark.dropSchemas(ds);
                }
                return report;
            } finally {
                sampler.shutdownNow();
                if (!nodesClosed) {
                    closeNodes(producer, nodes);
                }
            }
        }
    }

    /** Runs a {@code --role=worker} JVM until the producer marks the run done. */
    static WorkerReport runWorker(VardeBenchmark.Config cfg, Options opt, Bundle bundle, String scenario) throws Exception {
        List<String> notes = Collections.synchronizedList(new ArrayList<>());
        try (VardeBenchmark.BenchDb db = VardeBenchmark.openDb(cfg)) {
            DataSource ds = db.raw();
            Control control = Control.await(ds, opt.runId(), Duration.ofHours(12));
            control.awaitEvent("ready", Duration.ofHours(12));
            bundle.fingerprint(Fingerprint.collect(ds, cfg.fingerprintExtras()));
            WorkerState workers = new WorkerState(opt);
            List<Varde> nodes = workers.startNodes(db.dataSource(), "bench-worker-" + opt.runId() + "-");
            long startNs = System.nanoTime();
            long roundTripsBefore = db.roundTrips();
            long lastExecuted = 0;
            try {
                while (!control.has("done")) {
                    Thread.sleep(opt.sampleInterval().toMillis());
                    Histogram h = workers.latency.interval();
                    long executed = workers.executed.get();
                    double seconds = opt.sampleInterval().toMillis() / 1000.0;
                    bundle.series(new Sample((System.nanoTime() - startNs) / 1e9, "worker", 0, 0, 0,
                        (executed - lastExecuted) / seconds, LatencyRecorder.ms(h, 50), LatencyRecorder.ms(h, 99),
                        LatencyRecorder.maxMs(h), 0, 0, 0, 0, 0, null, loadAverage(), Map.of(), 0, Map.of()));
                    lastExecuted = executed;
                }
            } finally {
                for (Varde node : nodes) {
                    node.close();
                }
            }
            if (opt.nodes() > 1 || nodes.size() > 1) {
                notes.add("SINGULAR overlaps are checked within this JVM only.");
            }
            Histogram latency = workers.latency.total();
            return new WorkerReport(scenario, "worker", opt.runId(), nodes.size(), (System.nanoTime() - startNs) / 1e9,
                workers.executed.get(), workers.retried.get(), workers.deadLettered.get(), workers.overlaps.get(), LatencyRecorder.ms(latency, 50),
                LatencyRecorder.ms(latency, 99), LatencyRecorder.maxMs(latency),
                latency.getTotalCount() > 0 ? LatencyRecorder.encode(latency) : null, db.roundTrips() - roundTripsBefore,
                List.copyOf(notes));
        }
    }

    /** The worker side's counters and nodes, shared by {@code all} and {@code worker}. */
    private static final class WorkerState {
        final Options opt;
        final LatencyRecorder latency = new LatencyRecorder();
        final AtomicLong executed = new AtomicLong();
        final AtomicLong retried = new AtomicLong();
        final AtomicLong deadLettered = new AtomicLong();
        final AtomicInteger overlaps = new AtomicInteger();
        final Set<String> activeKeys = ConcurrentHashMap.newKeySet();

        final long handlerNanos;

        WorkerState(Options opt) {
            this.opt = opt;
            this.handlerNanos = opt.handlerTime().toNanos();
        }

        List<Varde> startNodes(DataSource engineDs, String namePrefix) {
            long retryThreshold = Math.round(opt.retryShare() * 10_000);
            long deadLetterThreshold = retryThreshold + Math.round(opt.deadLetterShare() * 10_000);
            Retention retention = Retention.defaults().withSucceeded(Duration.ofDays(opt.keepSucceededDays()));
            List<Varde> nodes = new ArrayList<>();
            for (int n = 0; n < opt.nodes(); n++) {
                Varde node = Varde.builder(engineDs)
                    .nodeName(namePrefix + n)
                    .migrateSchema(false)
                    .listenNotifications(opt.listen())
                    .internalTopic(topic(FIFO,
                        TopicOptions.builder().concurrency(opt.concurrency()).batchSize(opt.batchSize())
                            .retention(retention).build(),
                        retryThreshold, deadLetterThreshold, null))
                    .internalTopic(topic(SINGULAR,
                        TopicOptions.builder().ordering(Ordering.SINGULAR).concurrency(opt.concurrency())
                            .batchSize(opt.batchSize()).retention(retention).build(),
                        retryThreshold, deadLetterThreshold, activeKeys))
                    .build();
                node.start();
                nodes.add(node);
            }
            return nodes;
        }

        /**
         * A task handler that sleeps {@code --handler-ms} per task, or with {@code --handler=batch} a batch handler
         * that sleeps it once per claimed batch and then decides each task the same way.
         */
        private InternalTopic<byte[]> topic(
            String name, TopicOptions options, long retryThreshold, long deadLetterThreshold, @Nullable Set<String> keys
        ) {
            if (!opt.batchHandler()) {
                return InternalTopic.of(name, BYTES, options, task -> {
                    List<Task<byte[]>> one = List.of(task);
                    hold(keys, one);
                    try {
                        return pause()
                            ? decide(task, retryThreshold, deadLetterThreshold)
                            : Decision.retryAfter(Duration.ofSeconds(1), new InterruptedException());
                    } finally {
                        release(keys, one);
                    }
                });
            }
            return InternalTopic.batch(name, BYTES, options, batch -> {
                hold(keys, batch);
                try {
                    Map<Long, Decision> decisions = HashMap.newHashMap(batch.size());
                    boolean ran = pause();
                    for (Task<byte[]> task : batch) {
                        decisions.put(task.id(), ran
                            ? decide(task, retryThreshold, deadLetterThreshold)
                            : Decision.retryAfter(Duration.ofSeconds(1), new InterruptedException()));
                    }
                    return decisions;
                } finally {
                    release(keys, batch);
                }
            });
        }

        /** Marks the SINGULAR keys running, counting one already running as an overlap. */
        private void hold(@Nullable Set<String> keys, List<Task<byte[]>> tasks) {
            if (keys != null) {
                for (Task<byte[]> task : tasks) {
                    if (!keys.add(task.identifier())) {
                        overlaps.incrementAndGet();
                    }
                }
            }
        }

        private static void release(@Nullable Set<String> keys, List<Task<byte[]>> tasks) {
            if (keys != null) {
                for (Task<byte[]> task : tasks) {
                    keys.remove(task.identifier());
                }
            }
        }

        /** Sleeps {@code --handler-ms}; false if interrupted. */
        private boolean pause() {
            if (handlerNanos > 0) {
                try {
                    Thread.sleep(Duration.ofNanos(handlerNanos));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return true;
        }

        /**
         * Tasks are bucketed by a hash of their id: below {@code retryThreshold} (of 10,000) the first attempt fails
         * and retries after a second; from there to {@code deadLetterThreshold} the first two attempts fail and the
         * third goes to dead letters. Either way the task counts as executed once, when it is finished.
         */
        private Decision decide(Task<byte[]> task, long retryThreshold, long deadLetterThreshold) {
            byte[] payload = task.payload();
            byte kind = payload != null && payload.length >= PAYLOAD_HEADER ? payload[8] : WARMUP;
            long bucket = Math.floorMod(task.id() * 0x9E3779B97F4A7C15L, 10_000L);
            if (task.failures() == 0 && payload != null && kind != WARMUP) {
                if (kind == MEASURED) {
                    latency.recordSince(ByteBuffer.wrap(payload).getLong());
                }
                if (bucket < deadLetterThreshold) {
                    retried.incrementAndGet();
                    return Decision.retryAfter(Duration.ofSeconds(1), new IllegalStateException("varde-bench retry"));
                }
            } else if (kind != WARMUP && bucket >= retryThreshold && bucket < deadLetterThreshold) {
                if (task.failures() < 2) {
                    retried.incrementAndGet();
                    return Decision.retryAfter(Duration.ofSeconds(1), new IllegalStateException("varde-bench retry"));
                }
                deadLettered.incrementAndGet();
                executed.incrementAndGet();
                return Decision.deadLetter(new IllegalStateException("varde-bench dead letter"));
            }
            if (kind != WARMUP) {
                executed.incrementAndGet();
            }
            return Decision.success();
        }
    }

    private static void closeNodes(Varde producer, List<Varde> nodes) {
        producer.close();
        for (Varde node : nodes) {
            node.close();
        }
    }

    record RampOutcome(long pushed, List<Step> steps, @Nullable Integer knee, String stop) {}

    /** Runs {@link Ramp} steps from {@code startEpoch}; each step's intended push times follow on from the last. */
    private static RampOutcome ramp(
        Varde producer, Options opt, Ramp ramp, long startEpoch, Monitor monitor, WorkerState workers
    ) throws InterruptedException {
        List<Step> steps = new ArrayList<>();
        long endAll = startEpoch + opt.duration().toNanos();
        long stepStart = startEpoch;
        int rate = opt.rate();
        long pushed = 0;
        int growing = 0;
        long lastReady = -1;
        Integer knee = null;
        String stop;
        monitor.takeWindow();
        while (true) {
            long stepEnd = Math.min(stepStart + ramp.every().toNanos(), endAll);
            long executedBefore = workers.executed.get();
            long t0 = System.nanoTime();
            long n = produce(producer, opt.withRate(rate), stepStart, stepEnd, pushed, MEASURED);
            pushed += n;
            monitor.sample();
            Histogram window = monitor.takeWindow();
            double seconds = (System.nanoTime() - t0) / 1e9;
            long ready = monitor.lastReady();
            long target = (long) ((stepEnd - stepStart) / 1e9 * rate);
            double p99 = LatencyRecorder.ms(window, 99);
            boolean producerBehind = n < target * 0.95;
            boolean healthy = p99 <= ramp.maxP99Ms() && ready <= 2L * rate && !producerBehind;
            growing = lastReady >= 0 && ready > lastReady + rate ? growing + 1 : 0;
            Step step = new Step(rate, seconds, target, n, (workers.executed.get() - executedBefore) / seconds,
                LatencyRecorder.ms(window, 50), p99, LatencyRecorder.maxMs(window), ready, healthy);
            steps.add(step);
            System.out.printf(Locale.ROOT, "  step %,6d/s: pushed %,d of %,d, completed %,.0f/s, p50 %.1f ms, p99 %.1f ms, "
                + "ready %,d%s%n", rate, n, target, step.completedPerSec(), step.p50Ms(), p99, ready,
                healthy ? "" : "  (over the limit)");
            if (healthy) {
                knee = rate;
            }
            lastReady = ready;
            if (p99 > ramp.maxP99Ms()) {
                stop = String.format(Locale.ROOT, "p99 %.0f ms over %.0f ms at %d/s", p99, ramp.maxP99Ms(), rate);
                break;
            }
            if (growing >= 3) {
                stop = "ready backlog grew for 3 steps in a row at " + rate + "/s";
                break;
            }
            if (producerBehind) {
                stop = "the producer could not push " + rate + "/s (" + n + " of " + target + "): the harness is the limit";
                break;
            }
            if (stepEnd >= endAll) {
                stop = "reached --duration at " + rate + "/s";
                break;
            }
            stepStart = stepEnd;
            rate += ramp.step();
        }
        return new RampOutcome(pushed, List.copyOf(steps), knee, stop);
    }

    /**
     * Pushes at {@code opt.rate()} from {@code startEpoch} until {@code endEpoch}. Task {@code k} is due at
     * {@code startEpoch + k / rate} and carries that time, whenever it actually goes out.
     *
     * @return tasks pushed
     */
    static long produce(Varde producer, Options opt, long startEpoch, long endEpoch, long firstSeq, byte kind)
        throws InterruptedException {
        Random random = new Random(7);
        byte[] filler = new byte[opt.payloadBytes()];
        random.nextBytes(filler);
        int singularPerHundred = (int) Math.round(opt.singularShare() * 100);
        double nanosPerTask = 1e9 / opt.rate();
        long pushed = 0;
        long now;
        while ((now = LatencyRecorder.epochNanos()) < endEpoch) {
            long due = (long) ((now - startEpoch) / nanosPerTask);
            int n = (int) Math.min(due - pushed, 5_000);
            if (n <= 0) {
                Thread.sleep(1);
                continue;
            }
            List<TaskDraft<byte[]>> fifoBatch = new ArrayList<>(n);
            List<TaskDraft<byte[]>> singularBatch = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                long k = pushed + i;
                long seq = firstSeq + k;
                byte[] payload = payload(filler, startEpoch + (long) (k * nanosPerTask), kind);
                if (Math.floorMod(seq, 100) < singularPerHundred) {
                    singularBatch.add(TaskDraft.ofInternal(SINGULAR, BYTES, "s-" + Math.floorMod(seq, opt.singularKeys()), payload));
                } else {
                    fifoBatch.add(TaskDraft.ofInternal(FIFO, BYTES, "f-" + seq, payload));
                }
            }
            if (!fifoBatch.isEmpty()) {
                producer.pushAll(fifoBatch);
            }
            if (!singularBatch.isEmpty()) {
                producer.pushAll(singularBatch);
            }
            pushed += n;
        }
        return pushed;
    }

    static byte[] payload(byte[] filler, long intendedEpochNanos, byte kind) {
        byte[] payload = filler.clone();
        ByteBuffer.wrap(payload).putLong(intendedEpochNanos).put(kind);
        return payload;
    }

    /** Pushes {@code opt.seedReady()} FIFO tasks from 8 threads in batches of 1,000, with no worker running. */
    private static void seed(Varde producer, Options opt, List<String> notes) throws Exception {
        byte[] filler = new byte[opt.payloadBytes()];
        new Random(11).nextBytes(filler);
        byte[] payload = payload(filler, 0, SEEDED);
        int threads = 8;
        AtomicLong next = new AtomicLong();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    long from;
                    while ((from = next.getAndAdd(1_000)) < opt.seedReady()) {
                        long to = Math.min(opt.seedReady(), from + 1_000);
                        List<TaskDraft<byte[]>> batch = new ArrayList<>((int) (to - from));
                        for (long i = from; i < to; i++) {
                            batch.add(TaskDraft.ofInternal(FIFO, BYTES, "seed-" + i, payload));
                        }
                        producer.pushAll(batch);
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }
        notes.add(String.format(Locale.ROOT, "Seeded %,d ready FIFO tasks before the run.", opt.seedReady()));
    }

    private static void awaitDrained(DataSource ds, Duration limit) throws Exception {
        long deadline = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < deadline) {
            if (queueSize(ds) == 0) {
                return;
            }
            Thread.sleep(200);
        }
        throw new IllegalStateException("Queue did not drain within " + limit);
    }

    private static long queueSize(DataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("/*bench*/ SELECT EXISTS (SELECT 1 FROM varde.run_queue)")) {
            rs.next();
            return rs.getBoolean(1) ? 1 : 0;
        }
    }

    /**
     * The load average per CPU of the host. The load average counts every CPU of the host, so it is divided by those
     * ({@code /sys/devices/system/cpu/online} on Linux), not by the CPUs a container's quota gives this JVM.
     */
    static double loadAverage() {
        double load = java.lang.management.ManagementFactory.getOperatingSystemMXBean().getSystemLoadAverage();
        return load < 0 ? -1 : load / hostCpus();
    }

    private static final int HOST_CPUS = readHostCpus();

    static int hostCpus() {
        return HOST_CPUS;
    }

    private static int readHostCpus() {
        try {
            String online = java.nio.file.Files.readString(java.nio.file.Path.of("/sys/devices/system/cpu/online"));
            return Math.max(1, countCpus(online));
        } catch (java.io.IOException | RuntimeException e) {
            return Runtime.getRuntime().availableProcessors();
        }
    }

    /** Counts the CPUs in a kernel CPU list such as {@code 0-3,6,8-9}. */
    static int countCpus(String list) {
        int n = 0;
        for (String part : list.trim().split(",", -1)) {
            int dash = part.indexOf('-');
            n += dash < 0 ? 1 : Integer.parseInt(part.substring(dash + 1)) - Integer.parseInt(part.substring(0, dash)) + 1;
        }
        return n;
    }

    // -------------------------------------------------------------------------------------------------
    // Coordination between JVMs
    // -------------------------------------------------------------------------------------------------

    /** Rows in {@code varde_bench.control}: one per run and event ({@code ready}, {@code done}). */
    static final class Control {
        private final DataSource ds;
        private final String runId;

        private Control(DataSource ds, String runId) {
            this.ds = ds;
            this.runId = runId;
        }

        static Control create(DataSource ds, String runId) throws SQLException {
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                st.execute("/*bench*/ CREATE SCHEMA IF NOT EXISTS varde_bench");
                st.execute("""
                    /*bench*/ CREATE TABLE IF NOT EXISTS varde_bench.control (
                        run_id text NOT NULL,
                        event  text NOT NULL,
                        at     timestamptz NOT NULL DEFAULT clock_timestamp(),
                        PRIMARY KEY (run_id, event)
                    )
                    """);
            }
            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement("/*bench*/ DELETE FROM varde_bench.control WHERE run_id = ?")) {
                ps.setString(1, runId);
                ps.executeUpdate();
            }
            return new Control(ds, runId);
        }

        /** Waits for a producer to create the control table, then returns a handle on it. */
        static Control await(DataSource ds, String runId, Duration limit) throws Exception {
            long deadline = System.nanoTime() + limit.toNanos();
            while (System.nanoTime() < deadline) {
                try (Connection conn = ds.getConnection();
                     Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery("/*bench*/ SELECT to_regclass('varde_bench.control') IS NOT NULL")) {
                    rs.next();
                    if (rs.getBoolean(1)) {
                        return new Control(ds, runId);
                    }
                }
                Thread.sleep(1_000);
            }
            throw new IllegalStateException("No producer created varde_bench.control within " + limit);
        }

        void mark(String event) throws SQLException {
            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement(
                     "/*bench*/ INSERT INTO varde_bench.control (run_id, event) VALUES (?, ?) ON CONFLICT DO NOTHING")) {
                ps.setString(1, runId);
                ps.setString(2, event);
                ps.executeUpdate();
            }
        }

        boolean has(String event) throws SQLException {
            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement(
                     "/*bench*/ SELECT EXISTS (SELECT 1 FROM varde_bench.control WHERE run_id = ? AND event = ?)")) {
                ps.setString(1, runId);
                ps.setString(2, event);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getBoolean(1);
                }
            }
        }

        void awaitEvent(String event, Duration limit) throws Exception {
            long deadline = System.nanoTime() + limit.toNanos();
            while (!has(event)) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("Run " + runId + " was not marked " + event + " within " + limit);
                }
                Thread.sleep(500);
            }
        }
    }

    // -------------------------------------------------------------------------------------------------
    // Time series
    // -------------------------------------------------------------------------------------------------

    /** Samples the queue and server every {@code --sample-interval} and the top statements less often. */
    private static final class Monitor {
        private final DataSource ds;
        private final Bundle bundle;
        private final LatencyRecorder latency;
        private final List<String> notes;
        private final @Nullable LongSupplier executed;
        private final List<Sample> samples = Collections.synchronizedList(new ArrayList<>());
        final Map<String, Long> indexPeak = new ConcurrentHashMap<>();
        final AtomicLong maxReady = new AtomicLong();
        final AtomicLong maxRunQueueBytes = new AtomicLong();
        final AtomicInteger missed = new AtomicInteger();
        private volatile String phase = "run";
        private final long originNs = System.nanoTime();
        private final long walOrigin;
        private final @Nullable Long checkpointOrigin;
        private long lastCompleted = -1;
        private long lastSampleNs;
        private long lastReady;
        private final Map<String, Long> lastIndexReads = new java.util.HashMap<>();
        private final Histogram window = new Histogram(3);
        private final Map<Long, long[]> lastStatements = new HashMap<>();
        private final Map<Long, Double> lastStatementMs = new HashMap<>();

        /**
         * @param executed the local workers' execution count, or null when they run elsewhere: then completions are
         *     counted from {@code task_outcome} inserts, which miss successes unless succeeded outcomes are kept
         */
        Monitor(DataSource ds, Bundle bundle, LatencyRecorder latency, List<String> notes,
                @Nullable LongSupplier executed) throws SQLException {
            this.ds = ds;
            this.executed = executed;
            this.bundle = bundle;
            this.latency = latency;
            this.notes = notes;
            this.walOrigin = walPosition(ds);
            this.checkpointOrigin = checkpoints(ds);
        }

        void phase(String phase) {
            this.phase = phase;
        }

        void start(String phase) {
            this.phase = phase;
        }

        List<Sample> samples() {
            synchronized (samples) {
                return List.copyOf(samples);
            }
        }

        /** Latency recorded by the samples since the previous call (call {@link #sample()} first to include now). */
        synchronized Histogram takeWindow() {
            Histogram copy = window.copy();
            window.reset();
            return copy;
        }

        /** The ready backlog at the latest sample. */
        synchronized long lastReady() {
            return lastReady;
        }

        synchronized void sample() {
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                long ready;
                long active;
                long scheduled;
                long bytes;
                long dead;
                try (ResultSet rs = st.executeQuery("""
                    /*bench*/ SELECT count(*) FILTER (WHERE state = 0), count(*) FILTER (WHERE state = 1),
                           count(*) FILTER (WHERE state = 2), pg_total_relation_size('varde.run_queue'),
                           (SELECT n_dead_tup FROM pg_stat_user_tables WHERE relid = 'varde.run_queue'::regclass)
                    FROM varde.run_queue
                    """)) {
                    rs.next();
                    ready = rs.getLong(1);
                    active = rs.getLong(2);
                    scheduled = rs.getLong(3);
                    bytes = rs.getLong(4);
                    dead = rs.getLong(5);
                }
                long indexBytes = 0;
                // Index entries each run_queue index returned since the last sample: claims that walk dead
                // entries at the head of a queue index show up here long before they show up as latency
                Map<String, Long> indexReads = new java.util.TreeMap<>();
                try (ResultSet rs = st.executeQuery(
                    "/*bench*/ SELECT indexrelname::text, pg_relation_size(indexrelid), idx_tup_read "
                        + "FROM pg_stat_user_indexes WHERE schemaname = 'varde' AND relname = 'run_queue'")) {
                    while (rs.next()) {
                        String index = rs.getString(1);
                        indexPeak.merge(index, rs.getLong(2), Math::max);
                        indexBytes += rs.getLong(2);
                        Long previous = lastIndexReads.put(index, rs.getLong(3));
                        long delta = previous == null ? 0 : rs.getLong(3) - previous;
                        if (delta > 0) {
                            indexReads.put(index.replace("run_queue_", ""), delta);
                        }
                    }
                }
                long completed;
                long autovacuums;
                try (ResultSet rs = st.executeQuery("""
                    /*bench*/ SELECT COALESCE(sum(n_tup_ins) FILTER (WHERE COALESCE(p.relname, c.relname) = 'task_outcome'), 0),
                           COALESCE(sum(s.autovacuum_count), 0)
                    FROM pg_stat_user_tables s
                    JOIN pg_class c ON c.oid = s.relid
                    LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
                    LEFT JOIN pg_class p ON p.oid = i.inhparent
                    WHERE s.schemaname = 'varde'
                    """)) {
                    rs.next();
                    LongSupplier local = executed;
                    completed = local != null ? local.getAsLong() : rs.getLong(1);
                    autovacuums = rs.getLong(2);
                }
                // What the database's active sessions wait on right now: "running" when on CPU, and autovacuum
                // workers apart. A stall shows up as a pile-up on one lock or I/O event.
                Map<String, Integer> waits = new java.util.TreeMap<>();
                double oldestXact = 0;
                try (ResultSet rs = st.executeQuery("""
                    /*bench*/ SELECT CASE WHEN backend_type = 'autovacuum worker' THEN 'autovacuum/' ELSE '' END
                               || COALESCE(wait_event_type || ':' || wait_event, 'running'),
                           count(*)::int, COALESCE(max(EXTRACT(EPOCH FROM now() - xact_start)), 0)
                    FROM pg_stat_activity
                    WHERE datname = current_database() AND pid <> pg_backend_pid()
                      AND (state = 'active' OR backend_type = 'autovacuum worker'
                           OR state = 'idle in transaction')
                    GROUP BY 1
                    """)) {
                    while (rs.next()) {
                        waits.put(rs.getString(1), rs.getInt(2));
                        oldestXact = Math.max(oldestXact, rs.getDouble(3));
                    }
                }
                long now = System.nanoTime();
                double rate = lastCompleted < 0 || now == lastSampleNs ? 0
                    : (completed - lastCompleted) / ((now - lastSampleNs) / 1e9);
                lastCompleted = completed;
                lastSampleNs = now;
                Histogram h = latency.interval();
                window.add(h);
                lastReady = ready;
                Long cp = checkpoints(ds);
                Long cpOrigin = checkpointOrigin;
                Sample s = new Sample((now - originNs) / 1e9, phase, ready, active, scheduled, rate,
                    LatencyRecorder.ms(h, 50), LatencyRecorder.ms(h, 99), LatencyRecorder.maxMs(h), bytes, indexBytes, dead,
                    autovacuums, walPosition(ds) - walOrigin, cp == null || cpOrigin == null ? null : cp - cpOrigin,
                    loadAverage(), Collections.unmodifiableMap(waits), oldestXact,
                    Collections.unmodifiableMap(indexReads));
                samples.add(s);
                bundle.series(s);
                maxReady.accumulateAndGet(ready, Math::max);
                maxRunQueueBytes.accumulateAndGet(bytes, Math::max);
            } catch (SQLException e) {
                missed.incrementAndGet();
            }
        }

        /** Writes the 20 statements with the most execution time since the previous snapshot. */
        synchronized void statements() {
            if (!statementsAvailable(ds)) {
                return;
            }
            List<StatementDelta> deltas = new ArrayList<>();
            try (Connection conn = ds.getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("""
                     /*bench*/ SELECT queryid, left(regexp_replace(query, '\\s+', ' ', 'g'), 300), calls, rows,
                            total_exec_time, shared_blks_hit + shared_blks_read
                     FROM pg_stat_statements
                     WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                       AND query NOT LIKE '/*bench*/%'
                     """)) {
                while (rs.next()) {
                    long id = rs.getLong(1);
                    long calls = rs.getLong(3);
                    long rows = rs.getLong(4);
                    double ms = rs.getDouble(5);
                    long buffers = rs.getLong(6);
                    long[] prev = lastStatements.getOrDefault(id, new long[3]);
                    double prevMs = lastStatementMs.getOrDefault(id, 0.0);
                    long dCalls = calls - prev[0];
                    if (dCalls > 0) {
                        deltas.add(new StatementDelta(rs.getString(2), dCalls, rows - prev[1], ms - prevMs,
                            (ms - prevMs) / dCalls, buffers - prev[2]));
                    }
                    lastStatements.put(id, new long[] {calls, rows, buffers});
                    lastStatementMs.put(id, ms);
                }
            } catch (SQLException e) {
                notes.add("Statement snapshot failed: " + e.getMessage());
                return;
            }
            deltas.sort(Comparator.comparingDouble(StatementDelta::totalMs).reversed());
            bundle.statements(new StatementsSnapshot((System.nanoTime() - originNs) / 1e9,
                List.copyOf(deltas.subList(0, Math.min(20, deltas.size())))));
        }

        private static long walPosition(DataSource ds) throws SQLException {
            try (Connection conn = ds.getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                     "/*bench*/ SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint")) {
                rs.next();
                return rs.getLong(1);
            }
        }

        private static @Nullable Long checkpoints(DataSource ds) {
            try (Connection conn = ds.getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                     "/*bench*/ SELECT num_timed + num_requested FROM pg_stat_checkpointer")) {
                rs.next();
                return rs.getLong(1);
            } catch (SQLException e) {
                return null;
            }
        }
    }

    // -------------------------------------------------------------------------------------------------
    // Statistics
    // -------------------------------------------------------------------------------------------------

    private static void prepareStatistics(DataSource ds, boolean embedded, List<String> notes) {
        // Only when the server doesn't track them already: setting it per database needs a superuser
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("/*bench*/ DO $$ BEGIN IF current_setting('track_functions') = 'none' THEN "
                + "EXECUTE format('ALTER DATABASE %I SET track_functions = ''pl''', current_database()); END IF; END $$");
        } catch (SQLException e) {
            notes.add("Function statistics unavailable (track_functions): " + e.getMessage());
        }
        tryExecute(ds, "/*bench*/ CREATE EXTENSION IF NOT EXISTS pg_walinspect", "pg_walinspect unavailable", notes);
        if (embedded) {
            // Keep the WAL window readable across checkpoints (our own throwaway server only)
            tryExecute(ds, "/*bench*/ ALTER SYSTEM SET wal_keep_size = '1GB'", "wal_keep_size not set", notes);
            tryExecute(ds, "/*bench*/ SELECT pg_reload_conf()", "reload failed", notes);
            notes.add("Embedded Postgres runs with fsync, synchronous_commit and full_page_writes off, so WAL "
                + "bytes have no full-page images; use --jdbc-url for production-like WAL numbers.");
        }
        if (statementsPreloaded(ds)) {
            tryExecute(ds, "/*bench*/ CREATE EXTENSION IF NOT EXISTS pg_stat_statements", "pg_stat_statements unavailable",
                notes);
        } else {
            notes.add("pg_stat_statements is not in shared_preload_libraries; statement counts skipped.");
        }
        // New connections pick up the database-level track_functions setting
        if (ds instanceof HikariDataSource hikari && hikari.getHikariPoolMXBean() != null) {
            hikari.getHikariPoolMXBean().softEvictConnections();
        }
    }

    private static boolean statementsPreloaded(DataSource ds) {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "/*bench*/ SELECT current_setting('shared_preload_libraries') LIKE '%pg_stat_statements%'")) {
            rs.next();
            return rs.getBoolean(1);
        } catch (SQLException e) {
            return false;
        }
    }

    private static boolean statementsAvailable(DataSource ds) {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "/*bench*/ SELECT current_setting('shared_preload_libraries') LIKE '%pg_stat_statements%' "
                     + "AND EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')")) {
            rs.next();
            return rs.getBoolean(1);
        } catch (SQLException e) {
            return false;
        }
    }

    private static void resetStatements(DataSource ds) {
        if (statementsAvailable(ds)) {
            tryExecute(ds, "/*bench*/ SELECT pg_stat_statements_reset()", "pg_stat_statements_reset failed", new ArrayList<>());
        }
    }

    private static void tryExecute(DataSource ds, String sql, String failure, List<String> notes) {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        } catch (SQLException e) {
            notes.add(failure + ": " + e.getMessage());
        }
    }

    private record TableRow(long ins, long upd, long hot, long del, long dead, long autovacuum, long autoanalyze) {}

    private record IndexRow(long scans, long tuplesRead, long bytes) {}

    private record FunctionRow(long calls, double totalMs) {}

    private record Snapshot(
        long transactions,
        long walBytes,
        long walRecords,
        long walFpi,
        Map<String, TableRow> tables,
        Map<String, IndexRow> indexes,
        Map<String, FunctionRow> functions
    ) {
        static Snapshot take(DataSource ds) throws SQLException {
            try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                long xacts;
                try (ResultSet rs = st.executeQuery(
                    "/*bench*/ SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = current_database()")) {
                    rs.next();
                    xacts = rs.getLong(1);
                }
                long walBytes;
                long walRecords;
                long walFpi;
                try (ResultSet rs = st.executeQuery("/*bench*/ SELECT wal_bytes::bigint, wal_records, wal_fpi FROM pg_stat_wal")) {
                    rs.next();
                    walBytes = rs.getLong(1);
                    walRecords = rs.getLong(2);
                    walFpi = rs.getLong(3);
                }
                Map<String, TableRow> tables = new LinkedHashMap<>();
                try (ResultSet rs = st.executeQuery("""
                    /*bench*/ SELECT COALESCE(p.relname, c.relname)::text, sum(s.n_tup_ins), sum(s.n_tup_upd),
                           sum(s.n_tup_hot_upd), sum(s.n_tup_del), sum(s.n_dead_tup), sum(s.autovacuum_count),
                           sum(s.autoanalyze_count)
                    FROM pg_stat_user_tables s
                    JOIN pg_class c ON c.oid = s.relid
                    LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
                    LEFT JOIN pg_class p ON p.oid = i.inhparent
                    WHERE s.schemaname = 'varde'
                    GROUP BY 1 ORDER BY 1
                    """)) {
                    while (rs.next()) {
                        tables.put(rs.getString(1), new TableRow(rs.getLong(2), rs.getLong(3), rs.getLong(4),
                            rs.getLong(5), rs.getLong(6), rs.getLong(7), rs.getLong(8)));
                    }
                }
                Map<String, IndexRow> indexes = new LinkedHashMap<>();
                try (ResultSet rs = st.executeQuery("""
                    /*bench*/ SELECT indexrelname::text, idx_scan, idx_tup_read, pg_relation_size(indexrelid)
                    FROM pg_stat_user_indexes
                    WHERE schemaname = 'varde' AND relname = 'run_queue'
                    ORDER BY 1
                    """)) {
                    while (rs.next()) {
                        indexes.put(rs.getString(1), new IndexRow(rs.getLong(2), rs.getLong(3), rs.getLong(4)));
                    }
                }
                Map<String, FunctionRow> functions = new LinkedHashMap<>();
                try (ResultSet rs = st.executeQuery(
                    "/*bench*/ SELECT funcname::text, sum(calls), sum(total_time) FROM pg_stat_user_functions "
                        + "WHERE schemaname = 'varde' GROUP BY 1 ORDER BY 1")) {
                    while (rs.next()) {
                        functions.put(rs.getString(1), new FunctionRow(rs.getLong(2), rs.getDouble(3)));
                    }
                }
                return new Snapshot(xacts, walBytes, walRecords, walFpi, tables, indexes, functions);
            }
        }
    }

    private record WalMark(String lsn, long executed) {
        static @Nullable WalMark take(DataSource ds, long executed) {
            try (Connection conn = ds.getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("/*bench*/ SELECT pg_current_wal_insert_lsn()::text")) {
                rs.next();
                return new WalMark(rs.getString(1), executed);
            } catch (SQLException e) {
                return null;
            }
        }
    }

    private record WalWindow(long tasks, List<WalRecordStat> records, List<WalRelationStat> relations) {
        static final WalWindow EMPTY = new WalWindow(0, List.of(), List.of());

        static @Nullable WalWindow read(DataSource ds, @Nullable WalMark from, long executedNow, List<String> notes) {
            WalMark to = WalMark.take(ds, executedNow);
            if (from == null || to == null) {
                notes.add("WAL record window skipped: could not read the WAL position.");
                return null;
            }
            return new WalWindow(to.executed() - from.executed(), walStats(ds, from.lsn(), to.lsn(), notes),
                walByRelation(ds, from.lsn(), to.lsn(), notes));
        }
    }

    /**
     * Splits {@code [from, to)} into {@link #WAL_CHUNK_BYTES} pieces, so each pg_walinspect query decodes a short
     * range. One query over a whole window at 1,800 tasks/s ran for 24 s, and a snapshot held that long keeps
     * vacuum from removing the dead rows the run is measuring. A record is counted in the chunk it starts in.
     */
    static List<String[]> walChunks(String from, String to) {
        long start = lsn(from);
        long end = lsn(to);
        List<String[]> out = new ArrayList<>();
        for (long a = start; a < end; a += WAL_CHUNK_BYTES) {
            out.add(new String[] {lsnText(a), lsnText(Math.min(end, a + WAL_CHUNK_BYTES))});
        }
        return out;
    }

    static long lsn(String text) {
        int slash = text.indexOf('/');
        return (Long.parseLong(text.substring(0, slash), 16) << 32) | Long.parseLong(text.substring(slash + 1), 16);
    }

    static String lsnText(long lsn) {
        return Long.toHexString(lsn >>> 32).toUpperCase(Locale.ROOT) + "/" + Long.toHexString(lsn & 0xFFFF_FFFFL).toUpperCase(Locale.ROOT);
    }

    private static List<WalRecordStat> walStats(DataSource ds, String from, String to, List<String> notes) {
        Map<String, long[]> byType = new HashMap<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 /*bench*/ SELECT "resource_manager/record_type", count, combined_size
                 FROM pg_get_wal_stats(?::pg_lsn, ?::pg_lsn, true)
                 WHERE count > 0
                 """)) {
            for (String[] chunk : walChunks(from, to)) {
                ps.setString(1, chunk[0]);
                ps.setString(2, chunk[1]);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        long[] sums = byType.computeIfAbsent(rs.getString(1), k -> new long[2]);
                        sums[0] += rs.getLong(2);
                        sums[1] += rs.getLong(3);
                    }
                }
            }
        } catch (SQLException e) {
            notes.add("WAL record window unavailable (pg_walinspect, or WAL recycled; raise wal_keep_size): "
                + e.getMessage());
            return List.of();
        }
        List<WalRecordStat> out = new ArrayList<>();
        byType.forEach((type, sums) -> out.add(new WalRecordStat(type, sums[0], sums[1])));
        out.sort(Comparator.comparingLong(WalRecordStat::count).reversed().thenComparing(WalRecordStat::recordType));
        return out;
    }

    private static List<WalRelationStat> walByRelation(DataSource ds, String from, String to, List<String> notes) {
        Map<List<String>, Long> byRelation = new HashMap<>();
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 /*bench*/ SELECT COALESCE(p.relname, c.relname)::text, b.resource_manager || '/' || b.record_type, count(*)
                 FROM pg_get_wal_block_info(?::pg_lsn, ?::pg_lsn, false) b
                 JOIN pg_class c ON c.relfilenode = b.relfilenode
                 JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'varde'
                 LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
                 LEFT JOIN pg_class p ON p.oid = i.inhparent
                 WHERE b.reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())
                 GROUP BY 1, 2
                 """)) {
            for (String[] chunk : walChunks(from, to)) {
                ps.setString(1, chunk[0]);
                ps.setString(2, chunk[1]);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        byRelation.merge(List.of(rs.getString(1), rs.getString(2)), rs.getLong(3), Long::sum);
                    }
                }
            }
        } catch (SQLException e) {
            notes.add("WAL per-relation window unavailable: " + e.getMessage());
            return List.of();
        }
        List<WalRelationStat> out = new ArrayList<>();
        byRelation.forEach((key, count) -> out.add(new WalRelationStat(key.get(0), key.get(1), count)));
        out.sort(Comparator.comparingLong(WalRelationStat::count).reversed()
            .thenComparing(WalRelationStat::relation).thenComparing(WalRelationStat::recordType));
        return out;
    }

    private static List<StatementStat> statements(DataSource ds, List<String> notes) {
        if (!statementsAvailable(ds)) {
            return List.of();
        }
        List<StatementStat> out = new ArrayList<>();
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("""
                 /*bench*/ SELECT regexp_replace(query, '\\s+', ' ', 'g'), calls, rows, mean_exec_time
                 FROM pg_stat_statements
                 WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                   AND query NOT LIKE '/*bench*/%'
                 ORDER BY calls DESC
                 LIMIT 15
                 """)) {
            while (rs.next()) {
                out.add(new StatementStat(rs.getString(1), rs.getLong(2), rs.getLong(3), rs.getDouble(4)));
            }
        } catch (SQLException e) {
            notes.add("pg_stat_statements read failed: " + e.getMessage());
        }
        return out;
    }

    private static List<TableStat> tableDiff(Snapshot before, Snapshot after) {
        List<TableStat> out = new ArrayList<>();
        after.tables().forEach((table, a) -> {
            TableRow b = Optional.ofNullable(before.tables().get(table)).orElse(new TableRow(0, 0, 0, 0, 0, 0, 0));
            out.add(new TableStat(table, a.ins() - b.ins(), a.upd() - b.upd(), a.hot() - b.hot(), a.del() - b.del(),
                a.dead(), a.autovacuum() - b.autovacuum(), a.autoanalyze() - b.autoanalyze()));
        });
        return out;
    }

    private static long deleted(Snapshot after, Snapshot before, String table) {
        TableRow a = after.tables().get(table);
        TableRow b = before.tables().get(table);
        return (a != null ? a.del() : 0) - (b != null ? b.del() : 0);
    }

    private static List<IndexStat> indexDiff(Snapshot before, Snapshot after, Map<String, Long> peak) {
        List<IndexStat> out = new ArrayList<>();
        after.indexes().forEach((index, a) -> {
            IndexRow b = Optional.ofNullable(before.indexes().get(index)).orElse(new IndexRow(0, 0, 0));
            out.add(new IndexStat(index, a.scans() - b.scans(), a.tuplesRead() - b.tuplesRead(), a.bytes(),
                Math.max(a.bytes(), peak.getOrDefault(index, 0L))));
        });
        out.sort(Comparator.comparingLong(IndexStat::scans).reversed());
        return out;
    }

    private static List<FunctionStat> functionDiff(Snapshot before, Snapshot after) {
        List<FunctionStat> out = new ArrayList<>();
        after.functions().forEach((fn, a) -> {
            FunctionRow b = Optional.ofNullable(before.functions().get(fn)).orElse(new FunctionRow(0, 0));
            if (a.calls() - b.calls() > 0) {
                out.add(new FunctionStat(fn, a.calls() - b.calls(), a.totalMs() - b.totalMs()));
            }
        });
        out.sort(Comparator.comparingLong(FunctionStat::calls).reversed());
        return out;
    }

    private static String serverVersion(DataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("/*bench*/ SELECT current_setting('server_version')")) {
            rs.next();
            return "PostgreSQL " + rs.getString(1);
        }
    }

    private static Map<String, String> settings(DataSource ds) throws SQLException {
        Map<String, String> out = new LinkedHashMap<>();
        try (Connection conn = ds.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("""
                 /*bench*/ SELECT name, setting || COALESCE(unit, '') FROM pg_settings
                 WHERE name IN ('fsync', 'synchronous_commit', 'full_page_writes', 'shared_buffers', 'max_wal_size',
                                'autovacuum', 'autovacuum_naptime', 'track_functions')
                 ORDER BY name
                 """)) {
            while (rs.next()) {
                out.put(rs.getString(1), rs.getString(2));
            }
        }
        return out;
    }

    // -------------------------------------------------------------------------------------------------
    // Output
    // -------------------------------------------------------------------------------------------------

    static void print(Report r) {
        System.out.println();
        System.out.printf(Locale.ROOT, "%s run (%s, role %s): %s, %d tasks/s target for %s, %d worker node(s)%n",
            r.scenario(), r.runId(), r.role(), r.server(), r.options().rate(), r.options().duration(), r.options().nodes());
        System.out.println("Settings: " + r.settings());
        if (r.seedSeconds() > 0) {
            System.out.printf(Locale.ROOT, "Seeded %,d tasks in %.1f s (%.0f/s)%n", r.options().seedReady(), r.seedSeconds(),
                r.seedPerSec());
        }
        if (r.warmupSeconds() > 0) {
            System.out.printf(Locale.ROOT, "Warmed up for %.1f s (not measured)%n", r.warmupSeconds());
        }
        System.out.printf(Locale.ROOT,
            "Pushed %,d, executed %,d (%.0f/s), retried %,d, dead-lettered %,d, drained %.1f s after the producer stopped%n",
            r.pushed(), r.executed(), r.executed() / Math.max(0.001, r.seconds()), r.retried(), r.deadLettered(),
            r.drainSecondsAfterStop());
        System.out.printf(Locale.ROOT,
            "Push-to-start latency (from intended push time): p50 %.1f ms, p95 %.1f ms, p99 %.1f ms, p99.9 %.1f ms, max %.1f ms%n",
            r.p50Ms(), r.p95Ms(), r.p99Ms(), r.p999Ms(), r.maxMs());
        System.out.printf(Locale.ROOT, "Max ready backlog %,d, max run_queue size %.1f MB, SINGULAR overlaps %d%n",
            r.maxReady(), r.maxRunQueueBytes() / 1048576.0, r.singularOverlaps());
        System.out.printf(Locale.ROOT,
            "Per task: %.2f transactions, %.2f round trips, %.0f WAL bytes, %.1f WAL records, %.3f full-page images%n",
            r.perTask(r.transactions()), r.perTask(r.roundTrips()), r.perTask(r.walBytes()), r.perTask(r.walRecords()),
            r.perTask(r.walFpi()));
        System.out.printf(Locale.ROOT, "task_outcome rows purged by purgeExpiredOutcomes: %,d%n", r.purgedOutcomeRows());
        if (!r.steps().isEmpty()) {
            System.out.printf(Locale.ROOT, "Ramp: %d steps, stopped because %s. Knee (last healthy step): %s%n",
                r.steps().size(), r.rampStop(), r.kneeRate() == null ? "none" : r.kneeRate() + " tasks/s");
        }

        if (!r.functions().isEmpty()) {
            System.out.println();
            System.out.printf(Locale.ROOT, "%-34s %12s %10s %12s%n", "Function", "Calls", "Per task", "Total ms");
            for (FunctionStat f : r.functions()) {
                System.out.printf(Locale.ROOT, "%-34s %,12d %10.3f %,12.0f%n", f.function(), f.calls(), r.perTask(f.calls()),
                    f.totalMs());
            }
        }
        if (!r.statements().isEmpty()) {
            System.out.println();
            System.out.printf(Locale.ROOT, "%-80s %12s %10s %9s%n", "Statement (top by calls)", "Calls", "Per task", "Mean ms");
            for (StatementStat s : r.statements()) {
                String q = s.query().length() > 80 ? s.query().substring(0, 77) + "..." : s.query();
                System.out.printf(Locale.ROOT, "%-80s %,12d %10.3f %9.3f%n", q, s.calls(), r.perTask(s.calls()), s.meanMs());
            }
        }
        System.out.println();
        System.out.printf(Locale.ROOT, "%-14s %10s %10s %10s %10s %9s %8s %8s%n",
            "Table", "Ins/task", "Upd/task", "HOT %", "Del/task", "Dead end", "Autovac", "Autoanl");
        for (TableStat t : r.tables()) {
            double hot = t.updated() == 0 ? 0 : 100.0 * t.hotUpdated() / t.updated();
            System.out.printf(Locale.ROOT, "%-14s %10.3f %10.3f %9.1f%% %10.3f %,9d %8d %8d%n", t.table(),
                r.perTask(t.inserted()), r.perTask(t.updated()), hot, r.perTask(t.deleted()), t.deadTuplesEnd(),
                t.autovacuums(), t.autoanalyzes());
        }
        System.out.println();
        System.out.printf(Locale.ROOT, "%-34s %12s %10s %10s %10s%n", "run_queue index", "Scans", "Scans/task", "End KB", "Peak KB");
        for (IndexStat i : r.indexes()) {
            System.out.printf(Locale.ROOT, "%-34s %,12d %10.3f %10.0f %10.0f%n", i.index(), i.scans(), r.perTask(i.scans()),
                i.bytesEnd() / 1024.0, i.bytesPeak() / 1024.0);
        }
        if (!r.walWindow().isEmpty()) {
            System.out.println();
            System.out.printf(Locale.ROOT, "WAL records per task over a 60 s steady-state window (%,d tasks)%n", r.walWindowTasks());
            System.out.printf(Locale.ROOT, "%-34s %12s %12s%n", "Record type", "Per task", "Bytes/task");
            for (WalRecordStat w : r.walWindow().subList(0, Math.min(15, r.walWindow().size()))) {
                double tasks = Math.max(1, r.walWindowTasks());
                System.out.printf(Locale.ROOT, "%-34s %12.2f %12.0f%n", w.recordType(), w.count() / tasks, w.bytes() / tasks);
            }
        }
        if (!r.walByRelation().isEmpty()) {
            System.out.println();
            System.out.println("WAL block references per task by relation (same window; Btree/INSERT_LEAF = index tuples)");
            System.out.printf(Locale.ROOT, "%-34s %-28s %10s%n", "Relation", "Record type", "Per task");
            double tasks = Math.max(1, r.walWindowTasks());
            for (WalRelationStat w : r.walByRelation()) {
                if (w.count() / tasks >= 0.01) {
                    System.out.printf(Locale.ROOT, "%-34s %-28s %10.2f%n", w.relation(), w.recordType(), w.count() / tasks);
                }
            }
        }
        for (String note : r.notes()) {
            System.out.println("Note: " + note);
        }
        System.out.println();
    }

    static void print(WorkerReport r) {
        System.out.printf(Locale.ROOT,
            "%nWorker (%s, %d node(s)): executed %,d over %.0f s, retried %,d, SINGULAR overlaps %d, "
                + "push-to-start p50 %.1f ms, p99 %.1f ms, max %.1f ms, %d round trips%n",
            r.runId(), r.nodes(), r.executed(), r.seconds(), r.retried(), r.singularOverlaps(), r.p50Ms(), r.p99Ms(),
            r.maxMs(), r.roundTrips());
    }

    /** The report as JSON. */
    static String toJson(Report r) {
        return BenchJson.pretty(r);
    }
}

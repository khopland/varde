package io.github.khopland.varde.bench;

import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.jspecify.annotations.Nullable;

/** What a sustained run reports: the records written to its bundle and JSON, and the console summary. */
final class SustainedReport {

    private SustainedReport() {}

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
        SustainedBenchmark.Options options,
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

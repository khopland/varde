package io.github.khopland.varde.bench;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

class BenchHarnessTest {

    @Test
    void costScenarioMeasuresEveryPhaseAndWritesABundle(@TempDir Path tmp) throws Exception {
        Path out = tmp.resolve("cost");
        VardeBenchmark.main(new String[] {"--scenario=cost", "--tasks=1000", "--out=" + out, "--fingerprint=environment=test"});

        JsonNode summary = BenchJson.read(out.resolve("summary.json"));
        assertThat(summary.get("scenario").asString()).isEqualTo("cost");
        assertThat(summary.get("phases")).hasSize(5);
        for (JsonNode phase : summary.get("phases")) {
            assertThat(phase.get("executed").asLong()).as(phase.get("name").asString()).isEqualTo(phase.get("enqueued").asLong());
            assertThat(phase.get("drain").get("roundTrips").asLong()).isPositive();
        }
        JsonNode metrics = summary.get("metrics");
        assertThat(metrics.get("all.drain.roundTrips").asDouble()).isPositive();
        assertThat(metrics.get("all.push.walBytes").asDouble()).isPositive();
        // Pushing everything before the worker starts means coalesce pushes mostly merge
        JsonNode coalesce = summary.get("phases").get(3);
        assertThat(coalesce.get("enqueued").asLong()).isLessThan(coalesce.get("pushed").asLong());

        assertThat(BenchJson.read(out.resolve("fingerprint.json")).get("environment").asString()).isEqualTo("test");
        JsonNode meta = BenchJson.read(out.resolve("meta.json"));
        assertThat(meta.get("scenario").asString()).isEqualTo("cost");
        assertThat(meta.get("endedAt").isNull()).isFalse();
        assertThat(meta.get("vardeCore").asString()).isNotBlank();
    }

    @Test
    void singularSweepMeasuresEveryCellWhileHoldersKeepRunning(@TempDir Path tmp) throws Exception {
        Path out = tmp.resolve("sweep");
        VardeBenchmark.main(new String[] {"--scenario=singular-sweep", "--tasks=300", "--sweep-keys=10,1k",
            "--sweep-active=4,64", "--out=" + out});

        JsonNode summary = BenchJson.read(out.resolve("summary.json"));
        assertThat(summary.get("scenario").asString()).isEqualTo("singular-sweep");
        assertThat(summary.get("cells")).hasSize(4);
        for (JsonNode cell : summary.get("cells")) {
            assertThat(cell.get("executed").asLong()).isEqualTo(300);
        }
        JsonNode metrics = summary.get("metrics");
        assertThat(metrics.get("k10.a4.roundTrips").asDouble()).isPositive();
        assertThat(metrics.get("k1000.a64.roundTrips").asDouble()).isPositive();
        if (summary.get("statements").asBoolean()) {
            assertThat(metrics.get("k10.a64.buffersPerClaim").asDouble()).isPositive();
            assertThat(metrics.get("k10.growth.buffersPerClaim").asDouble()).isPositive();
        }
    }

    @Test
    void loadRunWritesTimeSeriesAndMeasuresLatencyFromIntendedPushTime(@TempDir Path tmp) throws Exception {
        Path out = tmp.resolve("smoke");
        VardeBenchmark.main(new String[] {"--scenario=smoke", "--duration=4s", "--rate=200", "--warmup=1s",
            "--sample-interval=1s", "--out=" + out});

        JsonNode summary = BenchJson.read(out.resolve("summary.json"));
        assertThat(summary.get("executed").asLong()).isEqualTo(summary.get("pushed").asLong()).isGreaterThan(500);
        assertThat(summary.get("warmupSeconds").asDouble()).isGreaterThan(0.9);
        assertThat(summary.get("p50Ms").asDouble()).isPositive();
        assertThat(summary.get("latencyHistogram").asString()).isNotBlank();
        assertThat(summary.get("singularOverlaps").asInt()).isZero();

        List<String> series = Files.readAllLines(out.resolve("series.jsonl"), StandardCharsets.UTF_8);
        assertThat(series).hasSizeGreaterThanOrEqualTo(4);
        assertThat(series).anyMatch(l -> l.contains("\"phase\":\"warmup\"")).anyMatch(l -> l.contains("\"phase\":\"run\""));
        // Each sample says what the database's active sessions were doing. It is a snapshot of pg_stat_activity, and
        // at this light load every snapshot can land while all sessions sit idle, so only the fields are required
        assertThat(series).allMatch(l -> l.contains("\"waits\":{") && l.contains("\"oldestXactSeconds\""));
        assertThat(series).anyMatch(l -> l.contains("\"indexReads\":{") && l.contains("\"ready_idx\":"));

        // Postgres counts this setting in pages of 8 kB, which was once written as 163848kB
        assertThat(BenchJson.read(out.resolve("fingerprint.json")).get("postgresSettings").get("shared_buffers").asString())
            .matches("\\d+(MB|GB)");
    }

    @Test
    void rampStepsTheRateAndReportsTheLastHealthyStep(@TempDir Path tmp) throws Exception {
        Path out = tmp.resolve("ramp");
        VardeBenchmark.main(new String[] {"--scenario=ramp", "--rate=100", "--ramp-step=100", "--ramp-every=2s",
            "--duration=6s", "--warmup=1s", "--nodes=1", "--sample-interval=1s", "--out=" + out});

        JsonNode summary = BenchJson.read(out.resolve("summary.json"));
        JsonNode steps = summary.get("steps");
        assertThat(steps).hasSize(3);
        assertThat(steps.get(0).get("rate").asInt()).isEqualTo(100);
        assertThat(steps.get(2).get("rate").asInt()).isEqualTo(300);
        for (JsonNode step : steps) {
            assertThat(step.get("pushed").asLong()).isPositive();
            assertThat(step.get("p99Ms").asDouble()).isPositive();
        }
        assertThat(summary.get("kneeRate").asInt()).isEqualTo(300);
        assertThat(summary.get("rampStop").asString()).contains("--duration");
        assertThat(summary.get("executed").asLong()).isEqualTo(summary.get("pushed").asLong());
    }

    @Test
    void retryHeavyMixDeadLettersItsShareAndRunsWithoutListen(@TempDir Path tmp) throws Exception {
        Path out = tmp.resolve("retry");
        VardeBenchmark.main(new String[] {"--scenario=retry-heavy", "--duration=4s", "--warmup=1s", "--rate=250",
            "--nodes=1", "--retry-share=0.2", "--dead-letter-share=0.1", "--listen=false", "--sample-interval=1s",
            "--out=" + out});

        JsonNode summary = BenchJson.read(out.resolve("summary.json"));
        long pushed = summary.get("pushed").asLong();
        assertThat(summary.get("executed").asLong()).isEqualTo(pushed);
        assertThat(summary.get("options").get("listen").asBoolean()).isFalse();
        // 10% dead-letter after two failed attempts, 20% retry once: 0.2 + 2 × 0.1 = 0.4 retries per task
        assertThat(summary.get("deadLettered").asDouble() / pushed).isCloseTo(0.1, within(0.05));
        assertThat(summary.get("retried").asDouble() / pushed).isCloseTo(0.4, within(0.1));
    }

    @Test
    void keepSucceededDaysRecordsAnOutcomePerTask(@TempDir Path tmp) throws Exception {
        Path out = tmp.resolve("keep");
        VardeBenchmark.main(new String[] {"--scenario=smoke", "--duration=3s", "--rate=200", "--sample-interval=1s",
            "--keep-succeeded-days=7", "--out=" + out});

        JsonNode summary = BenchJson.read(out.resolve("summary.json"));
        assertThat(summary.get("options").get("keepSucceededDays").asInt()).isEqualTo(7);
        long outcomes = 0;
        for (JsonNode table : summary.get("tables")) {
            if (table.get("table").asString().equals("task_outcome")) {
                outcomes = table.get("inserted").asLong();
            }
        }
        assertThat(outcomes).isEqualTo(summary.get("executed").asLong());
    }

    @Test
    void presetFlagsReachTheScenarios() {
        VardeBenchmark.Config cfg = BenchArgs.parseArgs(new String[] {"--scenario=ramp", "--ramp-every=1m"});
        SustainedBenchmark.Ramp ramp = SustainedBenchmark.Ramp.from(cfg.args());
        assertThat(ramp).isNotNull();
        assertThat(ramp.step()).isEqualTo(250);
        assertThat(ramp.every()).isEqualTo(java.time.Duration.ofMinutes(1));
        assertThat(SustainedBenchmark.Options.from(BenchArgs.parseArgs(new String[] {"--scenario=retry-heavy"}),
            java.time.Duration.ofMinutes(1)).deadLetterShare()).isEqualTo(0.01);
    }

    @Test
    void countsHostCpusFromTheKernelList() {
        assertThat(SustainedBenchmark.countCpus("0-3\n")).isEqualTo(4);
        assertThat(SustainedBenchmark.countCpus("0-3,6,8-9")).isEqualTo(7);
        assertThat(SustainedBenchmark.countCpus("0")).isEqualTo(1);
    }

    @Test
    void walWindowIsDecodedInShortChunksThatCoverItExactly() {
        assertThat(PostgresStatsCollector.lsn("1A/FF000028")).isEqualTo((0x1AL << 32) | 0xFF000028L);
        assertThat(PostgresStatsCollector.lsnText((0x1AL << 32) | 0xFF000028L)).isEqualTo("1A/FF000028");

        // 80 MB across a 4 GB segment-number boundary: 32 + 32 + 16 MB, contiguous, ending at `to`
        List<String[]> chunks = PostgresStatsCollector.walChunks("0/FC000000", "1/1000000");
        assertThat(chunks).extracting(c -> c[0] + ".." + c[1])
            .containsExactly("0/FC000000..0/FE000000", "0/FE000000..1/0", "1/0..1/1000000");
        assertThat(PostgresStatsCollector.walChunks("0/1000", "0/1000")).isEmpty();
    }

    @Test
    void rampRunsOnlyWhereTheWorkersAre() {
        assertThatThrownBy(() -> VardeBenchmark.main(new String[] {"--scenario=smoke", "--role=producer",
            "--ramp-step=100"}))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("--ramp-step");
    }

    @Test
    void producerAndWorkerJvmsCoordinateThroughTheDatabaseAndMerge(@TempDir Path tmp) throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            String url = db.dataSource().getJdbcUrl();
            List<String> common = List.of("--jdbc-url=" + url, "--user=postgres", "--password=", "--allow-any-database",
                "--run-id=split-1", "--scenario=smoke", "--duration=3s", "--rate=150", "--sample-interval=1s");
            ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                Future<?> worker = pool.submit(() -> {
                    VardeBenchmark.main(args(common, "--role=worker", "--nodes=2", "--out=" + tmp.resolve("worker")));
                    return null;
                });
                Future<?> producer = pool.submit(() -> {
                    VardeBenchmark.main(args(common, "--role=producer", "--out=" + tmp.resolve("producer")));
                    return null;
                });
                producer.get(2, TimeUnit.MINUTES);
                worker.get(1, TimeUnit.MINUTES);
            } finally {
                pool.shutdownNow();
            }
        }

        JsonNode producer = BenchJson.read(tmp.resolve("producer/summary.json"));
        JsonNode worker = BenchJson.read(tmp.resolve("worker/summary.json"));
        assertThat(producer.get("role").asString()).isEqualTo("producer");
        assertThat(worker.get("role").asString()).isEqualTo("worker");
        assertThat(worker.get("executed").asLong()).isEqualTo(producer.get("pushed").asLong());

        Merge.run(new String[] {"--out=" + tmp.resolve("merged"), tmp.resolve("producer").toString(),
            tmp.resolve("worker").toString()});
        JsonNode merged = BenchJson.read(tmp.resolve("merged/summary.json"));
        assertThat(merged.get("role").asString()).isEqualTo("merged");
        assertThat(merged.get("executed").asLong()).isEqualTo(producer.get("pushed").asLong());
        assertThat(merged.get("p99Ms").asDouble()).isPositive();
        assertThat(merged.get("workers")).hasSize(1);
        assertThat(tmp.resolve("merged/workers/0.series.jsonl")).exists();
    }

    @Test
    void refusesExternalDatabasesWithoutBenchInTheName() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            assertThatThrownBy(() -> VardeBenchmark.main(new String[] {"--jdbc-url=" + db.dataSource().getJdbcUrl(),
                "--user=postgres", "--password=", "--scenario=cost", "--tasks=100"}))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("--allow-any-database");
        }
    }

    @Test
    void scenarioPresetsGoFirstSoArgumentsOverrideThem() {
        VardeBenchmark.Config cfg = BenchArgs.parseArgs(new String[] {"--scenario=soak-1h", "--rate=600"});
        assertThat(cfg.scenario()).isEqualTo("soak-1h");
        assertThat(cfg.rate()).isEqualTo(600);
        assertThat(cfg.duration()).hasHours(1);
        assertThat(cfg.warmup()).hasMinutes(2);

        VardeBenchmark.Config backlog = BenchArgs.parseArgs(new String[] {"--scenario=backlog-10m"});
        assertThat(backlog.seedReady()).isEqualTo(10_000_000L);
        assertThat(backlog.rate()).isZero();

        VardeBenchmark.Config sweep = BenchArgs.parseArgs(new String[] {"--scenario=singular-sweep", "--sweep-keys=10,2k"});
        SweepScenario.Options sweepOptions = SweepScenario.Options.from(sweep.args(), sweep.tasks());
        assertThat(sweepOptions.keys()).containsExactly(10, 2_000);
        assertThat(sweepOptions.active()).isEqualTo(SweepScenario.Options.DEFAULT_ACTIVE);
        assertThat(sweepOptions.tasks()).isEqualTo(20_000);

        assertThat(BenchArgs.parseArgs(new String[0]).scenario()).isEqualTo("matrix");
        assertThat(BenchArgs.parseArgs(new String[] {"--duration=1m"}).scenario()).isEqualTo("sustained");
        assertThatThrownBy(() -> BenchArgs.parseArgs(new String[] {"--scenario=nope"}))
            .hasMessageContaining("Known:");
        assertThatThrownBy(() -> BenchArgs.parseArgs(new String[] {"--role=worker"}))
            .hasMessageContaining("--run-id");
        assertThat(BenchArgs.parseArgs(new String[] {"--password=secret"}).args()).containsExactly("--password=***");
        assertThat(BenchArgs.parseArgs(new String[] {"--fingerprint=Disk=NV3"}).fingerprintExtras())
            .containsEntry("disk", "NV3");
    }

    @Test
    void parsesCounts() {
        assertThat(BenchArgs.parseCount("1000")).isEqualTo(1_000);
        assertThat(BenchArgs.parseCount("500k")).isEqualTo(500_000);
        assertThat(BenchArgs.parseCount("10M")).isEqualTo(10_000_000);
        assertThat(BenchArgs.parseCount("1_000_000")).isEqualTo(1_000_000);
        assertThatThrownBy(() -> BenchArgs.parseCount("lots")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void latencyCountsFromTheIntendedTimeSoAStalledPusherShows() {
        LatencyRecorder recorder = new LatencyRecorder();
        long intended = LatencyRecorder.epochNanos() - 50_000_000L;
        recorder.recordSince(intended);
        Histogram total = recorder.total();
        assertThat(LatencyRecorder.ms(total, 50)).isCloseTo(50.0, within(5.0));

        Histogram decoded = LatencyRecorder.decode(LatencyRecorder.encode(total));
        assertThat(decoded.getTotalCount()).isEqualTo(1);
        assertThat(LatencyRecorder.ms(decoded, 99)).isEqualTo(LatencyRecorder.ms(total, 99));

        recorder.enabled(false);
        recorder.recordSince(intended);
        assertThat(recorder.total().getTotalCount()).isEqualTo(1);
    }

    @Test
    void compareFlagsOnlyIncreasesBeyondBothThresholdAndNoise() {
        List<Map<String, Double>> a = List.of(
            Map.of("all.drain.roundTrips", 1.00, "all.drain.walRecordBytes", 1000.0, "all.drain.walBytes", 2000.0),
            Map.of("all.drain.roundTrips", 1.00, "all.drain.walRecordBytes", 1010.0, "all.drain.walBytes", 2100.0));
        List<Map<String, Double>> b = List.of(
            Map.of("all.drain.roundTrips", 1.20, "all.drain.walRecordBytes", 1012.0, "all.drain.walBytes", 9000.0),
            Map.of("all.drain.roundTrips", 1.20, "all.drain.walRecordBytes", 1013.0, "all.drain.walBytes", 9000.0));
        Compare.Result r = Compare.compare("main", a, "head", b, Compare.DEFAULT_THRESHOLDS);

        assertThat(verdict(r, "all.drain.roundTrips")).isEqualTo("regressed");
        // +0.7%: under the 2% threshold
        assertThat(verdict(r, "all.drain.walRecordBytes")).isEqualTo("same");
        // walBytes includes full-page images, so it is shown but never fails
        assertThat(verdict(r, "all.drain.walBytes")).isEqualTo("info");
        assertThat(r.regressed()).isTrue();

        Compare.Result aa = Compare.compare("main", a, "main", a, Compare.DEFAULT_THRESHOLDS);
        assertThat(aa.regressed()).isFalse();
        assertThat(Compare.markdown(r, List.of(), List.of())).contains("all.drain.roundTrips", "worse");
    }

    @Test
    void compareTreatsChangesInsideTheNoiseAsUnchanged() {
        // A's own runs spread 30%: a 20% rise in B is inside that noise
        List<Map<String, Double>> a = List.of(Map.of("all.drain.statements", 1.0), Map.of("all.drain.statements", 1.3));
        List<Map<String, Double>> b = List.of(Map.of("all.drain.statements", 1.38), Map.of("all.drain.statements", 1.38));
        assertThat(verdict(Compare.compare("a", a, "b", b, Compare.DEFAULT_THRESHOLDS), "all.drain.statements"))
            .isEqualTo("same");
    }

    @Test
    void aLimitForOneMetricLeavesTheOthersAlone() {
        List<Map<String, Double>> a = List.of(Map.of("fifo.drain.commits", 1.0, "retry.drain.commits", 1.0),
            Map.of("fifo.drain.commits", 1.0, "retry.drain.commits", 1.0));
        List<Map<String, Double>> b = List.of(Map.of("fifo.drain.commits", 1.2, "retry.drain.commits", 1.2),
            Map.of("fifo.drain.commits", 1.2, "retry.drain.commits", 1.2));
        Compare.Result r = Compare.compare("a", a, "b", b, Map.of("commits", 1.0, "fifo.drain.commits", 30.0));
        assertThat(verdict(r, "fifo.drain.commits")).isEqualTo("same");
        assertThat(verdict(r, "retry.drain.commits")).isEqualTo("regressed");
    }

    @Test
    void compareGatesNothingWithASingleRunPerSide() {
        List<Map<String, Double>> a = List.of(Map.of("all.drain.roundTrips", 1.0));
        List<Map<String, Double>> b = List.of(Map.of("all.drain.roundTrips", 1.5));
        Compare.Result r = Compare.compare("a", a, "b", b, Compare.DEFAULT_THRESHOLDS);
        assertThat(r.regressed()).isFalse();
        assertThat(verdict(r, "all.drain.roundTrips")).isEqualTo("info");
        assertThat(r.warnings()).anyMatch(w -> w.contains("nothing is gated"));
    }

    private static String verdict(Compare.Result r, String metric) {
        return r.rows().stream().filter(x -> x.metric().equals(metric)).findFirst().orElseThrow().verdict();
    }

    private static String[] args(List<String> common, String... more) {
        return java.util.stream.Stream.concat(common.stream(), java.util.Arrays.stream(more)).toArray(String[]::new);
    }
}

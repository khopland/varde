package io.github.khopland.varde.bench;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeBenchmarkSmokeTest {

    @Test
    void benchmarkHarnessRunsAllScenariosCleanlyWithZeroSingularOverlaps() throws Exception {
        VardeBenchmark.Config cfg = new VardeBenchmark.Config(200, 10, 1, null, null, null, null);
        List<VardeBenchmark.ScenarioResult> results = VardeBenchmark.runAll(cfg);

        assertThat(results).hasSize(6);
        for (VardeBenchmark.ScenarioResult r : results) {
            assertThat(r.executed()).isGreaterThan(0);
            assertThat(r.singularOverlaps()).isZero();
            assertThat(r.drainPerSec()).isGreaterThan(0.0);
            assertThat(r.walBytesPerTask()).isGreaterThan(0.0);
        }
        // The notify worker polls only every 5 s, so a p50 far below that shows NOTIFY woke it.
        // Don't compare with the 50 ms poll scenario: NOTIFY is debounced 15 ms, and the poll
        // scenario's latency depends on how its two worker slots line up with the push rhythm,
        // anywhere from ~0 to 50 ms, so either can win on a given run.
        var notify = results.stream().filter(r -> r.name().equals("wakeup-notify")).findFirst().orElseThrow();
        assertThat(notify.p50Ms()).isLessThan(1_000.0);

        // Round trips per task do not depend on the machine, so they guard the hot paths: a change that
        // adds a round trip per batch or per task trips these long before throughput numbers would move.
        // (Small runs like this one carry the housekeeper's first sweep and more heartbeats per task, hence the headroom.)
        for (String fifo : List.of("fifo-256b", "fifo-2kb")) {
            var r = results.stream().filter(x -> x.name().equals(fifo)).findFirst().orElseThrow();
            assertThat(r.pushRoundTripsPerTask()).as(fifo + " RT/push").isPositive().isLessThan(0.1);
            assertThat(r.drainRoundTripsPerTask()).as(fifo + " RT/task").isPositive().isLessThan(0.25);
        }
        var singular = results.stream().filter(r -> r.name().equals("singular-64shard")).findFirst().orElseThrow();
        assertThat(singular.drainRoundTripsPerTask()).as("singular RT/task").isPositive().isLessThan(1.5);
    }

    @Test
    void sustainedRunReportsPerTaskDatabaseCost() throws Exception {
        VardeBenchmark.Config cfg = new VardeBenchmark.Config(0, 0, 1, null, null, null, null, Duration.ofSeconds(4), 250);
        SustainedReport.Report r = SustainedBenchmark.run(cfg, SustainedBenchmark.Options.of(Duration.ofSeconds(4), 250, 1));

        assertThat(r.pushed()).isGreaterThan(100);
        assertThat(r.executed()).isEqualTo(r.pushed());
        assertThat(r.singularOverlaps()).isZero();
        assertThat(r.walBytes()).isPositive();
        assertThat(r.transactions()).isPositive();
        assertThat(r.functions()).isEmpty();
        assertThat(r.indexes()).isNotEmpty();
        assertThat(r.tables()).extracting(SustainedReport.TableStat::table).contains("run_queue");
        assertThat(SustainedReport.toJson(r)).contains("\"functions\"", "\"indexes\"");
    }

    @Test
    void sustainedRunWithBatchHandlerFinishesEveryTask() throws Exception {
        VardeBenchmark.Config cfg = BenchArgs.parseArgs(
            new String[] {"--duration=4s", "--rate=250", "--handler=batch", "--batch-size=16", "--handler-ms=5"});
        SustainedBenchmark.Options opt = SustainedBenchmark.Options.from(cfg, Duration.ofSeconds(4));
        assertThat(opt.batchHandler()).isTrue();

        SustainedReport.Report r = SustainedBenchmark.run(cfg, opt);

        assertThat(r.pushed()).isGreaterThan(100);
        assertThat(r.executed()).isEqualTo(r.pushed());
        assertThat(r.retried()).isPositive();
        assertThat(r.singularOverlaps()).isZero();
    }

    @Test
    void sustainedRunGoesOnWhileATransactionStaysOpen() throws Exception {
        VardeBenchmark.Config cfg = BenchArgs.parseArgs(
            new String[] {"--scenario=old-transaction", "--duration=4s", "--warmup=500ms", "--rate=250", "--nodes=1", "--old-transaction=2s"});
        SustainedReport.Report r = SustainedBenchmark.run(cfg, SustainedBenchmark.Options.from(cfg, Duration.ofSeconds(4)));

        assertThat(r.executed()).isEqualTo(r.pushed());
        assertThat(r.notes()).contains("A transaction was held open for 2 s, from 0 s on.")
            .noneMatch(note -> note.contains("transaction did not last") || note.contains("Could not hold"));
    }

    @Test
    void parsesSustainedDurationsAndRates() {
        assertThat(BenchArgs.parseDuration("90s")).isEqualTo(Duration.ofSeconds(90));
        assertThat(BenchArgs.parseDuration("10m")).isEqualTo(Duration.ofMinutes(10));
        assertThat(BenchArgs.parseDuration(" 1H ")).isEqualTo(Duration.ofHours(1));
        assertThat(BenchArgs.parseDuration("500ms")).isEqualTo(Duration.ofMillis(500));
        assertThat(BenchArgs.parseDuration("PT1H")).isEqualTo(Duration.ofHours(1));
        assertThat(BenchArgs.parseArgs(new String[] {"--duration=2m", "--rate=50"}))
            .extracting(VardeBenchmark.Config::duration, VardeBenchmark.Config::rate)
            .containsExactly(Duration.ofMinutes(2), 50);
        assertThat(BenchArgs.parseArgs(new String[] {"--prepare-threshold=1"}).prepareThreshold()).isEqualTo(1);
        assertThat(BenchArgs.parseArgs(new String[0]).prepareThreshold()).isNull();
        assertThat(BenchArgs.parseArgs(new String[] {"--simulated-rtt-ms=1.5"}).simulatedRttMs()).isEqualTo(1.5);
        assertThat(BenchArgs.parseArgs(new String[0]).simulatedRttMs()).isZero();
        assertThatThrownBy(() -> BenchArgs.parseArgs(new String[] {"--simulated-rtt-ms=-1"}))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("--simulated-rtt-ms");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "   ", "s", "ms", "abc", "10x", "0s", "0ms", "-5m", "PT0S", "PT-1H", "PTX"})
    void rejectsInvalidDurations(String text) {
        assertThatThrownBy(() -> BenchArgs.parseDuration(text))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("duration");
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1", "", "fast", "1.5"})
    void rejectsInvalidRates(String text) {
        assertThatThrownBy(() -> BenchArgs.parseArgs(new String[] {"--duration=1m", "--rate=" + text}))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("--rate");
    }

    @Test
    void sustainedOptionsRejectNonPositiveValues() {
        assertThatThrownBy(() -> SustainedBenchmark.Options.of(Duration.ZERO, 10, 1))
            .isInstanceOf(IllegalArgumentException.class);
        // A rate of 0 is a drain-only backlog run, which needs something to drain
        assertThatThrownBy(() -> SustainedBenchmark.Options.of(Duration.ofSeconds(1), 0, 1))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("--seed-ready");
    }

    @Test
    void batchSizeRaisesConcurrencyUnlessGivenAndNeverExceedsIt() {
        assertThat(Claiming.from(List.of())).isEqualTo(new Claiming(16, 64));
        assertThat(Claiming.from(List.of("--batch-size=100"))).isEqualTo(new Claiming(100, 100));
        assertThat(Claiming.from(List.of("--batch-size=4", "--concurrency=8")))
            .isEqualTo(new Claiming(4, 8));
        assertThatThrownBy(() -> Claiming.from(List.of("--batch-size=100", "--concurrency=64")))
            .hasMessageContaining("--batch-size");
        VardeBenchmark.Config cfg = BenchArgs.parseArgs(new String[] {"--scenario=soak-1h", "--batch-size=100"});
        SustainedBenchmark.Options opt = SustainedBenchmark.Options.from(cfg, Duration.ofHours(1));
        assertThat(opt.batchSize()).isEqualTo(100);
        assertThat(opt.handlerTime()).isZero();
        VardeBenchmark.Config io = BenchArgs.parseArgs(new String[] {"--scenario=soak-1h", "--handler-ms=2.5"});
        assertThat(SustainedBenchmark.Options.from(io, Duration.ofHours(1)).handlerTime()).isEqualTo(Duration.ofMillis(2).plusNanos(500_000));
    }

    @Test
    void handlerFlagPicksTaskOrBatchHandlers() {
        assertThat(Claiming.from(List.of()).batchHandler()).isFalse();
        assertThat(Claiming.from(List.of("--handler=task")).batchHandler()).isFalse();
        // For a batch handler concurrency counts batches: by default as many tasks in flight as a task handler
        assertThat(Claiming.from(List.of("--handler=batch")))
            .isEqualTo(new Claiming(16, 4, true));
        assertThat(Claiming.from(List.of("--handler=batch", "--batch-size=100")))
            .isEqualTo(new Claiming(100, 1, true));
        assertThat(Claiming.from(List.of("--handler=batch", "--batch-size=100", "--concurrency=8")))
            .isEqualTo(new Claiming(100, 8, true));
        assertThatThrownBy(() -> Claiming.from(List.of("--handler=bulk")))
            .hasMessageContaining("--handler");
        VardeBenchmark.Config cost = BenchArgs.parseArgs(new String[] {"--scenario=cost", "--handler=batch"});
        assertThat(CostScenario.Options.of(cost.tasks(), Claiming.from(cost.args())).batchHandler()).isTrue();
    }
}

package io.github.khopland.varde.bench;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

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
    }

    @Test
    void sustainedRunReportsPerTaskDatabaseCost() throws Exception {
        VardeBenchmark.Config cfg = new VardeBenchmark.Config(0, 0, 1, null, null, null, null, Duration.ofSeconds(4), 250);
        SustainedBenchmark.Report r = SustainedBenchmark.run(cfg, SustainedBenchmark.Options.of(Duration.ofSeconds(4), 250, 1));

        assertThat(r.pushed()).isGreaterThan(500);
        assertThat(r.executed()).isEqualTo(r.pushed());
        assertThat(r.singularOverlaps()).isZero();
        assertThat(r.walBytes()).isPositive();
        assertThat(r.transactions()).isPositive();
        assertThat(r.functions()).extracting(SustainedBenchmark.FunctionStat::function).contains("_claim", "_push_batch");
        assertThat(r.indexes()).isNotEmpty();
        assertThat(r.tables()).extracting(SustainedBenchmark.TableStat::table).contains("run_queue", "task_body", "task_outcome");
        assertThat(SustainedBenchmark.toJson(r)).contains("\"functions\"", "\"indexes\"");
        assertThat(VardeBenchmark.parseDuration("90s")).isEqualTo(Duration.ofSeconds(90));
        assertThat(VardeBenchmark.parseDuration("PT1H")).isEqualTo(Duration.ofHours(1));
    }
}

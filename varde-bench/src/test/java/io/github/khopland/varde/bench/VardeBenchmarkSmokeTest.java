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
    }

    @Test
    void sustainedRunReportsPerTaskDatabaseCost() throws Exception {
        VardeBenchmark.Config cfg = new VardeBenchmark.Config(0, 0, 1, null, null, null, null, Duration.ofSeconds(4), 250);
        SustainedBenchmark.Report r = SustainedBenchmark.run(cfg, SustainedBenchmark.Options.of(Duration.ofSeconds(4), 250, 1));

        assertThat(r.pushed()).isGreaterThan(100);
        assertThat(r.executed()).isEqualTo(r.pushed());
        assertThat(r.singularOverlaps()).isZero();
        assertThat(r.walBytes()).isPositive();
        assertThat(r.transactions()).isPositive();
        assertThat(r.functions()).isEmpty();
        assertThat(r.indexes()).isNotEmpty();
        assertThat(r.tables()).extracting(SustainedBenchmark.TableStat::table).contains("run_queue", "task_body", "task_outcome");
        assertThat(SustainedBenchmark.toJson(r)).contains("\"functions\"", "\"indexes\"");
    }

    @Test
    void parsesSustainedDurationsAndRates() {
        assertThat(VardeBenchmark.parseDuration("90s")).isEqualTo(Duration.ofSeconds(90));
        assertThat(VardeBenchmark.parseDuration("10m")).isEqualTo(Duration.ofMinutes(10));
        assertThat(VardeBenchmark.parseDuration(" 1H ")).isEqualTo(Duration.ofHours(1));
        assertThat(VardeBenchmark.parseDuration("500ms")).isEqualTo(Duration.ofMillis(500));
        assertThat(VardeBenchmark.parseDuration("PT1H")).isEqualTo(Duration.ofHours(1));
        assertThat(VardeBenchmark.parseArgs(new String[] {"--duration=2m", "--rate=50"}))
            .extracting(VardeBenchmark.Config::duration, VardeBenchmark.Config::rate)
            .containsExactly(Duration.ofMinutes(2), 50);
        assertThat(VardeBenchmark.parseArgs(new String[] {"--prepare-threshold=1"}).prepareThreshold()).isEqualTo(1);
        assertThat(VardeBenchmark.parseArgs(new String[0]).prepareThreshold()).isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "   ", "s", "ms", "abc", "10x", "0s", "0ms", "-5m", "PT0S", "PT-1H", "PTX"})
    void rejectsInvalidDurations(String text) {
        assertThatThrownBy(() -> VardeBenchmark.parseDuration(text))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("duration");
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "", "fast", "1.5"})
    void rejectsInvalidRates(String text) {
        assertThatThrownBy(() -> VardeBenchmark.parseArgs(new String[] {"--duration=1m", "--rate=" + text}))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("--rate");
    }

    @Test
    void sustainedOptionsRejectNonPositiveValues() {
        assertThatThrownBy(() -> SustainedBenchmark.Options.of(Duration.ZERO, 10, 1))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SustainedBenchmark.Options.of(Duration.ofSeconds(1), 0, 1))
            .isInstanceOf(IllegalArgumentException.class);
    }
}

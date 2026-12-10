package io.github.khopland.varde.bench;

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
        var notify = results.stream().filter(r -> r.name().equals("wakeup-notify")).findFirst().orElseThrow();
        var poll = results.stream().filter(r -> r.name().equals("wakeup-poll-50ms")).findFirst().orElseThrow();
        assertThat(notify.p50Ms()).isLessThan(poll.p50Ms());
    }
}

package io.github.khopland.varde.bench.lab;

import java.nio.file.Path;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** As {@link FailureLabTest}, but apart from it, so that both run at once. */
class FailureLabStandbyTest {

    /** An asynchronous standby really takes over without the last commits, and a synchronous one with all of them. */
    @ParameterizedTest
    @ValueSource(strings = { "async", "sync" })
    void aStandbyTakesOver(String standby, @TempDir Path dir) throws Exception {
        FailureLab.Result result = FailureLab.run("--duration=8s", "--nodes=2", "--dir=" + dir, "--standby=" + standby,
            "--faults=postgres failed over");

        assertThat(result.problems()).as(result.report()).isEmpty();
        assertThat(result.faults()).as(result.report()).containsOnlyKeys(FailureLab.Kind.POSTGRES_FAILED_OVER);
        assertThat(result.lost() > 0).as(result.report()).isEqualTo(standby.equals("async"));
    }
}

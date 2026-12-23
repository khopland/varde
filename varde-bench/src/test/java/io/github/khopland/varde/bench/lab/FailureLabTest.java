package io.github.khopland.varde.bench.lab;

import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** A short run, so that the lab itself keeps working. The nightly job has the long ones. */
class FailureLabTest {

    @Test
    void nothingIsLostOrDoneTwiceWhileNodesNetworksAndPostgresFail(@TempDir Path dir) throws Exception {
        FailureLab.Result result = FailureLab.run("--duration=12s", "--nodes=2", "--dir=" + dir);

        assertThat(result.problems()).as(result.report()).isEmpty();
        assertThat(result.faults()).isNotEmpty();
        assertThat(result.tasks()).isPositive();
    }

    /** The lab counts a fault only if it saw it happen. Each node starts with another one, so they all come. */
    @Test
    void faultsInsideANodeReallyHappen(@TempDir Path dir) throws Exception {
        FailureLab.Result result = FailureLab.run("--duration=7s", "--nodes=4", "--dir=" + dir,
            "--faults=pool taken,listen cut,listen silent,clock set");

        assertThat(result.problems()).as(result.report()).isEmpty();
        assertThat(result.faults()).as(result.report()).containsOnlyKeys(FailureLab.Kind.POOL_TAKEN, FailureLab.Kind.LISTEN_CUT,
            FailureLab.Kind.LISTEN_SILENT, FailureLab.Kind.CLOCK_SET);
    }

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

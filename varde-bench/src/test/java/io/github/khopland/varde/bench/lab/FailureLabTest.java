package io.github.khopland.varde.bench.lab;

import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** A short run, so that the lab itself keeps working. The nightly job has the long ones. */
class FailureLabTest {

    @Test
    void nothingIsLostOrDoneTwiceWhileNodesNetworksAndPostgresFail(@TempDir Path dir) throws Exception {
        FailureLab.Result result = FailureLab.run("--duration=12s", "--nodes=2", "--dir=" + dir);

        assertThat(result.problems()).as(result.report()).isEmpty();
        assertThat(result.faults()).isPositive();
        assertThat(result.tasks()).isPositive();
    }
}

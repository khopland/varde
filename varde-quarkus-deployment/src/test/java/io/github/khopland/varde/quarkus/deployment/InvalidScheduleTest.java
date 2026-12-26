package io.github.khopland.varde.quarkus.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.quarkus.VardeScheduled;

import io.quarkus.test.QuarkusExtensionTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** A cron expression that can't be read fails the start. */
class InvalidScheduleTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .assertException(error -> assertThat(error).hasStackTraceContaining("has a schedule that can't be used"));

    static class Jobs {
        @VardeScheduled(cron = "at noon")
        void run() {}
    }

    @Test
    void theApplicationFails() {
        throw new AssertionError("The application started");
    }
}

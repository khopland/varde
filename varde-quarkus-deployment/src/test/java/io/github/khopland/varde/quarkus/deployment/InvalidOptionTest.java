package io.github.khopland.varde.quarkus.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.quarkus.VardeTask;

import io.quarkus.test.QuarkusExtensionTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** A duration that can't be read fails the start. */
class InvalidOptionTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .assertException(error -> assertThat(error).hasStackTraceContaining("has a @VardeTask that can't be used"));

    static class Jobs {
        @VardeTask(name = "job", executionTimeout = "soon")
        void run() {}
    }

    @Test
    void theApplicationFails() {
        throw new AssertionError("The application started");
    }
}

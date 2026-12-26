package io.github.khopland.varde.quarkus.deployment;

import static org.assertj.core.api.Assertions.assertThat;


import io.quarkus.test.QuarkusExtensionTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** A dashboard that nobody could use fails the start. */
class UnprotectedUiTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.varde.ui.enabled", "true")
        .overrideConfigKey("quarkus.security.users.embedded.enabled", "false")
        .assertException(error -> assertThat(error).hasStackTraceContaining("nobody can sign in to it"));

    @Test
    void theApplicationFails() {
        throw new AssertionError("The application started");
    }
}

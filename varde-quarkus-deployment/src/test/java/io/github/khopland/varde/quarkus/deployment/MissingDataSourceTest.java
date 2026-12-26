package io.github.khopland.varde.quarkus.deployment;

import static org.assertj.core.api.Assertions.assertThat;


import io.quarkus.test.QuarkusExtensionTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** A data source that is not there fails the build. */
class MissingDataSourceTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.varde.data-source", "queue")
        .assertException(error -> assertThat(error).hasStackTraceContaining("Varde needs the data source queue, which this application"));

    @Test
    void theApplicationFails() {
        throw new AssertionError("The application started");
    }
}

package io.github.khopland.varde.quarkus.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.quarkus.VardeTask;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** {@code quarkus.varde.enabled=false} leaves Varde out. */
class DisabledTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with().overrideConfigKey("quarkus.varde.enabled", "false");

    static class Jobs {
        @VardeTask
        void withoutAName() {}
    }

    @Inject
    Instance<Varde> varde;

    @Test
    void thereIsNoVarde() {
        assertThat(varde.isUnsatisfied()).isTrue();
    }
}

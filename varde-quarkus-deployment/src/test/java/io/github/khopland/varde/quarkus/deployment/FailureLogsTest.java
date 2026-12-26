package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.await;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.quarkus.VardeTask;

import io.quarkus.logging.Log;
import io.quarkus.test.QuarkusExtensionTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** What a task logs is kept with an attempt that fails. */
class FailureLogsTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideRuntimeConfigKey("quarkus.varde.failure-logs.enabled", "true")
        .overrideRuntimeConfigKey("quarkus.varde.failure-logs.max-lines", "2")
        .overrideRuntimeConfigKey("quarkus.varde.failure-logs.mask", "card \\\\d+");

    static class Payments {
        @VardeTask(name = "payment", maxAttempts = 1)
        void pay(String payment) {
            Log.info("is left out");
            Log.infof("charging card %d", 4711);
            Log.warn("no answer", new IllegalStateException("timeout"));
            throw new IllegalArgumentException("fails");
        }
    }

    @Inject
    Varde varde;

    @Test
    void theLastLinesAreKept() {
        long task = varde.push(TopicRef.of("payment", String.class), "p-1", "p-1").taskId();
        await("the dead letter", () -> !varde.admin().topic("payment").deadLetters(1).isEmpty());
        List<VardeAdmin.LogLine> lines = varde.admin().attemptErrors(task).getFirst().logs();
        assertThat(lines).extracting(VardeAdmin.LogLine::level).containsExactly("INFO", "WARN");
        assertThat(lines.getFirst().message()).startsWith("charging ").doesNotContain("4711");
        assertThat(lines.getLast().message()).isEqualTo("no answer\njava.lang.IllegalStateException: timeout");
    }
}

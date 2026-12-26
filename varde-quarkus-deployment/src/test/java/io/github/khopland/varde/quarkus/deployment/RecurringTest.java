package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.await;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.quarkus.VardeScheduled;
import io.github.khopland.varde.quarkus.VardeTask;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** {@link VardeScheduled} methods and {@link RecurringSchedule} beans. */
class RecurringTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideRuntimeConfigKey("report.cron", "0 7 * * 1-5")
        .overrideRuntimeConfigKey("quarkus.varde.recurring.prune-unregistered", "true");

    static final List<String> SEEN = new CopyOnWriteArrayList<>();

    static class Jobs {
        @VardeScheduled(fixedRate = "50ms")
        void sendOften(Task<Void> task) {
            SEEN.add("often");
        }

        @VardeScheduled(name = "report", cron = "${report.cron}", zone = "Europe/Oslo")
        void report() {}

        @VardeTask(name = "from-bean")
        void fromBean(String payload) {
            SEEN.add(payload);
        }

        @Produces
        @Singleton
        RecurringSchedule<String> schedule() {
            return new RecurringSchedule<>("bean-schedule", "from-bean", TypeRef.of(String.class), "bean", "hello",
                Map.of(), null, Duration.ofMillis(50), ZoneOffset.UTC);
        }
    }

    @Inject
    VardeScheduler scheduler;

    @Test
    void schedulesRunAndHaveTheirNames() {
        await(SEEN, () -> SEEN.containsAll(List.of("often", "hello")));
        assertThat(scheduler.list()).extracting(Object::toString).anyMatch(s -> s.contains("jobs.send-often"))
            .anyMatch(s -> s.contains("report") && s.contains("Europe/Oslo")).anyMatch(s -> s.contains("bean-schedule"));
    }
}

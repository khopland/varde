package io.github.khopland.varde.spring.test;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicHandlers;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.ui.VardeUiServer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.test.annotation.DirtiesContext;

/**
 * Everything works again after its application context stopped and started. Spring does that to a cached test context
 * when another test class has used a different one in between.
 */
@SpringBootTest(classes = ContextRestartTest.App.class, properties = {
    "varde.ui.enabled=true", "varde.ui.port=0", "varde.ui.token=secret", "spring.main.web-application-type=none"
})
@VardeTest
@DirtiesContext
class ContextRestartTest {

    /** What has run, by kind. */
    static final Set<String> RAN = ConcurrentHashMap.newKeySet();

    @VardeName("restart-task")
    interface RestartTopic extends TopicSpec<String> {}

    @SpringBootApplication
    static class App {
        @Bean
        TopicHandlers handlers() {
            return TopicHandlers.of(TopicHandler.forTopic(RestartTopic.class, task -> {
                RAN.add(task.payload());
                return Decision.success();
            }));
        }

        @Bean
        RecurringSchedule<String> schedule() {
            return RecurringSchedule.fixedRate("restart-schedule", RestartTopic.class, "scheduled", "schedule", Duration.ofMillis(200));
        }

    }

    @Autowired Varde varde;
    @Autowired VardeUiServer ui;
    @Autowired ConfigurableApplicationContext context;

    @Test
    void everythingRunsAgain() throws Exception {
        for (int run = 1; run <= 3; run++) {
            if (run > 1) {
                context.stop();
                assertThat(varde.isRunning()).isFalse();
                context.start();
            }
            RAN.clear();
            varde.push(RestartTopic.class, "k" + run, "task");
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (!RAN.containsAll(Set.of("task", "schedule"))) {
                assertThat(System.nanoTime()).as("start %d: only %s ran", run, RAN).isLessThan(deadline);
                Thread.sleep(10);
            }
            assertThat(varde.isHealthy()).isTrue();
            assertThat(dashboard()).isEqualTo(200);
        }
    }

    private int dashboard() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + ui.port() + "/api/health"))
                .header("Authorization", "Bearer secret").build(), HttpResponse.BodyHandlers.discarding()).statusCode();
        }
    }
}

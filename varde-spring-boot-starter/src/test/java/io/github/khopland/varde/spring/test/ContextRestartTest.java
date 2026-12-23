package io.github.khopland.varde.spring.test;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicHandlers;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.ui.VardeUiServer;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowHandler;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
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

    static class RestartWorkflow implements WorkflowHandler<String, String> {
        @Override
        public Workflow<String, String> workflow(Workflow.Builder<String, String> steps) {
            return steps.doStep("run", (_, _) -> RAN.add("workflow")).returns((run, _) -> run.input());
        }
    }

    /** Always has one more entry. */
    @VardeName("restart-feed")
    static class RestartFeed implements FeedHandler<Long> {
        @Override
        public FeedSource source() {
            return new CursorSource<Long, Long>() {
                @Override
                public CursorCodec<Long> cursors() {
                    return CursorCodec.number();
                }

                @Override
                public Long beginning(String partition) {
                    return 0L;
                }

                @Override
                public Page<Long, Long> read(String partition, Long cursor, int max) {
                    return Page.last(List.of(cursor + 1), cursor + 1);
                }
            };
        }

        @Override
        public void configure(io.github.khopland.varde.feed.FeedOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(100));
        }

        @Override
        public void onEntry(Long entry, FeedContext ctx) {
            RAN.add("feed");
        }
    }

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

        @Bean
        RestartWorkflow restartWorkflow() {
            return new RestartWorkflow();
        }

        @Bean
        RestartFeed restartFeed() {
            return new RestartFeed();
        }
    }

    @Autowired Varde varde;
    @Autowired VardeWorkflows workflows;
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
            workflows.start(RestartWorkflow.class, "w" + run, "x");
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (!RAN.containsAll(Set.of("task", "schedule", "workflow", "feed"))) {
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

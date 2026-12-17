package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.crypto.EncryptedTopicHandler;
import io.github.khopland.varde.crypto.VardeCrypto;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.flow.Flow;
import io.github.khopland.varde.flow.RunHandle;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.VoidWorkflowHandler;
import io.github.khopland.varde.flow.WorkflowHandler;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies zero-circular-dependency Spring Boot auto-discovery for the Handler-Class SPI:
 * {@link TopicHandler}, {@link KeyTopicHandler}, {@link BatchTopicHandler}, {@link FeedHandler},
 * {@link WorkflowHandler}, {@link VoidWorkflowHandler}, YAML defaults/overrides across topics,
 * feeds, and workflows, and fail-fast when an {@link EncryptedTopicHandler} bean exists without
 * {@link VardeCrypto}.
 */
@SpringBootTest(
    classes = VardeBindingAutoConfigTest.TestApp.class,
    properties = {
        "varde.heartbeat-interval=250ms",
        "varde.node-lease=2s",
        "varde.defaults.concurrency=3",
        "varde.defaults.poll-interval=25ms",
        "varde.topics.audit-log.concurrency=1",
        "varde.topics.audit-log.batch-size=4",
        "varde.feed.defaults.poll-interval=30s",
        "varde.feed.feeds.spring-items.page-size=15",
        "varde.flow.defaults.retention=14d",
        "varde.flow.workflows.spring-greet.concurrency=2"
    }
)
@VardeTest
@DirtiesContext
class VardeBindingAutoConfigTest {

    @Autowired
    Varde varde;

    @Autowired
    VardeFeeds feeds;

    @Autowired
    VardeFlows flows;

    @Autowired
    FakeRepo repo;

    @Autowired
    AuditLogHandler auditLogHandler;

    @Autowired
    BatchReportHandler batchReportHandler;

    @Autowired
    SpringNotifyWorkflow notifyWorkflow;

    @Autowired
    VardeTester tester;

    @Test
    void autoDiscoversTopicKeyAndBatchHandlersWithoutCircularDependency() {
        repo.submitApplication("part-100");
        tester.drain(SkattekortHandler.class);
        tester.drain(AuditLogHandler.class);

        assertThat(repo.processed()).contains("part-100");
        assertThat(auditLogHandler.events()).contains("part-100:done");

        varde.push(TaskDraft.of(BatchReportHandler.class, "r1", "alpha"));
        varde.push(TaskDraft.of(BatchReportHandler.class, "r2", "beta"));
        tester.drain(BatchReportHandler.class);

        assertThat(batchReportHandler.handled()).contains("alpha", "beta");
    }

    @Test
    void autoDiscoversFeedHandlerAndWorkflowHandlers() throws Exception {
        RunHandle<String> greet = flows.start(SpringGreetWorkflow.class, "req-1", "world");
        assertThat(greet.await(Duration.ofSeconds(10))).isEqualTo("hello world");

        RunHandle<Void> notify = flows.start(SpringNotifyWorkflow.class, "n-1", "ping");
        notify.await(Duration.ofSeconds(10));
        assertThat(notifyWorkflow.received()).contains("ping");

        assertThat(feeds.isRegistered("spring-items")).isTrue();
        // The feed already polled at startup, and the per-test reset may have removed what it pushed: start over
        feeds.of(SpringItemsFeed.class).resetAndRestart();
        tester.awaitIdle();
        tester.drain(SkattekortHandler.class);
        tester.drain(AuditLogHandler.class);
        assertThat(repo.processed()).contains("feed-item-1");
    }

    @Test
    void appliesDefaultsAndPerTopicFeedAndWorkflowYamlOverrides() {
        VardeEngine engine = (VardeEngine) varde;

        // SkattekortHandler inherits global varde.defaults.*
        TopicOptions skattekortOpts = engine.registeredTopicOptions("skattekort");
        assertThat(skattekortOpts).isNotNull();
        assertThat(skattekortOpts.concurrency()).isEqualTo(3);
        assertThat(skattekortOpts.pollInterval()).isEqualTo(Duration.ofMillis(25));

        // AuditLogHandler overrides concurrency in code (5), then varde.topics.audit-log.* wins (1, batch-size 4)
        TopicOptions auditOpts = engine.registeredTopicOptions("audit-log");
        assertThat(auditOpts).isNotNull();
        assertThat(auditOpts.concurrency()).isEqualTo(1);
        assertThat(auditOpts.batchSize()).isEqualTo(4);
        assertThat(auditOpts.pollInterval()).isEqualTo(Duration.ofMillis(25));

        // Feed inherits varde.feed.defaults.poll-interval and applies varde.feed.feeds.spring-items.page-size
        Feed<?> itemsFeed = feeds.feeds().stream()
            .filter(f -> f.name().equals("spring-items"))
            .findFirst()
            .orElseThrow();
        assertThat(itemsFeed.pollInterval()).isEqualTo(Duration.ofSeconds(30));
        assertThat(itemsFeed.pageSize()).isEqualTo(15);

        // Workflow driver topic reflects varde.flow.workflows.spring-greet.concurrency=2
        TopicOptions greetDriverOpts = engine.registeredTopicOptions("flow.spring-greet");
        assertThat(greetDriverOpts).isNotNull();
        assertThat(greetDriverOpts.concurrency()).isEqualTo(2);
    }

    @Test
    void failsFastWhenEncryptedTopicHandlerBeanExistsWithoutVardeCrypto() {
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeAutoConfiguration.class,
                VardeCryptoAutoConfiguration.class
            ))
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
            .withBean(SecretNoteHandler.class, SecretNoteHandler::new)
            .withPropertyValues("varde.auto-start=false")
            .run(ctx -> {
                assertThat(ctx).hasFailed();
                assertThat(ctx).getFailure()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("requires a VardeCrypto bean");
            });
    }

    /** Producer repository depending on {@link Varde} — zero dependency on handler beans. */
    static final class FakeRepo {
        private final Varde varde;
        private final List<String> processed = new CopyOnWriteArrayList<>();

        FakeRepo(Varde varde) {
            this.varde = varde;
        }

        void submitApplication(String partsnummer) {
            varde.push(TaskDraft.of(SkattekortHandler.class, partsnummer));
        }

        void markProcessed(String partsnummer) {
            processed.add(partsnummer);
        }

        List<String> processed() {
            return processed;
        }
    }

    /** Key-only handler injecting BOTH {@link Varde} and {@link FakeRepo} with zero circular dependency. */
    @VardeName("skattekort")
    static final class SkattekortHandler implements KeyTopicHandler {
        private final Varde varde;
        private final FakeRepo repo;

        SkattekortHandler(Varde varde, FakeRepo repo) {
            this.varde = varde;
            this.repo = repo;
        }

        @Override
        public Decision handle(String identifier) {
            repo.markProcessed(identifier);
            varde.push(AuditLogHandler.class, identifier, identifier + ":done");
            return Decision.success();
        }
    }

    @VardeName("audit-log")
    static final class AuditLogHandler implements TopicHandler<String> {
        private final List<String> events = new CopyOnWriteArrayList<>();

        @Override
        public void configure(TopicOptions.Builder options) {
            // Overridden to 1 by varde.topics.audit-log.concurrency=1
            options.concurrency(5);
        }

        @Override
        public Decision handle(Task<String> task) {
            events.add(task.payload());
            return Decision.success();
        }

        List<String> events() {
            return events;
        }
    }

    @VardeName("batch-report")
    static final class BatchReportHandler implements BatchTopicHandler<String> {
        private final List<String> handled = new CopyOnWriteArrayList<>();

        @Override
        public Map<Long, Decision> handle(List<Task<String>> batch) {
            Map<Long, Decision> decisions = new LinkedHashMap<>(batch.size());
            for (Task<String> task : batch) {
                handled.add(task.payload());
                decisions.put(task.id(), Decision.success());
            }
            return decisions;
        }

        List<String> handled() {
            return handled;
        }
    }

    @VardeName("spring-items")
    static final class SpringItemsFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return new CursorSource<String, String>() {
                @Override
                public CursorCodec<String> cursors() {
                    return CursorCodec.text();
                }

                @Override
                public String beginning(String partition) {
                    return "0";
                }

                @Override
                public Page<String, String> read(String partition, String cursor, int max) {
                    if ("0".equals(cursor)) {
                        return Page.last(List.of("feed-item-1"), "1");
                    }
                    return Page.empty(cursor);
                }
            };
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(SkattekortHandler.class, entry);
        }
    }

    @VardeName("spring-greet")
    static final class SpringGreetWorkflow implements WorkflowHandler<String, String> {
        @Override
        public String run(Flow flow, String input) {
            return "hello " + input;
        }
    }

    @VardeName("spring-notify")
    static final class SpringNotifyWorkflow implements VoidWorkflowHandler<String> {
        private final List<String> received = new CopyOnWriteArrayList<>();

        @Override
        public void execute(Flow flow, String input) throws Exception {
            flow.step("record", () -> received.add(input));
        }

        List<String> received() {
            return received;
        }
    }

    @VardeName("secret-notes")
    static final class SecretNoteHandler implements EncryptedTopicHandler<String> {
        @Override
        public Decision handle(VardeCrypto.DecryptedTask<String> task) {
            return Decision.success();
        }
    }

    @SpringBootApplication
    static class TestApp {

        @Bean
        FakeRepo fakeRepo(Varde varde) {
            return new FakeRepo(varde);
        }

        @Bean
        SkattekortHandler skattekortHandler(Varde varde, FakeRepo repo) {
            return new SkattekortHandler(varde, repo);
        }

        @Bean
        AuditLogHandler auditLogHandler() {
            return new AuditLogHandler();
        }

        @Bean
        BatchReportHandler batchReportHandler() {
            return new BatchReportHandler();
        }

        @Bean
        SpringItemsFeed springItemsFeed() {
            return new SpringItemsFeed();
        }

        @Bean
        SpringGreetWorkflow springGreetWorkflow() {
            return new SpringGreetWorkflow();
        }

        @Bean
        SpringNotifyWorkflow springNotifyWorkflow() {
            return new SpringNotifyWorkflow();
        }
    }
}

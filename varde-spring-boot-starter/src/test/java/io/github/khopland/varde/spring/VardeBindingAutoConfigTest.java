package io.github.khopland.varde.spring;

import java.time.Duration;
import java.time.Year;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopic;
import io.github.khopland.varde.KeyTopicFamily;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeBinding;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.FeedHandle;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.flow.RunHandle;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.Workflow;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Lazy;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies zero-circular-dependency Spring Boot wiring of v2 {@link Topic}, {@link KeyTopic},
 * {@link KeyTopicFamily}, {@link Workflow}, and {@link FeedHandle} handles via {@link VardeBinding}
 * beans auto-collected by {@link VardeLifecycle}.
 */
@SpringBootTest(
    classes = VardeBindingAutoConfigTest.TestApp.class,
    properties = {
        "varde.heartbeat-interval=250ms",
        "varde.node-lease=2s",
        "varde.manage-partitions=false"
    }
)
@VardeTest
@DirtiesContext
class VardeBindingAutoConfigTest {

    @Autowired
    FakeRepo repo;

    @Autowired
    KeyTopic skattekortTopic;

    @Autowired
    Topic<String> auditTopic;

    @Autowired
    KeyTopicFamily<Year> yearlyArchive;

    @Autowired
    Workflow<String, String> greetingWorkflow;

    @Autowired
    FeedHandle<String> itemsFeed;

    @Autowired
    VardeTester tester;

    @Autowired
    TestApp app;

    @Test
    void wiresRepoTopicAndHandlerWithoutCircularDependencies() {
        repo.submitApplication("part-100");
        tester.drain(skattekortTopic.ref());
        tester.drain(auditTopic.ref());

        assertThat(repo.processed()).contains("part-100");
        assertThat(app.auditEvents()).contains("part-100:done");
        assertThat(app.lazyBindingMounted().get()).isTrue();
    }

    @Test
    void wiresTopicFamilyAndSupportsRuntimeActivation() {
        yearlyArchive.at(Year.of(2025)).push("doc-1");
        tester.drain(yearlyArchive.ref(Year.of(2025)));
        assertThat(app.archived()).contains("2025:doc-1");

        yearlyArchive.activate(Year.of(2026));
        assertThat(yearlyArchive.activeKeys()).contains(Year.of(2025), Year.of(2026));
        yearlyArchive.at(Year.of(2026)).push("doc-2");
        tester.drain(yearlyArchive.ref(Year.of(2026)));
        assertThat(app.archived()).contains("2026:doc-2");
    }

    @Test
    void wiresWorkflowAndFeedHandleBindingsCleanly() throws Exception {
        RunHandle<String> run = greetingWorkflow.start("req-1", "world");
        assertThat(run.await(Duration.ofSeconds(10))).isEqualTo("hello world");

        assertThat(itemsFeed.isMounted()).isTrue();
        itemsFeed.pollNow();
        tester.drain(skattekortTopic);
        tester.drain(auditTopic);
        assertThat(repo.processed()).contains("feed-item-1");
    }

    /** Producer repository depending on a {@link KeyTopic} handle — zero dependency on handler beans. */
    static final class FakeRepo {
        private final KeyTopic skattekort;
        private final List<String> processed = new CopyOnWriteArrayList<>();

        FakeRepo(KeyTopic skattekort) {
            this.skattekort = skattekort;
        }

        void submitApplication(String partsnummer) {
            skattekort.push(partsnummer);
        }

        void markProcessed(String partsnummer) {
            processed.add(partsnummer);
        }

        List<String> processed() {
            return processed;
        }
    }

    @SpringBootApplication
    static class TestApp {

        private final List<String> auditEvents = new CopyOnWriteArrayList<>();
        private final List<String> archived = new CopyOnWriteArrayList<>();
        private final AtomicBoolean lazyBindingMounted = new AtomicBoolean();
        private final AtomicInteger closedCount = new AtomicInteger();

        List<String> auditEvents() {
            return auditEvents;
        }

        List<String> archived() {
            return archived;
        }

        AtomicBoolean lazyBindingMounted() {
            return lazyBindingMounted;
        }

        @Bean
        KeyTopic skattekortTopic(Varde varde) {
            return varde.keyTopic("skattekort", TopicOptions.builder()
                .concurrency(2)
                .pollInterval(Duration.ofMillis(20))
                .build());
        }

        @Bean
        Topic<String> auditTopic(Varde varde) {
            return varde.topic("audit-log", String.class, TopicOptions.builder()
                .concurrency(1)
                .pollInterval(Duration.ofMillis(20))
                .build());
        }

        @Bean
        KeyTopicFamily<Year> yearlyArchive(Varde varde) {
            return varde.yearlyKeyTopic("yearly-archive")
                .options(TopicOptions.builder().concurrency(1).pollInterval(Duration.ofMillis(20)).build())
                .keys(Year.of(2025));
        }

        @Bean
        FakeRepo fakeRepo(KeyTopic skattekortTopic) {
            return new FakeRepo(skattekortTopic);
        }

        @Bean
        Workflow<String, String> greetingWorkflow(VardeFlows flows) {
            return flows.workflow("spring-greet", String.class, String.class);
        }

        // Handler bindings inject BOTH topic handles and FakeRepo — zero circular dependency!
        @Bean
        VardeBinding skattekortBindings(
            KeyTopic skattekortTopic,
            Topic<String> auditTopic,
            KeyTopicFamily<Year> yearlyArchive,
            FakeRepo repo
        ) {
            VardeBinding skattekort = skattekortTopic.handle(task -> {
                String key = task.identifier();
                repo.markProcessed(key);
                auditTopic.push(key, key + ":done"); // TopicScope staged push
                return Decision.success();
            });
            VardeBinding audit = auditTopic.handle(task -> {
                auditEvents.add(task.payload());
                return Decision.success();
            });
            VardeBinding archive = yearlyArchive.handle((year, task) -> {
                archived.add(year + ":" + task.identifier());
                return Decision.success();
            });
            return VardeBinding.of(skattekort, audit, archive);
        }

        @Bean
        VardeBinding greetingWorkflowBinding(Workflow<String, String> greetingWorkflow) {
            return greetingWorkflow.handle((flow, input) -> "hello " + input);
        }

        // FeedHandle implements VardeBinding — auto-collected by VardeLifecycle!
        @Bean
        FeedHandle<String> itemsFeed(VardeFeeds feeds, KeyTopic skattekortTopic) {
            CursorSource<String, String> source = new CursorSource<>() {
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
            return feeds.mount(Feed.of("spring-items", source)
                .to(skattekortTopic, id -> id)
                .pollInterval(Duration.ofSeconds(30)));
        }

        // Even a @Lazy VardeBinding is materialized by VardeLifecycle before Varde starts
        @Bean
        @Lazy
        VardeBinding lazyLifecycleBinding() {
            lazyBindingMounted.set(true);
            return closedCount::incrementAndGet;
        }
    }
}

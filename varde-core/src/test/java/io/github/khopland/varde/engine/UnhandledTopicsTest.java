package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeHealth.IssueKind;
import io.github.khopland.varde.VardeHealth.TopicIssue;
import io.github.khopland.varde.extension.InternalTopic;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Tasks that wait for a handler that no node has, such as after a handler was renamed. */
class UnhandledTopicsTest {

    private static final String WARNING = "Tasks wait on topics that no running node handles: ";

    private HikariDataSource ds;

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(6);
    }

    @AfterEach
    void closePool() {
        ds.close();
    }

    private VardeEngine node(TopicOptions options, String... topics) {
        Varde.Builder builder = Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false);
        for (String topic : topics) {
            builder.internalTopic(InternalTopic.of(topic, TestDb.STRING, options, _ -> Decision.success()));
        }
        return (VardeEngine) builder.build();
    }

    /** As if the tasks had been pushed a while ago. */
    private void age(String interval) throws SQLException {
        TestDb.update(ds, "UPDATE varde.run_queue SET run_at = run_at - interval '" + interval + "'");
    }

    @ParameterizedTest
    @EnumSource(Ordering.class)
    void warnsOnceAtStartAndIsDegradedAfterAMinute(Ordering ordering) throws Exception {
        TopicOptions options = TopicOptions.builder().ordering(ordering).build();
        List<Long> tasks = TestDb.seed(ds, "old-name", options, "a", "b");
        try (CapturedLog log = new CapturedLog(); VardeEngine varde = node(options, "new-name")) {
            varde.start();
            assertThat(log.lines(WARNING)).singleElement().asString().contains("WARN", "\"old-name\" (2). ", "@VardeName");
            assertThat(varde.health().status()).as("its node may be on its way up").isEqualTo(VardeHealth.Status.UP);

            age("61 seconds");
            assertThat(varde.health().status()).isEqualTo(VardeHealth.Status.DEGRADED);
            assertThat(varde.health().topicIssues()).containsExactly(
                new TopicIssue("old-name", IssueKind.NO_HANDLER, "2 tasks wait, but no running node handles this topic"));
            varde.unhandled.warn(true);
            assertThat(log.lines(WARNING)).hasSize(1);
            varde.unhandled.warn(false);
            assertThat(log.lines(WARNING)).as("a node that starts again says it again").hasSize(2);

            try (VardeEngine other = node(options, "old-name")) {
                other.start();
                assertThat(varde.health().topicIssues()).isEmpty();
                TestDb.await(() -> varde.admin().topic("old-name").stats().ready() == 0);
                varde.unhandled.warn(true);
                // Claimed is not enough: a node that closes gives back what it has not started
                TestDb.await(() -> tasks.stream().allMatch(id -> varde.admin().find(id).isEmpty()));
            }
            TestDb.seed(ds, "old-name", options, "c");
            varde.unhandled.warn(true);
            assertThat(log.lines(WARNING)).as("too early to tell").hasSize(2);
            age("61 seconds");
            varde.unhandled.warn(true);
            assertThat(log.lines(WARNING, "\"old-name\" (1). ")).as("again, because it was handled in between").hasSize(1);
        }
    }

    @Test
    void aNodeThatDiedOrStoppedHandlesNothing() throws Exception {
        try (VardeEngine varde = node(TopicOptions.defaults(), "other"); VardeEngine handles = node(TopicOptions.defaults(), "topic")) {
            handles.start();
            handles.admin().topic("topic").pause();
            TestDb.seed(ds, "topic", TopicOptions.defaults(), "k");
            varde.start();
            age("61 seconds");
            assertThat(varde.health().topicIssues()).as("whoever paused it knows").isEmpty();

            // In this order, since a node that is alive runs the task as soon as the topic is not paused
            TestDb.update(ds, "UPDATE varde.node SET expires_at = now() - interval '1 second' WHERE id = " + handles.lease.id);
            TestDb.update(ds, "UPDATE varde.topic SET paused_at = NULL");
            assertThat(varde.health().topicIssues()).extracting(TopicIssue::topic).containsExactly("topic");
        }
    }

    @Test
    void aTopicIsAProblemAfterAMinute() {
        assertThat(new UnhandledTopics.Unhandled("topic", 1, Duration.ofMillis(59_999)).isProblem()).isFalse();
        assertThat(new UnhandledTopics.Unhandled("topic", 1, Duration.ofMinutes(1)).isProblem()).isTrue();
    }

    @Test
    void countsNoFurtherThanItNeedsTo() throws Exception {
        String[] keys = new String[UnhandledTopics.MOST + 1];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = "k" + i;
        }
        TestDb.seed(ds, "many", TopicOptions.defaults(), keys);
        try (CapturedLog log = new CapturedLog(); VardeEngine varde = node(TopicOptions.defaults())) {
            varde.start();
            assertThat(log.lines(WARNING, "\"many\" (1000 or more). ")).hasSize(1);
        }
    }
}

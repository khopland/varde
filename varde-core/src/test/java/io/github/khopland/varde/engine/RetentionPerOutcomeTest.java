package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeSetupException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** How long finished tasks and dead letters are kept. */
class RetentionPerOutcomeTest {

    @Test
    void retentionValueRules() {
        Retention defaults = Retention.defaults();
        assertThat(defaults.succeeded()).isEqualTo(Duration.ZERO);
        assertThat(defaults.discarded()).isEqualTo(Duration.ofDays(7));
        assertThat(defaults.deadLetters()).isNull();
        assertThat(TopicOptions.defaults().retention()).isEqualTo(defaults);

        Retention r = Retention.allOutcomes(Duration.ofDays(3))
            .withDiscarded(Duration.ofDays(30))
            .withDeadLetters(Duration.ofDays(90));
        assertThat(r.of(TaskOutcome.SUCCEEDED)).isEqualTo(Duration.ofDays(3));
        assertThat(r.of(TaskOutcome.DISCARDED)).isEqualTo(Duration.ofDays(30));
        assertThat(r.longestOutcome()).isEqualTo(Duration.ofDays(30));
        assertThat(r.withDeadLetters(null).deadLetters()).isNull();

        // The builder shorthand only touches succeeded
        assertThat(TopicOptions.builder().succeededRetentionDays(2).build().retention())
            .isEqualTo(defaults.withSucceeded(Duration.ofDays(2)));

        assertThat(defaults.withSucceeded(Duration.ZERO).succeeded()).isEqualTo(Duration.ZERO);
        assertThat(Retention.none().longestOutcome()).isEqualTo(Duration.ZERO);

        assertThatThrownBy(() -> defaults.withSucceeded(Duration.ofHours(12)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("whole days");
        assertThatThrownBy(() -> defaults.withFiltered(Duration.ofHours(36)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("whole days");
        assertThatThrownBy(() -> defaults.withDeadLetters(Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void eachOutcomeOfEachTopicHasItsOwnRetention() throws Exception {
        try (HikariDataSource ds = TestDb.create(4)) {
            VardeEngine engine = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).build();
            Retention days2 = Retention.allOutcomes(Duration.ofDays(2));
            try (Connection conn = ds.getConnection()) {
                int first = engine.topicStore.ensure(conn, "first", options(days2.withFiltered(Duration.ofDays(10)).withDeadLetters(Duration.ofDays(3))));
                int second = engine.topicStore.ensure(conn, "second", options(Retention.allOutcomes(Duration.ofDays(15))));
                finished(ds, 1, first, Codes.of(TaskOutcome.SUCCEEDED), 5);
                finished(ds, 2, first, Codes.of(TaskOutcome.SUCCEEDED), 1);
                finished(ds, 3, first, Codes.of(TaskOutcome.FILTERED), 5);
                finished(ds, 4, first, Codes.of(TaskOutcome.CANCELLED), 5);
                finished(ds, 5, first, TaskStore.DEAD, 5);
                finished(ds, 6, first, TaskStore.DEAD, 1);
                finished(ds, 7, second, Codes.of(TaskOutcome.SUCCEEDED), 5);
                finished(ds, 8, second, TaskStore.DEAD, 400);

                assertThatThrownBy(() -> engine.topicStore.ensure(conn, "first", options(days2)))
                    .as("a change needs a higher settings version").isInstanceOf(VardeSetupException.class).hasMessageContaining("retention");
            }
            assertThat(engine.purgeOnce()).isEqualTo(3);
            assertThat(TestDb.query(ds, "SELECT count(*) FILTER (WHERE task_id IN (2, 3, 6, 7, 8)) * 10 + count(*) FROM varde.task_outcome"))
                .isEqualTo(55);
        }
    }

    @Test
    void anEndlessRetentionKeepsNoOtherTopicFromBeingPurged() throws Exception {
        Retention endless = Retention.allOutcomes(Duration.ofDays(Integer.MAX_VALUE)).withDeadLetters(Duration.ofDays(Integer.MAX_VALUE));
        try (HikariDataSource ds = TestDb.create(4)) {
            VardeEngine engine = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).build();
            try (Connection conn = ds.getConnection()) {
                int kept = engine.topicStore.ensure(conn, "kept", options(endless));
                int purged = engine.topicStore.ensure(conn, "purged", options(Retention.allOutcomes(Duration.ofDays(1))));
                finished(ds, 1, kept, Codes.of(TaskOutcome.SUCCEEDED), 5);
                finished(ds, 2, kept, TaskStore.DEAD, 5);
                finished(ds, 3, purged, Codes.of(TaskOutcome.SUCCEEDED), 5);
            }
            assertThat(engine.purgeOnce()).isEqualTo(1);
            assertThat(TestDb.query(ds, "SELECT sum(task_id) FROM varde.task_outcome")).isEqualTo(3);
        }
        assertThatThrownBy(() -> Retention.allOutcomes(Duration.ofDays(Integer.MAX_VALUE + 1L)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at most 2147483647 days");
    }

    @Test
    void theDatabaseKnowsAllOfThem() throws Exception {
        Retention retention = Retention.defaults()
            .withSucceeded(Duration.ofDays(1))
            .withFiltered(Duration.ofDays(2))
            .withCancelled(Duration.ofDays(3))
            .withExpired(Duration.ofDays(4))
            .withDiscarded(Duration.ofDays(5))
            .withDeadLetters(Duration.ofDays(6));
        try (HikariDataSource ds = TestDb.create(2); Connection conn = ds.getConnection()) {
            VardeEngine engine = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).build();
            int topic = engine.topicStore.ensure(conn, "mail", options(retention).toBuilder().settingsVersion(2).build());
            assertThat(TestDb.query(ds, "SELECT (settings->>'succeeded_retention_days' || (settings->>'filtered_retention_days')"
                + " || (settings->>'cancelled_retention_days') || (settings->>'expired_retention_days')"
                + " || (settings->>'discarded_retention_days') || (settings->>'dead_letter_retention_days'))::int"
                + " FROM varde.topic WHERE id = " + topic)).isEqualTo(123_456);
            for (int version : new int[] {1, 2, 3}) {
                assertThat(engine.topicStore.ensure(conn, "mail", options(retention).toBuilder().settingsVersion(version).build()))
                    .as("settings version %d", version).isEqualTo(topic);
            }
        }
    }

    private static TopicOptions options(Retention retention) {
        return TopicOptions.builder().retention(retention).build();
    }

    private static void finished(HikariDataSource ds, int id, int topic, int outcome, int daysAgo) throws SQLException {
        TestDb.update(ds, "INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, identifier, outcome, claims,"
            + " failures, content_type) SELECT " + id + ", t.at, t.at, " + topic + ", 'k', " + outcome + ", 1, 0, 'text'"
            + " FROM (SELECT now() - interval '" + daysAgo + " days 1 minute' AS at) t");
    }
}

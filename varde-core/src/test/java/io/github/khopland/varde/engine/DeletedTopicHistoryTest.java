package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.DeletedTopic;
import io.github.khopland.varde.extension.TopicExtension;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The finished tasks of a deleted topic go too, even if the node that deletes them stops halfway. */
class DeletedTopicHistoryTest {

    @Test
    void aNodeThatStartsDeletesWhatAnInterruptedDeletionLeft() throws Exception {
        try (HikariDataSource ds = TestDb.create(6)) {
            JdbcProbe network = new JdbcProbe();
            try (Varde admin = node(network.wrap(ds))) {
                admin.start();
                TestDb.seed(ds, "gone", TopicOptions.defaults());
                TestDb.seed(ds, "kept", TopicOptions.defaults());
                finish(ds, "gone", 12_000);
                finish(ds, "kept", 10);

                AtomicInteger pieces = new AtomicInteger();
                network.before = sql -> {
                    if (sql.contains("DELETE FROM varde.task_outcome") && pieces.incrementAndGet() > 1) {
                        throw new SQLException("simulated crash", "XX000");
                    }
                };
                assertThatThrownBy(() -> admin.admin().topic("gone").delete()).hasStackTraceContaining("simulated crash");
                assertThat(admin.admin().topic("gone").delete()).as("there is no such topic any more").isEmpty();
                assertThat(count(ds, "")).as("one piece of 5,000 was deleted").isEqualTo(7_010);
            }
            try (Varde next = node(ds)) {
                next.start();
                TestDb.await(() -> count(ds, "") == 10);
                assertThat(count(ds, "WHERE topic_id = (SELECT id FROM varde.topic WHERE name = 'kept')")).isEqualTo(10);
            }
        }
    }

    @Test
    void aNodeThatStartsMeanwhileLeavesTheTasksToTheDeletionThatCountsThem() throws Exception {
        try (HikariDataSource ds = TestDb.create(6)) {
            JdbcProbe network = new JdbcProbe();
            try (Varde admin = node(network.wrap(ds)); VardeEngine next = (VardeEngine) node(ds)) {
                admin.start();
                TestDb.seed(ds, "gone", TopicOptions.defaults());
                finish(ds, "gone", 3);

                AtomicInteger sweeps = new AtomicInteger();
                network.before = sql -> {
                    if (sql.contains("DELETE FROM varde.task_outcome") && sweeps.getAndIncrement() == 0) {
                        next.housekeeper.sweep(); // the first thing a node does
                    }
                };
                assertThat(admin.admin().topic("gone").delete()).contains(new DeletedTopic("gone", 3, 0));
                assertThat(sweeps).hasPositiveValue();
                assertThat(count(ds, "")).isZero();
            }
        }
    }

    /** So its own tables always match the topics that there are. */
    @Test
    void anExtensionCleansUpInTheTransactionThatDeletesTheTopic() throws Exception {
        AtomicInteger deleted = new AtomicInteger();
        AtomicBoolean fails = new AtomicBoolean(true);
        TopicExtension extension = new TopicExtension() {
            @Override
            public String name() {
                return "cleans-up";
            }

            @Override
            public void onTopicDeleted(Connection conn, String topic) throws SQLException {
                assertThat(topic).isEqualTo("gone");
                assertThat(conn.getAutoCommit()).isFalse();
                try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT 1 FROM varde.topic WHERE name = 'gone'")) {
                    assertThat(rs.next()).as("the transaction has deleted it").isFalse();
                }
                deleted.incrementAndGet();
                if (fails.get()) {
                    throw new SQLException("no luck");
                }
            }
        };
        try (HikariDataSource ds = TestDb.create(6);
             Varde admin = Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false).extension(extension).build()) {
            admin.start();
            TestDb.seed(ds, "gone", TopicOptions.defaults());
            assertThatThrownBy(() -> admin.admin().topic("gone").delete()).hasStackTraceContaining("no luck");
            fails.set(false);
            assertThat(admin.admin().topic("gone").delete()).as("still there").isPresent();
            assertThat(deleted).hasValue(2);
        }
    }

    private static Varde node(DataSource ds) {
        return Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false).build();
    }

    private static void finish(DataSource ds, String topic, int tasks) throws SQLException {
        TestDb.update(ds, "INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, claims, failures, outcome, identifier)"
            + " SELECT nextval('varde.task_id_seq'), now(), now(), t.id, 1, 1, 6, 'k' || i"
            + " FROM varde.topic t, generate_series(1, " + tasks + ") i WHERE t.name = '" + topic + "'");
    }

    private static long count(DataSource ds, String where) {
        try {
            return TestDb.query(ds, "SELECT count(*) FROM varde.task_outcome " + where);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }
}

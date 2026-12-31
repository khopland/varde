package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.engine.Codes;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.VardeHealth;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies {@code TopicOptions.settingsVersion}, rolling-deploy protection against older or
 * conflicting nodes, full topic config drift detection, and non-owning {@code producerTopic(Class)}.
 */
class TopicSettingsVersionTest {

    static final TopicRef<String> VERSIONED_ORDERS_TOPIC = TopicRef.of("versioned-orders", String.class);
    interface VersionedOrdersTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return VERSIONED_ORDERS_TOPIC; }
    }

    private static final String ORDERS_NAME = VERSIONED_ORDERS_TOPIC.name();

    @Test
    void olderNodeDoesNotOverwriteHigherVersionAndReportsDegraded() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource pool2 = db.newPool(4);
             HikariDataSource pool1 = db.newPool(4)) {

            Varde v2 = Varde.builder(pool2)
                .nodeName("node-v2")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new VersionedOrdersTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.ordering(Ordering.SINGULAR)
                            .succeededRetentionDays(14)
                            .settingsVersion(2)
                            .pollInterval(Duration.ofMillis(50));
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        return Decision.success();
                    }
                })
                .build();

            Varde v1 = Varde.builder(pool1)
                .nodeName("node-v1")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new VersionedOrdersTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.ordering(Ordering.FIFO)
                            .succeededRetentionDays(7)
                            .settingsVersion(1)
                            .pollInterval(Duration.ofMillis(50));
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        return Decision.success();
                    }
                })
                .build();

            v2.start();
            try {
                v1.start();
                try {
                    // DB row must stay at v2's SINGULAR settings
                    try (Connection conn = db.dataSource().getConnection();
                         PreparedStatement ps = conn.prepareStatement(
                             "SELECT ordering, "
                                 + "retention[1], settings_version "
                                 + "FROM varde.topic WHERE name = ?")) {
                        ps.setString(1, ORDERS_NAME);
                        try (ResultSet rs = ps.executeQuery()) {
                            assertThat(rs.next()).isTrue();
                            assertThat(rs.getShort(1)).isEqualTo(Codes.of(Ordering.SINGULAR));
                            assertThat(rs.getInt(2)).isEqualTo(14);
                            assertThat(rs.getInt(3)).isEqualTo(2);
                        }
                    }

                    VardeHealth v2Health = v2.health();
                    assertThat(v2Health.status()).isEqualTo(VardeHealth.Status.UP);
                    assertThat(v2Health.topicConfigDrifts()).isEmpty();

                    VardeHealth v1Health = v1.health();
                    assertThat(v1Health.status()).isEqualTo(VardeHealth.Status.DEGRADED);
                    assertThat(v1Health.topicConfigDrifts())
                        .anySatisfy(s -> assertThat(s).contains("ordering").contains("local=FIFO").contains("db=SINGULAR"))
                        .anySatisfy(s -> assertThat(s).contains("succeeded_retention_days").contains("local=7").contains("db=14"))
                        .anySatisfy(s -> assertThat(s).contains("settings_version").contains("local=1").contains("db=2"));
                } finally {
                    v1.close();
                }
            } finally {
                v2.close();
            }
        }
    }

    @Test
    void higherVersionUpgradesStoredSettingsCleanly() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource pool = db.newPool(4)) {

            Varde v0 = Varde.builder(pool)
                .nodeName("node-v0")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new VersionedOrdersTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.ordering(Ordering.FIFO);
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        return Decision.success();
                    }
                })
                .build();
            v0.start();
            v0.close();

            RetryPolicy customRetry = RetryPolicy.builder()
                .initialDelay(Duration.ofMillis(250))
                .multiplier(3.0)
                .maxDelay(Duration.ofSeconds(45))
                .jitter(0.1)
                .maxAttempts(8)
                .budget(Duration.ofMinutes(5))
                .build();
            Varde v1 = Varde.builder(pool)
                .nodeName("node-v1")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new VersionedOrdersTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.ordering(Ordering.SINGULAR)
                            .retryPolicy(customRetry)
                            .succeededRetentionDays(21)
                            .settingsVersion(1);
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        return Decision.success();
                    }
                })
                .build();
            v1.start();
            try {
                assertThat(v1.health().status()).isEqualTo(VardeHealth.Status.UP);
                assertThat(v1.health().topicConfigDrifts()).isEmpty();

                try (Connection conn = db.dataSource().getConnection();
                     PreparedStatement ps = conn.prepareStatement(
                         "SELECT ordering, settings ->> 'retry_initial_ms', settings ->> 'retry_multiplier', settings ->> 'retry_max_ms', "
                             + "settings ->> 'retry_jitter', settings ->> 'retry_max_attempts', "
                             + "settings ->> 'retry_budget_ms', retention[1], settings_version "
                             + "FROM varde.topic WHERE name = ?")) {
                    ps.setString(1, ORDERS_NAME);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertThat(rs.next()).isTrue();
                        assertThat(rs.getShort(1)).isEqualTo(Codes.of(Ordering.SINGULAR));
                        assertThat(rs.getLong(2)).isEqualTo(250L);
                        assertThat(rs.getDouble(3)).isEqualTo(3.0);
                        assertThat(rs.getLong(4)).isEqualTo(45_000L);
                        assertThat(rs.getDouble(5)).isEqualTo(0.1);
                        assertThat(rs.getInt(6)).isEqualTo(8);
                        assertThat(rs.getLong(7)).isEqualTo(300_000L);
                        assertThat(rs.getInt(8)).isEqualTo(21);
                        assertThat(rs.getInt(9)).isEqualTo(1);
                    }
                }
            } finally {
                v1.close();
            }
        }
    }

    @Test
    void sameVersionConflictFailsStartupAndLeavesDbUntouched() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource pool1 = db.newPool(4);
             HikariDataSource pool2 = db.newPool(4)) {

            Varde nodeA = Varde.builder(pool1)
                .nodeName("node-a")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new VersionedOrdersTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.ordering(Ordering.SINGULAR)
                            .succeededRetentionDays(14)
                            .settingsVersion(1);
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        return Decision.success();
                    }
                })
                .build();

            Varde nodeB = Varde.builder(pool2)
                .nodeName("node-b")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new VersionedOrdersTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.ordering(Ordering.FIFO)
                            .succeededRetentionDays(7)
                            .settingsVersion(1);
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        return Decision.success();
                    }
                })
                .build();

            nodeA.start();
            try {
                assertThatThrownBy(nodeB::start)
                    .isInstanceOfSatisfying(VardeSetupException.class, e -> {
                        assertThat(e.diagnostic()).isNotNull();
                        assertThat(e.diagnostic().code()).isEqualTo("VRD-E201");
                        assertThat(e.problem()).contains(ORDERS_NAME, "settingsVersion 1", "ordering", "FIFO", "SINGULAR",
                            "succeeded_retention_days", "7", "14");
                        assertThat(e.action()).contains("settingsVersion to 2", "varde.topics." + ORDERS_NAME + ".settings-version");
                    });

                // DB row still holds nodeA's settings
                try (Connection conn = db.dataSource().getConnection();
                     PreparedStatement ps = conn.prepareStatement(
                         "SELECT ordering, retention[1], settings_version FROM varde.topic WHERE name = ?")) {
                    ps.setString(1, ORDERS_NAME);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertThat(rs.next()).isTrue();
                        assertThat(rs.getShort(1)).isEqualTo(Codes.of(Ordering.SINGULAR));
                        assertThat(rs.getInt(2)).isEqualTo(14);
                        assertThat(rs.getInt(3)).isEqualTo(1);
                    }
                }
            } finally {
                nodeA.close();
            }
        }
    }

    @Test
    void nonOwningProducerTopicWorksBeforeAndAfterConsumerWithoutOverwritingOrDrift() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource prodPool = db.newPool(4);
             HikariDataSource consPool = db.newPool(4)) {

            // 1) Producer boots BEFORE consumer and creates an unconfigured stub (settings_version IS NULL)
            Varde producerFirst = Varde.builder(prodPool)
                .nodeName("producer-first")
                .migrateSchema(false)
                .listenNotifications(false)
                .producerTopic(VERSIONED_ORDERS_TOPIC)
                .build();

            List<String> handled = new CopyOnWriteArrayList<>();
            Varde consumer = Varde.builder(consPool)
                .nodeName("consumer")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new VersionedOrdersTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.ordering(Ordering.SINGULAR)
                            .succeededRetentionDays(10)
                            .pollInterval(Duration.ofMillis(20));
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        handled.add(task.payload());
                        return Decision.success();
                    }
                })
                .build();

            producerFirst.start();
            try {
                producerFirst.push(TaskDraft.of(VERSIONED_ORDERS_TOPIC, "k-1", "from-producer"));
                assertThat(producerFirst.health().status()).isEqualTo(VardeHealth.Status.UP);
                assertThat(producerFirst.health().topicConfigDrifts()).isEmpty();

                // Consumer starts with default settingsVersion=0 and adopts its SINGULAR settings onto the stub
                consumer.start();
                try {
                    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                    while (System.nanoTime() < deadline && handled.isEmpty()) {
                        Thread.sleep(20);
                    }
                    assertThat(handled).containsExactly("from-producer");
                    assertThat(consumer.health().status()).isEqualTo(VardeHealth.Status.UP);
                    assertThat(consumer.health().topicConfigDrifts()).isEmpty();
                    assertThat(producerFirst.health().status()).isEqualTo(VardeHealth.Status.UP);
                    assertThat(producerFirst.health().topicConfigDrifts()).isEmpty();

                    // 2) Another non-owning producer boots AFTER consumer is already configured -> never overwrites
                    Varde producerAfter = Varde.builder(prodPool)
                        .nodeName("producer-after")
                        .migrateSchema(false)
                        .listenNotifications(false)
                        .producerTopic(VERSIONED_ORDERS_TOPIC)
                        .build();
                    producerAfter.start();
                    try {
                        assertThat(producerAfter.health().status()).isEqualTo(VardeHealth.Status.UP);
                        assertThat(producerAfter.health().topicConfigDrifts()).isEmpty();
                        assertThat(consumer.health().status()).isEqualTo(VardeHealth.Status.UP);
                        assertThat(consumer.health().topicConfigDrifts()).isEmpty();
                    } finally {
                        producerAfter.close();
                    }
                } finally {
                    consumer.close();
                }
            } finally {
                producerFirst.close();
            }
        }
    }

    @Test
    void driftCheckReportsEveryStoredSettingWithLocalAndDbValues() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource pool = db.newPool(4)) {

            RetryPolicy policy = RetryPolicy.builder()
                .initialDelay(Duration.ofMillis(500))
                .multiplier(2.5)
                .maxDelay(Duration.ofSeconds(60))
                .jitter(0.15)
                .maxAttempts(6)
                .budget(Duration.ofMinutes(10))
                .build();
            Varde node = Varde.builder(pool)
                .nodeName("drift-node")
                .migrateSchema(false)
                .listenNotifications(false)
                .handler(new VersionedOrdersTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.ordering(Ordering.FIFO)
                            .retryPolicy(policy)
                            .succeededRetentionDays(7)
                            .settingsVersion(1);
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        return Decision.success();
                    }
                })
                .build();

            node.start();
            try {
                assertThat(node.health().status()).isEqualTo(VardeHealth.Status.UP);

                try (Connection conn = db.dataSource().getConnection(); Statement st = conn.createStatement()) {
                    st.execute("""
                        UPDATE varde.topic
                        SET settings = settings - 'retry_budget_ms' || '{"ordering": "SINGULAR",
                                "retry_initial_ms": "2000", "retry_multiplier": "4.0", "retry_max_ms": "120000",
                                "retry_jitter": "0.5", "retry_max_attempts": "10", "succeeded_retention_days": "30"}',
                            settings_version = 2
                        WHERE name = 'versioned-orders'
                        """);
                }

                VardeHealth h = node.health();
                assertThat(h.status()).isEqualTo(VardeHealth.Status.DEGRADED);
                assertThat(h.topicConfigDrifts()).hasSize(9);
                assertThat(h.diagnostics()).filteredOn(d -> d.code().equals("VRD-W201")).singleElement()
                    .satisfies(d -> assertThat(d.comparisons()).hasSize(9));
                assertThat(h.topicConfigDrifts())
                    .anySatisfy(s -> assertThat(s).contains("ordering").contains("local=FIFO").contains("db=SINGULAR"))
                    .anySatisfy(s -> assertThat(s).contains("retry_initial_ms").contains("local=500").contains("db=2000"))
                    .anySatisfy(s -> assertThat(s).contains("retry_multiplier").contains("local=2.5").contains("db=4.0"))
                    .anySatisfy(s -> assertThat(s).contains("retry_max_ms").contains("local=60000").contains("db=120000"))
                    .anySatisfy(s -> assertThat(s).contains("retry_jitter").contains("local=0.15").contains("db=0.5"))
                    .anySatisfy(s -> assertThat(s).contains("retry_max_attempts").contains("local=6").contains("db=10"))
                    .anySatisfy(s -> assertThat(s).contains("retry_budget_ms").contains("local=600000").contains("db=null"))
                    .anySatisfy(s -> assertThat(s).contains("succeeded_retention_days").contains("local=7").contains("db=30"))
                    .anySatisfy(s -> assertThat(s).contains("settings_version").contains("local=1").contains("db=2"));
            } finally {
                node.close();
            }
        }
    }

    @Test
    void negativeSettingsVersionIsRejected() {
        assertThatThrownBy(() -> TopicOptions.builder().settingsVersion(-1).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("settingsVersion");
    }
}

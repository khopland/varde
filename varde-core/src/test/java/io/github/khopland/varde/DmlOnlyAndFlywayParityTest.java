package io.github.khopland.varde;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.engine.TestDb;
import io.github.khopland.varde.engine.VardeEngine;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.flywaydb.core.api.migration.Context;
import org.flywaydb.core.api.migration.JavaMigration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies Flyway fresh-install compatibility using Varde's exact SQL resources and full runtime
 * operation under a restricted DML-only PostgreSQL role (zero DDL privileges).
 */
class DmlOnlyAndFlywayParityTest {

    private static EmbeddedPostgres pg;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = TestDb.startServer();
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (pg != null) {
            pg.close();
        }
    }

    @Test
    void flywayAppliesSchemaAndFunctionsAndDmlOnlyRoleRunsFullLifecycle() throws Exception {
        String dbName = "flyway_dml_test";
        try (Connection admin = pg.getPostgresDatabase().getConnection(); Statement st = admin.createStatement()) {
            st.execute("CREATE DATABASE " + dbName);
            st.execute("CREATE ROLE varde_dml_only LOGIN PASSWORD 'dmlpass'");
        }

        String jdbcUrl = "jdbc:postgresql://localhost:" + pg.getPort() + "/" + dbName;
        try (HikariDataSource adminDs = pool(jdbcUrl, "postgres", "")) {
            // 1) Apply Varde's exact SQL resources directly via Flyway (DBA pipeline parity)
            var result = Flyway.configure()
                .dataSource(adminDs)
                .locations("classpath:io/github/khopland/varde/db")
                .schemas("varde")
                .createSchemas(true)
                .load()
                .migrate();
            // The core's scripts (zero PL/pgSQL functions)
            assertThat(result.migrationsExecuted).isEqualTo(SchemaMigrator.scriptNames().size());

            // 2) Grant strictly DML privileges (NO CREATE on schema, NO superuser)
            try (Connection conn = adminDs.getConnection(); Statement st = conn.createStatement()) {
                st.execute("GRANT USAGE ON SCHEMA varde TO varde_dml_only");
                st.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA varde TO varde_dml_only");
                st.execute("GRANT USAGE ON ALL SEQUENCES IN SCHEMA varde TO varde_dml_only");
            }
        }

        // 3) Connect strictly as varde_dml_only
        try (HikariDataSource dmlDs = pool(jdbcUrl, "varde_dml_only", "dmlpass")) {
            // Prove the role genuinely cannot execute DDL
            assertThatThrownBy(() -> {
                try (Connection conn = dmlDs.getConnection(); Statement st = conn.createStatement()) {
                    st.execute("CREATE TABLE varde.forbidden_ddl (id int)");
                }
            }).isInstanceOf(SQLException.class)
              .extracting(e -> ((SQLException) e).getSQLState())
              .isEqualTo("42501");

            // Run full Varde engine lifecycle with migrateSchema=false under DML-only role
            AtomicBoolean failOnce = new AtomicBoolean(true);
            List<String> handled = new CopyOnWriteArrayList<>();

            TopicRef<String> dmlTopic = TopicRef.of("dml-topic", String.class);
            class DmlTopicHandler implements TopicHandler<String> {
                @Override
                public TopicRef<String> topic() {
                    return dmlTopic;
                }

                @Override
                public void configure(TopicOptions.Builder o) {
                    o.ordering(Ordering.SINGULAR)
                        .retryPolicy(RetryPolicy.none())
                        .retention(Retention.allOutcomes(Duration.ofDays(7)))
                        .concurrency(2)
                        .batchSize(1)
                        .pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    if (failOnce.compareAndSet(true, false)) {
                        return Decision.deadLetter(new IllegalStateException("first-fail"));
                    }
                    handled.add(task.payload());
                    return Decision.success();
                }
            }

            Varde varde = Varde.builder(dmlDs)
                .migrateSchema(false)
                .heartbeatInterval(Duration.ofMillis(100))
                .nodeLease(Duration.ofSeconds(2))
                .handler(new DmlTopicHandler())
                .build();

            varde.start();
            try {
                PushResult pushed = varde.push(dmlTopic, "entity-1", "hello-dml");
                // Wait for dead-letter
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline && varde.admin().topic(dmlTopic).deadLetters(10).isEmpty()) {
                    Thread.sleep(20);
                }
                assertThat(varde.admin().topic(dmlTopic).deadLetters(10)).hasSize(1);

                // Revive dead-letter and wait for success
                assertThat(varde.admin().tasks(pushed.taskId()).revive()).isEqualTo(1);
                deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline && handled.isEmpty()) {
                    Thread.sleep(20);
                }
                assertThat(handled).containsExactly("hello-dml");

                // Replay succeeded outcome under DML-only role. The handler adds to `handled` before its
                // completion commits, so wait for the SUCCEEDED row rather than reading it straight away.
                deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline && varde.admin().topic(dmlTopic).recentOutcomes(10).isEmpty()) {
                    Thread.sleep(20);
                }
                List<VardeAdmin.CompletedTask> outcomes = varde.admin().topic(dmlTopic).recentOutcomes(10);
                assertThat(outcomes).hasSize(1);
                assertThat(varde.admin().replay(outcomes.getFirst().taskId(), outcomes.getFirst().completedAt())).isPresent();
                deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline && handled.size() < 2) {
                    Thread.sleep(20);
                }
                assertThat(handled).containsExactly("hello-dml", "hello-dml");

                // Housekeeper promote/expire pass works under DML-only role
                ((VardeEngine) varde).runHousekeepingOnce();
                assertThat(varde.isHealthy()).isTrue();
                assertThat(varde.health().status()).isEqualTo(VardeHealth.Status.UP);

                // A batch with a dead letter completes once that is discarded
                failOnce.set(true);
                long batch = varde.batches().pushAll("dml-batch",
                    List.of(TaskDraft.of(dmlTopic, "entity-2", "bad")), TaskDraft.of(dmlTopic, "entity-3", "batch-done")).batchId();
                TestDb.await(() -> varde.admin().topic(dmlTopic).deadLetters(10).size() == 1);
                assertThat(varde.admin().tasks(TaskSelector.builder(dmlTopic).limit(10).build()).discard()).isEqualTo(1);
                TestDb.await(() -> varde.admin().batches().get(batch).orElseThrow().state() == BatchInfo.State.COMPLETED);

                // Admin inspection, indexStats, explain, history and diagnose all work under a
                // non-superuser DML-only role (as on managed Postgres without pg_read_all_stats).
                VardeAdmin admin = varde.admin();
                assertThat(admin.cluster().indexStats()).isNotEmpty();
                assertThat(admin.cluster().queueSnapshots()).isNotEmpty();
                assertThat(admin.explain(outcomes.getFirst().taskId())).isPresent();
                assertThat(admin.history().latest(null, 10)).isNotEmpty();
                Diagnosis diagnosis = admin.diagnose();
                assertThat(diagnosis.findings())
                    .extracting(Diagnosis.Finding::problem)
                    .doesNotContain(Diagnosis.Problem.DATABASE, Diagnosis.Problem.NOT_CHECKED);
            } finally {
                varde.close();
            }
        }
    }

    @Test
    void flywayJavaMigrationsApplyCustomSchema() throws Exception {
        String dbName = "flyway_custom_schema_test";
        String schema = "orders_q";
        try (Connection admin = pg.getPostgresDatabase().getConnection(); Statement st = admin.createStatement()) {
            st.execute("CREATE DATABASE " + dbName);
        }

        String jdbcUrl = "jdbc:postgresql://localhost:" + pg.getPort() + "/" + dbName;
        try (HikariDataSource ds = pool(jdbcUrl, "postgres", "")) {
            JavaMigration[] migrations = SchemaMigrator.scripts(schema).stream()
                .map(s -> new JavaMigration() {
                    @Override
                    public MigrationVersion getVersion() {
                        return MigrationVersion.fromVersion(String.valueOf(s.version()));
                    }

                    @Override
                    public String getDescription() {
                        return s.description();
                    }

                    @Override
                    public Integer getChecksum() {
                        return s.sql().hashCode();
                    }

                    @Override
                    public boolean canExecuteInTransaction() {
                        return true;
                    }

                    @Override
                    public void migrate(Context context) throws Exception {
                        try (Statement st = context.getConnection().createStatement()) {
                            st.execute(s.sql());
                        }
                    }
                })
                .toArray(JavaMigration[]::new);

            var result = Flyway.configure()
                .dataSource(ds)
                .javaMigrations(migrations)
                .load()
                .migrate();
            assertThat(result.migrationsExecuted).isEqualTo(SchemaMigrator.scriptNames().size());

            SchemaMigrator.check(ds, schema);
            try (Connection conn = ds.getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT to_regclass('varde.run_queue') IS NULL, to_regclass('orders_q.task_view') IS NOT NULL")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getBoolean(1)).isTrue();
                assertThat(rs.getBoolean(2)).isTrue();
            }

            TopicRef<String> topic = TopicRef.of("orders", String.class);
            CountDownLatch handled = new CountDownLatch(1);
            Varde varde = Varde.builder(ds)
                .schema(schema)
                .migrateSchema(false)
                .topic(topic, task -> {
                    handled.countDown();
                    return Decision.success();
                })
                .build();
            varde.start();
            try {
                varde.push(topic, "order-1", "payload");
                assertThat(handled.await(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                varde.close();
            }
        }
    }

    private static HikariDataSource pool(String url, String user, String pass) {
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(url);
        cfg.setUsername(user);
        cfg.setPassword(pass);
        cfg.setMaximumPoolSize(8);
        return new HikariDataSource(cfg);
    }
}

package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.SchemaMigrator;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/** The rights that docs/configuration.md says the application's user needs when another user creates the tables. */
class LimitedDatabaseUserTest {

    private static final TopicRef<String> MAIL = TopicRef.of("mail", String.class);

    @Test
    void aUserWithoutDdlRightsRunsEverything() throws Exception {
        try (EmbeddedPostgres server = TestDb.startServer()) {
            DataSource owner = server.getPostgresDatabase();
            SchemaMigrator.migrate(owner);
            try (Connection conn = owner.getConnection(); Statement st = conn.createStatement()) {
                st.execute("CREATE USER app PASSWORD 'app'");
                st.execute("GRANT USAGE ON SCHEMA varde TO app");
                st.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA varde TO app");
                st.execute("GRANT USAGE ON ALL SEQUENCES IN SCHEMA varde TO app");
            }
            HikariConfig config = new HikariConfig();
            config.setJdbcUrl(server.getJdbcUrl("app", "postgres"));
            config.setUsername("app");
            config.setPassword("app");
            try (HikariDataSource ds = new HikariDataSource(config);
                 Varde varde = Varde.builder(ds).migrateSchema(false)
                     .topic(MAIL, options -> options.retryPolicy(RetryPolicy.none()).pollInterval(Duration.ofMillis(20)),
                         task -> task.identifier().equals("bad") ? Decision.deadLetter("bad") : Decision.success()).build()) {
                varde.start();
                VardeAdmin admin = varde.admin();
                long batch = varde.batches().pushAll("import", List.of(TaskDraft.of(MAIL, "a", "x"), TaskDraft.of(MAIL, "bad", "x")),
                    TaskDraft.of(MAIL, "done", "x")).batchId();
                TestDb.await(() -> admin.topic("mail").stats().deadLetter() == 1);
                assertThat(admin.diagnose().findings()).extracting(finding -> finding.problem().name())
                    .doesNotContain("NOT_CHECKED", "DATABASE", "NODE_DOWN");
                assertThat(admin.tasks(TaskSelector.builder(MAIL).limit(10).build()).revive()).isEqualTo(1);
                TestDb.await(() -> admin.topic("mail").stats().deadLetter() == 1);
                assertThat(admin.tasks(TaskSelector.builder(MAIL).limit(10).build()).discard()).isEqualTo(1);
                TestDb.await(() -> admin.batches().get(batch).orElseThrow().state() == BatchInfo.State.COMPLETED);
                assertThat(varde.health().status()).isEqualTo(VardeHealth.Status.UP);
            }
        }
    }
}

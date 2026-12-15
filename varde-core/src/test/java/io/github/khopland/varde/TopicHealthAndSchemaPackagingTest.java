package io.github.khopland.varde;

import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import javax.xml.parsers.DocumentBuilderFactory;

import io.github.khopland.varde.engine.SchemaMigrator;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import static org.assertj.core.api.Assertions.assertThat;

class TopicHealthAndSchemaPackagingTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource dataSource;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(pg.getJdbcUrl("postgres", "postgres"));
        cfg.setMaximumPoolSize(6);
        dataSource = new HikariDataSource(cfg);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (dataSource != null) {
            dataSource.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    @Test
    void liquibaseChangelogMatchesSchemaMigratorScriptsInOrder() throws Exception {
        String resource = "/" + SchemaMigrator.LIQUIBASE_CHANGELOG.substring("classpath:".length());
        try (InputStream in = SchemaMigrator.class.getResourceAsStream(resource)) {
            assertThat(in).as("Liquibase changelog at %s", resource).isNotNull();
            Document doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(in);
            NodeList sqlFiles = doc.getElementsByTagName("sqlFile");
            List<String> referenced = new ArrayList<>();
            for (int i = 0; i < sqlFiles.getLength(); i++) {
                Element el = (Element) sqlFiles.item(i);
                assertThat(el.getAttribute("relativeToChangelogFile")).isEqualTo("true");
                assertThat(el.getAttribute("splitStatements")).isEqualTo("false");
                String path = el.getAttribute("path");
                assertThat(path).startsWith("../");
                String scriptName = path.substring("../".length());
                referenced.add(scriptName);
                assertThat(SchemaMigrator.class.getResource("/io/github/khopland/varde/db/" + scriptName))
                    .as("SQL script %s", scriptName)
                    .isNotNull();
            }
            assertThat(referenced).containsExactlyElementsOf(SchemaMigrator.scriptNames());
        }
    }

    @Test
    void evaluatesBacklogLagFailureRateAndIdleThresholds() throws Exception {
        TopicRef<String> backlogTopic = TopicRef.of("th-backlog", String.class);
        TopicRef<String> failureTopic = TopicRef.of("th-failure", String.class);
        TopicRef<String> idleTopic = TopicRef.of("th-idle", String.class);

        AtomicReference<Duration> clockOffset = new AtomicReference<>(Duration.ZERO);

        Varde varde = Varde.builder(dataSource)
            .clockOffsetSupplier(clockOffset::get)
            .heartbeatInterval(Duration.ofMillis(100))
            .nodeLease(Duration.ofSeconds(10))
            .topic(backlogTopic, TopicOptions.builder()
                    .pollInterval(Duration.ofSeconds(30))
                    .healthThresholds(TopicHealthThresholds.builder()
                        .maxBacklog(1L)
                        .maxReadyAge(Duration.ofMillis(1))
                        .build())
                    .build(),
                _ -> Decision.success())
            .topic(failureTopic, TopicOptions.builder()
                    .pollInterval(Duration.ofMillis(20))
                    .retryPolicy(RetryPolicy.none())
                    .healthThresholds(TopicHealthThresholds.builder()
                        .maxFailureRate(0.25)
                        .minSampleSize(2)
                        .failureWindow(Duration.ofMinutes(15))
                        .build())
                    .build(),
                _ -> Decision.deadLetter(new RuntimeException("boom")))
            .topic(idleTopic, TopicOptions.builder()
                    .pollInterval(Duration.ofMillis(20))
                    .healthThresholds(TopicHealthThresholds.builder()
                        .maxIdleTime(Duration.ofMinutes(5))
                        .build())
                    .build(),
                _ -> Decision.success())
            .build();

        varde.start();
        try {
            // Pause backlogTopic so pushed tasks stay queued and trigger backlog + ready-age thresholds
            varde.admin().pause(backlogTopic);
            varde.push(TaskDraft.of(backlogTopic, "b1", "x"));
            varde.push(TaskDraft.of(backlogTopic, "b2", "y"));

            // Push 2 tasks to failureTopic so failure rate reaches 100% (>= minSampleSize 2)
            varde.push(TaskDraft.of(failureTopic, "f1", "x"));
            varde.push(TaskDraft.of(failureTopic, "f2", "y"));

            // Complete 1 task on idleTopic, then advance clock past maxIdleTime (5m)
            varde.push(TaskDraft.of(idleTopic, "i1", "x"));

            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (System.nanoTime() < deadline) {
                VardeAdmin.TopicStats fStats = varde.admin().stats(failureTopic);
                VardeAdmin.TopicStats iStats = varde.admin().stats(idleTopic);
                if (fStats.deadLetter() == 2 && iStats.ready() == 0 && iStats.active() == 0) {
                    break;
                }
                Thread.sleep(25);
            }

            // Advance clock 10 minutes to trigger idle threshold (and make sure ready age > 1ms)
            clockOffset.set(Duration.ofMinutes(10));

            VardeHealth health = varde.health();
            assertThat(health.status()).isEqualTo(VardeHealth.Status.DEGRADED);

            VardeHealth.TopicHealth bh = health.topicHealth().get(backlogTopic.name());
            assertThat(bh).isNotNull();
            assertThat(bh.status()).isEqualTo(VardeHealth.Status.DEGRADED);
            assertThat(bh.violations()).anyMatch(v -> v.contains("backlog"));
            assertThat(bh.violations()).anyMatch(v -> v.contains("ready lag"));

            VardeHealth.TopicHealth fh = health.topicHealth().get(failureTopic.name());
            assertThat(fh).isNotNull();
            assertThat(fh.status()).isEqualTo(VardeHealth.Status.DEGRADED);
            assertThat(fh.violations()).anyMatch(v -> v.contains("failure rate"));

            VardeHealth.TopicHealth ih = health.topicHealth().get(idleTopic.name());
            assertThat(ih).isNotNull();
            assertThat(ih.status()).isEqualTo(VardeHealth.Status.DEGRADED);
            assertThat(ih.violations()).anyMatch(v -> v.contains("idle"));
        } finally {
            varde.close();
        }
    }
}

package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import javax.sql.DataSource;

import io.github.khopland.varde.DeadLetterAutoRevive;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicHealthPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Properties reach the engine: one that is bound but forgotten on the way would change nothing, and nobody would be told. */
class VardePropertiesTest {

    @VardeName("invoices")
    static class InvoicesHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    /** Says in code what the properties can change. */
    @VardeName("invoices")
    static final class CarefulHandler extends InvoicesHandler {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.deadLetterAutoRevive(DeadLetterAutoRevive.after(Duration.ofMinutes(1), 2))
                .healthPolicy(new TopicHealthPolicy(0.5, Duration.ofHours(1), Duration.ofMinutes(20), 30, 400L));
        }
    }

    private static TopicOptions options(TopicHandler<String> handler, String... properties) {
        TopicOptions[] seen = new TopicOptions[1];
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource)
                .withBean(TopicHandler.class, () -> handler)
                .withPropertyValues("varde.processing.enabled=false")
                .withPropertyValues(properties)
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    seen[0] = ((VardeEngine) ctx.getBean(Varde.class)).registeredTopicOptions("invoices");
                });
        }
        return seen[0];
    }

    @Test
    void everyPropertyOfATopicReachesIt() {
        List<String> settings = List.of(
            "ordering=FAIR", "synchronous-commit=false", "concurrency=3", "batch-size=4", "poll-interval=5s",
            "listening-poll-interval=6s", "batch-deadline=7m", "execution-timeout=90s", "settings-version=8", "start-paused=true",
            "replaceable=false",
            "lane-blocking=NONE", "max-concurrency-per-key=2", "cluster-concurrency=25", "aliases=older,oldest",
            "retry.initial-delay=9s", "retry.max-delay=10m", "retry.multiplier=1.5", "retry.jitter=0.25", "retry.max-attempts=11",
            "retention.succeeded=12d", "retention.filtered=13d", "retention.cancelled=14d", "retention.expired=15d",
            "retention.discarded=16d", "retention.dead-letters=17d",
            "dead-letter-auto-revive.after=18m", "dead-letter-auto-revive.max-revives=19",
            "health.max-failure-rate=0.2", "health.max-idle-time=21m", "health.failure-window=22m", "health.min-samples=23",
            "health.max-queue-size=24");
        TopicOptions expected = TopicOptions.builder()
            .ordering(Ordering.FAIR).synchronousCommit(false).concurrency(3).batchSize(4).pollInterval(Duration.ofSeconds(5))
            .listeningPollInterval(Duration.ofSeconds(6)).batchDeadline(Duration.ofMinutes(7))
            .executionTimeout(Duration.ofSeconds(90)).settingsVersion(8).startPaused(true)
            .replaceable(false).laneBlocking(LaneBlocking.NONE).maxConcurrencyPerKey(2).clusterConcurrency(25).aliases("older", "oldest")
            .retryPolicy(TopicOptions.defaults().retryPolicy().withBackoff(Duration.ofSeconds(9), Duration.ofMinutes(10))
                .withMultiplier(1.5).withJitter(0.25).attempts(11))
            .retention(Retention.defaults().withSucceeded(Duration.ofDays(12)).withFiltered(Duration.ofDays(13))
                .withCancelled(Duration.ofDays(14)).withExpired(Duration.ofDays(15)).withDiscarded(Duration.ofDays(16))
                .withDeadLetters(Duration.ofDays(17)))
            .deadLetterAutoRevive(DeadLetterAutoRevive.after(Duration.ofMinutes(18), 19))
            .healthPolicy(new TopicHealthPolicy(0.2, Duration.ofMinutes(21), Duration.ofMinutes(22), 23, 24L))
            .build();

        for (String prefix : List.of("varde.defaults.", "varde.topics.invoices.")) {
            assertThat(options(new InvoicesHandler(), settings.stream().map(prefix::concat).toArray(String[]::new)))
                .as(prefix).isEqualTo(expected);
        }
    }

    @Test
    void aPropertyLeavesTheRestOfWhatTheCodeSays() {
        TopicOptions code = options(new CarefulHandler());
        TopicOptions changed = options(new CarefulHandler(),
            "varde.topics.invoices.replaceable=true",
            "varde.topics.invoices.dead-letter-auto-revive.after=9m",
            "varde.topics.invoices.health.max-queue-size=7");
        assertThat(changed).isEqualTo(code.toBuilder().replaceable(true)
            .deadLetterAutoRevive(DeadLetterAutoRevive.after(Duration.ofMinutes(9), 2))
            .healthPolicy(new TopicHealthPolicy(0.5, Duration.ofHours(1), Duration.ofMinutes(20), 30, 7L))
            .build());
        assertThat(options(new CarefulHandler(), "varde.topics.invoices.dead-letter-auto-revive.max-revives=5")
            .deadLetterAutoRevive()).isEqualTo(DeadLetterAutoRevive.after(Duration.ofMinutes(1), 5));
        assertThat(options(new CarefulHandler(), "varde.topics.invoices.health.enabled=false").healthPolicy()).isNull();
    }

    @Test
    void retriesCanGoOnForeverOrForSoLong() {
        RetryPolicy standard = TopicOptions.defaults().retryPolicy();
        assertThat(options(new InvoicesHandler(), "varde.topics.invoices.retry.forever=true").retryPolicy())
            .isEqualTo(standard.forever());
        assertThat(options(new InvoicesHandler(), "varde.topics.invoices.retry.budget=3h").retryPolicy())
            .isEqualTo(standard.giveUpAfter(Duration.ofHours(3)));
    }

    @Test
    void propertiesOfTheNodeReachIt() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource)
                .withBean(InvoicesHandler.class, InvoicesHandler::new)
                .withPropertyValues(
                    "varde.schema=billing_queue",
                    "varde.node-name=billing-7",
                    "varde.max-payload-bytes=10",
                    "varde.max-db-in-flight=2",
                    "varde.listen-notifications=false",
                    "varde.synchronous-commit=false",
                    "varde.node-retention=3d",
                    "varde.batch-retention=4d",
                    "varde.shutdown-drain-timeout=5s"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    VardeEngine varde = (VardeEngine) ctx.getBean(Varde.class);
                    assertThat(new JdbcTemplate(db.dataSource())
                        .queryForList("SELECT name FROM billing_queue.node", String.class)).containsExactly("billing-7");
                    assertThat(varde.usesDirectListenConnection()).isFalse();
                    assertThatThrownBy(() -> varde.push(TaskDraft.of(InvoicesHandler.class, "big", "far more than ten bytes")))
                        .hasMessageContaining("10");
                });
        }
    }
}

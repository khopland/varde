package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** The longest duration there is, which people pass for "no limit", and which doesn't fit in milliseconds. */
class EndlessDurationsTest {

    private static final Duration ENDLESS = Duration.ofSeconds(Long.MAX_VALUE);
    private static final TopicRef<String> MAIL = TopicRef.of("mail", String.class);

    @Test
    void aNodeWithoutLimitsRunsItsTasksAndWaitsForThemWhenItStops() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch mayFinish = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        try (HikariDataSource ds = TestDb.create(6)) {
            Varde varde = Varde.builder(ds).migrateSchema(false)
                .nodeLease(ENDLESS).shutdownDrainTimeout(ENDLESS)
                .nodeRetention(ENDLESS).batchRetention(ENDLESS).adminHistoryRetention(ENDLESS)
                .topic(MAIL, options -> options.executionTimeout(ENDLESS).batchDeadline(ENDLESS)
                    .pollInterval(ENDLESS).listeningPollInterval(ENDLESS)
                    .retryPolicy(RetryPolicy.builder().maxDelay(ENDLESS).giveUpAfter(ENDLESS).build()), _ -> {
                        started.countDown();
                        try {
                            mayFinish.await();
                        } catch (InterruptedException e) {
                            interrupted.set(true);
                            throw e;
                        }
                        return Decision.success();
                    })
                .build();
            varde.start();
            assertThat(((VardeEngine) varde).housekeeper.prune()).isZero();
            varde.push(MAIL, "a", "x");
            assertThat(started.await(20, TimeUnit.SECONDS)).as("The handler runs").isTrue();

            CompletableFuture<Void> closing = CompletableFuture.runAsync(varde::close);
            TestDb.await(() -> !varde.isRunning());
            assertThat(closing).isNotDone();
            mayFinish.countDown();
            closing.get(20, TimeUnit.SECONDS);
            assertThat(interrupted).isFalse();
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue")).isZero();
        }
    }

    @Test
    void aTaskIsTriedAgainWithoutLimits() throws Exception {
        TopicRef<String> slow = TopicRef.of("slow", String.class);
        CountDownLatch triedAgain = new CountDownLatch(2);
        try (HikariDataSource ds = TestDb.create(6);
             Varde varde = Varde.builder(ds).migrateSchema(false)
                 .topic(MAIL, options -> options.pollInterval(Duration.ofMillis(20))
                     .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), ENDLESS).giveUpAfter(ENDLESS)), _ -> {
                         triedAgain.countDown();
                         if (triedAgain.getCount() > 0) {
                             throw new IllegalStateException("again");
                         }
                         return Decision.success();
                     })
                 .topic(slow, options -> options.retryPolicy(RetryPolicy.exponential(ENDLESS, ENDLESS).giveUpAfter(ENDLESS)), _ -> {
                     throw new IllegalStateException("much later");
                 })
                 .build()) {
            varde.start();
            varde.push(MAIL, "a", "x");
            varde.push(slow, "a", "x");
            assertThat(triedAgain.await(20, TimeUnit.SECONDS)).as("It runs again").isTrue();
            // One that waits as long as the longest delay allows, less what jitter takes off
            TestDb.await(() -> varde.admin().topic(slow).stats().scheduled() == 1);
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE run_at > now() + interval '70 years'")).isEqualTo(1);
        }
    }
}

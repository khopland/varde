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
}

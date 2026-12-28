package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.extension.InternalTopic;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Idle workers poll every {@code pollInterval} only while LISTEN is down. With LISTEN up they rely on
 * wake-ups and poll every {@code listeningPollInterval}, which cuts idle database round trips, while
 * pushes from another node still wake them at once. Round trips are counted as connection checkouts on
 * the worker pool (heartbeats use their own pool).
 */
class IdlePollingTest {

    private static final int TOPICS = 4;
    private static final int CONCURRENCY = 2;
    private static final int HIGH_CONCURRENCY = 8;
    private static final Duration POLL = Duration.ofMillis(50);
    private static final Duration WINDOW = Duration.ofSeconds(3);

    static final TopicRef<String> BURST_TOPIC = TopicRef.of("burst-topic", String.class);
    interface BurstTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return BURST_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(HIGH_CONCURRENCY)
                .batchSize(1)
                .pollInterval(Duration.ofMillis(50))
                .listeningPollInterval(Duration.ofMillis(500));
        }
    }

    private final List<String> handled = new CopyOnWriteArrayList<>();

    @Test
    void listeningWorkersPollRarelyWhileIdleButStillWakeOnRemotePushes() throws Exception {
        long polling = measureIdleCheckouts(false);
        long listening = measureIdleCheckouts(true);
        double perTopicPolling = polling / (double) TOPICS / (WINDOW.toMillis() / 1000.0);
        double perTopicListening = listening / (double) TOPICS / (WINDOW.toMillis() / 1000.0);
        System.out.printf("Idle worker-pool round trips per topic per second (concurrency %d, pollInterval %d ms): "
                + "LISTEN off %.1f, LISTEN on %.1f%n",
            CONCURRENCY, POLL.toMillis(), perTopicPolling, perTopicListening);

        assertThat(polling).as("polling baseline").isGreaterThan(10); // 60 at best, and fewer on a busy machine
        assertThat(listening * 4).as("listening (%d) vs polling (%d)", listening, polling).isLessThan(polling);
    }

    @Test
    void singleIdlePollerDoesNotScaleWithConcurrencyYetCascadesToFullConcurrencyOnBurst() throws Exception {
        CountDownLatch allActive = new CountDownLatch(HIGH_CONCURRENCY);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger maxConcurrent = new AtomicInteger();
        AtomicInteger current = new AtomicInteger();

        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource heartbeatPool = db.newPool(2)) {
            CountingDataSource counting = new CountingDataSource(db.dataSource());
            Varde worker = Varde.builder(counting)
                .heartbeatDataSource(heartbeatPool)
                .migrateSchema(false)
                .listenNotifications(true)
                .handler((BurstTopic) _ -> {
                    int active = current.incrementAndGet();
                    maxConcurrent.accumulateAndGet(active, Math::max);
                    allActive.countDown();
                    try {
                        release.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        current.decrementAndGet();
                    }
                    return Decision.success();
                })
                .build();
            worker.start();
            try {
                VardeEngine engine = (VardeEngine) worker;
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (!engine.isListening() && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertThat(engine.isListening()).isTrue();
                Thread.sleep(400); // let startup settle

                // Over 1.5 s with 500 ms listeningPollInterval and 8 slots, a single idle poller does ~3 polls (not ~24)
                long before = counting.checkouts.get();
                Thread.sleep(1500);
                long idleCheckouts = counting.checkouts.get() - before;
                assertThat(idleCheckouts).as("single idle poller checkouts over 1.5s for 8 slots").isLessThanOrEqualTo(10);

                // Pushing a burst of 8 tasks cascades across all 8 concurrent slots in parallel
                for (int i = 0; i < HIGH_CONCURRENCY; i++) {
                    worker.push(TaskDraft.of(BURST_TOPIC, "k-" + i, "v-" + i));
                }
                assertThat(allActive.await(10, TimeUnit.SECONDS))
                    .as("all %d concurrent slots should activate via cascade wake", HIGH_CONCURRENCY)
                    .isTrue();
                assertThat(maxConcurrent.get()).isEqualTo(HIGH_CONCURRENCY);
            } finally {
                release.countDown();
                worker.close();
            }
        }
    }

    private long measureIdleCheckouts(boolean listen) throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource heartbeatPool = db.newPool(2)) {
            CountingDataSource counting = new CountingDataSource(db.dataSource());
            Varde.Builder builder = Varde.builder(counting)
                .heartbeatDataSource(heartbeatPool)
                .migrateSchema(false)
                .listenNotifications(listen);
            for (int i = 0; i < TOPICS; i++) {
                builder.internalTopic(InternalTopic.of("idle-" + i, String.class,
                    TopicOptions.builder().concurrency(CONCURRENCY).batchSize(1).pollInterval(POLL).build(),
                    task -> {
                        handled.add(task.payload());
                        return Decision.success();
                    }));
            }
            Varde worker = builder.build();
            worker.start();
            Varde producer = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .processingEnabled(false)
                .build();
            producer.start();
            try {
                VardeEngine engine = (VardeEngine) worker;
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (listen && !engine.isListening() && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertThat(engine.isListening()).isEqualTo(listen);
                Thread.sleep(500); // let startup polls and housekeeping settle

                long before = counting.checkouts.get();
                Thread.sleep(WINDOW.toMillis());
                long idle = counting.checkouts.get() - before;

                // A push from another node still wakes the idle worker immediately (not after 2 s)
                String payload = "wake-" + listen;
                long t0 = System.nanoTime();
                producer.push(TaskDraft.ofInternal("idle-0", TypeRef.of(String.class), "k", payload));
                while (!handled.contains(payload) && System.nanoTime() - t0 < Duration.ofSeconds(5).toNanos()) {
                    Thread.sleep(5);
                }
                assertThat(handled).contains(payload);
                assertThat(Duration.ofNanos(System.nanoTime() - t0)).isLessThan(Duration.ofSeconds(4));
                return idle;
            } finally {
                producer.close();
                worker.close();
            }
        }
    }

    /** Counts connection checkouts and delegates everything else (including unwrap, for the direct LISTEN path). */
    private static final class CountingDataSource implements DataSource {
        private final DataSource delegate;
        private final AtomicLong checkouts = new AtomicLong();

        CountingDataSource(DataSource delegate) {
            this.delegate = delegate;
        }

        @Override
        public Connection getConnection() throws SQLException {
            checkouts.incrementAndGet();
            return delegate.getConnection();
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            checkouts.incrementAndGet();
            return delegate.getConnection(username, password);
        }

        @Override
        public PrintWriter getLogWriter() throws SQLException {
            return delegate.getLogWriter();
        }

        @Override
        public void setLogWriter(PrintWriter out) throws SQLException {
            delegate.setLogWriter(out);
        }

        @Override
        public void setLoginTimeout(int seconds) throws SQLException {
            delegate.setLoginTimeout(seconds);
        }

        @Override
        public int getLoginTimeout() throws SQLException {
            return delegate.getLoginTimeout();
        }

        @Override
        public Logger getParentLogger() throws SQLFeatureNotSupportedException {
            return delegate.getParentLogger();
        }

        @Override
        public <T> T unwrap(Class<T> iface) throws SQLException {
            return iface.isInstance(delegate) ? iface.cast(delegate) : delegate.unwrap(iface);
        }

        @Override
        public boolean isWrapperFor(Class<?> iface) throws SQLException {
            return iface.isInstance(delegate) || delegate.isWrapperFor(iface);
        }
    }
}

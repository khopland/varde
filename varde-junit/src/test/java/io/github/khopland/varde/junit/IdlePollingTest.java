package io.github.khopland.varde.junit;

import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;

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
    private static final Duration POLL = Duration.ofMillis(50);
    private static final Duration WINDOW = Duration.ofSeconds(3);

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

        assertThat(polling).as("polling baseline").isGreaterThan(100);
        assertThat(listening * 5).as("listening (%d) vs polling (%d)", listening, polling).isLessThan(polling);
    }

    private long measureIdleCheckouts(boolean listen) throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource heartbeatPool = db.newPool(2)) {
            CountingDataSource counting = new CountingDataSource(db.dataSource());
            Varde.Builder builder = Varde.builder(counting)
                .heartbeatDataSource(heartbeatPool)
                .migrateSchema(false)
                .managePartitions(false)
                .listenNotifications(listen);
            for (int i = 0; i < TOPICS; i++) {
                builder.topic(TopicRef.of("idle-" + i, String.class),
                    TopicOptions.builder().concurrency(CONCURRENCY).batchSize(1).pollInterval(POLL).build(),
                    task -> {
                        handled.add(task.payload());
                        return Decision.success();
                    });
            }
            Varde worker = builder.build();
            worker.start();
            Varde producer = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .managePartitions(false)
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
                producer.push(TaskDraft.of(TopicRef.of("idle-0", String.class), "k", payload));
                while (!handled.contains(payload) && System.nanoTime() - t0 < Duration.ofSeconds(5).toNanos()) {
                    Thread.sleep(5);
                }
                assertThat(handled).contains(payload);
                assertThat(Duration.ofNanos(System.nanoTime() - t0)).isLessThan(Duration.ofSeconds(1));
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

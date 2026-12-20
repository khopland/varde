package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.VardeAdmin;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Optimistic locking of rate-limit overrides when two admins race to create the first one. */
class RateLimitRevisionTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;

    private final AdminStore store = new AdminStore(
        new DbClock(() -> Duration.ZERO), new BatchStore(new DbClock(() -> Duration.ZERO)));

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://localhost:" + pg.getPort() + "/postgres");
        cfg.setUsername("postgres");
        cfg.setPassword("");
        cfg.setMaximumPoolSize(4);
        ds = new HikariDataSource(cfg);
        SchemaMigrator.migrate(ds);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (ds != null) {
            ds.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    @Test
    void concurrentCreatesExpectingNoOverrideLetOnlyOneWin() throws Exception {
        String topic = "rate-limit-race";
        ensureTopic(topic);
        try (Connection first = ds.getConnection(); Connection second = ds.getConnection()) {
            first.setAutoCommit(false);
            second.setAutoCommit(false);
            int secondPid = backendPid(second);

            VardeAdmin.RateLimitOverride created =
                store.setRateLimit(first, topic, 10, Duration.ofSeconds(1), 10, "alice", 0L);
            assertThat(created.revision()).isEqualTo(1L);

            // The second create finds no committed row, so its check passes and its insert waits on the first's key
            CompletableFuture<VardeAdmin.RateLimitOverride> racing = CompletableFuture.supplyAsync(() -> {
                try {
                    return store.setRateLimit(second, topic, 5, Duration.ofSeconds(1), 5, "bob", 0L);
                } catch (SQLException e) {
                    throw new CompletionException(e);
                }
            });
            awaitWaitingOnLock(secondPid);
            first.commit();

            assertThatThrownBy(() -> racing.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(VardeAdmin.RateLimitConflictException.class);
            second.rollback();
        }

        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT (rate_limit->>'permits')::int, rate_limit->>'updated_by', (rate_limit->>'revision')::bigint"
                     + " FROM varde.topic WHERE name = ?")) {
            ps.setString(1, topic);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isEqualTo(10);
                assertThat(rs.getString(2)).isEqualTo("alice");
                assertThat(rs.getLong(3)).isEqualTo(1L);
            }
        }
    }

    @Test
    void createExpectingNoOverrideConflictsWithACommittedOne() throws Exception {
        String topic = "rate-limit-existing";
        ensureTopic(topic);
        try (Connection conn = ds.getConnection()) {
            store.setRateLimit(conn, topic, 10, Duration.ofSeconds(1), 10, "alice", 0L);
            assertThatThrownBy(() -> store.setRateLimit(conn, topic, 5, Duration.ofSeconds(1), 5, "bob", 0L))
                .isInstanceOf(VardeAdmin.RateLimitConflictException.class);
            assertThat(store.setRateLimit(conn, topic, 5, Duration.ofSeconds(1), 5, "bob", 1L).revision())
                .isEqualTo(2L);
            assertThat(store.setRateLimit(conn, topic, 6, Duration.ofSeconds(1), 6, null, null).revision())
                .isEqualTo(3L);
        }
    }

    private static void ensureTopic(String name) throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "INSERT INTO varde.topic (name) VALUES (?) ON CONFLICT (name) DO NOTHING")) {
            ps.setString(1, name);
            ps.executeUpdate();
        }
    }

    private static int backendPid(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_backend_pid()");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            int pid = rs.getInt(1);
            conn.commit();
            return pid;
        }
    }

    private static void awaitWaitingOnLock(int pid) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = ?")) {
            ps.setInt(1, pid);
            while (System.nanoTime() < deadline) {
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next() && rs.getBoolean(1)) {
                        return;
                    }
                }
                Thread.onSpinWait();
            }
        }
        throw new AssertionError("backend " + pid + " never waited on a lock");
    }
}

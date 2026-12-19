package io.github.khopland.varde.bench;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import javax.sql.DataSource;

/**
 * Coordination between the JVMs of a sustained run: rows in {@code varde_bench.control}, one per run and event
 * ({@code ready}, {@code done}).
 */
final class ClusterControl {
    private final DataSource ds;
    private final String runId;

    private ClusterControl(DataSource ds, String runId) {
        this.ds = ds;
        this.runId = runId;
    }

    static ClusterControl create(DataSource ds, String runId) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("/*bench*/ CREATE SCHEMA IF NOT EXISTS varde_bench");
            st.execute("""
                /*bench*/ CREATE TABLE IF NOT EXISTS varde_bench.control (
                    run_id text NOT NULL,
                    event  text NOT NULL,
                    at     timestamptz NOT NULL DEFAULT clock_timestamp(),
                    PRIMARY KEY (run_id, event)
                )
                """);
        }
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("/*bench*/ DELETE FROM varde_bench.control WHERE run_id = ?")) {
            ps.setString(1, runId);
            ps.executeUpdate();
        }
        return new ClusterControl(ds, runId);
    }

    /** Waits for a producer to create the control table, then returns a handle on it. */
    static ClusterControl await(DataSource ds, String runId, Duration limit) throws Exception {
        long deadline = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < deadline) {
            try (Connection conn = ds.getConnection();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("/*bench*/ SELECT to_regclass('varde_bench.control') IS NOT NULL")) {
                rs.next();
                if (rs.getBoolean(1)) {
                    return new ClusterControl(ds, runId);
                }
            }
            Thread.sleep(1_000);
        }
        throw new IllegalStateException("No producer created varde_bench.control within " + limit);
    }

    void mark(String event) throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "/*bench*/ INSERT INTO varde_bench.control (run_id, event) VALUES (?, ?) ON CONFLICT DO NOTHING")) {
            ps.setString(1, runId);
            ps.setString(2, event);
            ps.executeUpdate();
        }
    }

    boolean has(String event) throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "/*bench*/ SELECT EXISTS (SELECT 1 FROM varde_bench.control WHERE run_id = ? AND event = ?)")) {
            ps.setString(1, runId);
            ps.setString(2, event);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    void awaitEvent(String event, Duration limit) throws Exception {
        long deadline = System.nanoTime() + limit.toNanos();
        while (!has(event)) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Run " + runId + " was not marked " + event + " within " + limit);
            }
            Thread.sleep(500);
        }
    }
}

package io.github.khopland.varde.flow;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;

import org.jspecify.annotations.Nullable;

/** SQL for {@code varde.flow_checkpoint}. Every statement is rendered for the engine's schema. */
final class CheckpointStore {

    private static final String SCHEMA_RESOURCE = "/io/github/khopland/varde/flow/db/V001__varde_flow.sql";

    private static final String LOAD = """
        SELECT seq, origin_task_id, name, value_type, content_type, payload
          FROM varde.flow_checkpoint
         WHERE task_id = ?
        """;

    private static final String LOAD_ONE = """
        SELECT seq, origin_task_id, name, value_type, content_type, payload
          FROM varde.flow_checkpoint
         WHERE task_id = ? AND seq = ?
        """;

    private static final String INSERT = """
        INSERT INTO varde.flow_checkpoint
            (task_id, seq, origin_task_id, name, value_type, content_type, payload, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (task_id, seq) DO NOTHING
        """;

    /** Moves a revived dead letter's checkpoints to the task it was revived as. */
    private static final String ADOPT = "UPDATE varde.flow_checkpoint SET task_id = ? WHERE task_id = ?";

    private static final String DELETE_TASK = "DELETE FROM varde.flow_checkpoint WHERE task_id = ?";

    /**
     * Checkpoints older than the cutoff whose task is neither queued (ready, running, scheduled, held) nor
     * dead-lettered. A revive moves a task from {@code dead_letter} to {@code run_queue} in one transaction, so the
     * statement's snapshot sees it in one of the two.
     */
    private static final String PRUNE = """
        WITH doomed AS (
            SELECT c.task_id, c.seq
              FROM varde.flow_checkpoint c
             WHERE c.created_at < ?
               AND NOT EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.task_id = c.task_id)
               AND NOT EXISTS (SELECT 1 FROM varde.dead_letter d WHERE d.task_id = c.task_id)
             LIMIT ?
        )
        DELETE FROM varde.flow_checkpoint c
         USING doomed
         WHERE c.task_id = doomed.task_id AND c.seq = doomed.seq
        """;

    private final DataSource dataSource;
    private final SqlSchema schema;

    CheckpointStore(DataSource dataSource, SqlSchema schema) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = Objects.requireNonNull(schema, "schema");
    }

    /** A stored step; {@code origin} is the first task of the task's revive chain (see {@code flow_checkpoint}). */
    record Row(int seq, long origin, String name, CheckpointValues.Stored value) {}

    /** Creates the flow tables (idempotent), serialized across nodes by an advisory lock. */
    void migrate() {
        String sql = schema.render(loadResource());
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute(schema.render("SELECT pg_advisory_xact_lock(1003, 30)"));
                st.execute(sql);
                conn.commit();
            } catch (SQLException | RuntimeException e) {
                rollbackQuietly(conn, e);
                throw e;
            } finally {
                conn.setAutoCommit(prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to migrate varde flow tables", e);
        }
    }

    /**
     * A task's checkpoints. When it has none and was revived from {@code revivedFrom}, the dead letter's checkpoints
     * are moved to it first, so the revived task resumes where the dead letter stopped.
     */
    Map<Integer, Row> load(long taskId, @Nullable Long revivedFrom) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            Map<Integer, Row> rows = load(conn, taskId);
            if (rows.isEmpty() && revivedFrom != null) {
                try (PreparedStatement ps = conn.prepareStatement(schema.render(ADOPT))) {
                    ps.setLong(1, taskId);
                    ps.setLong(2, revivedFrom);
                    if (ps.executeUpdate() > 0) {
                        rows = load(conn, taskId);
                    }
                }
            }
            return rows;
        }
    }

    private Map<Integer, Row> load(Connection conn, long taskId) throws SQLException {
        Map<Integer, Row> rows = new HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(schema.render(LOAD))) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Row row = read(rs);
                    rows.put(row.seq(), row);
                }
            }
        }
        return rows;
    }

    /**
     * Stores a step result. Returns {@code null} when stored, or the row that was already there (another execution
     * of the same task, such as a worker that lost its lease, saved this step first).
     */
    @Nullable Row insert(long taskId, int seq, long origin, String name, CheckpointValues.Stored value, Instant now)
        throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            try (PreparedStatement ps = conn.prepareStatement(schema.render(INSERT))) {
                ps.setLong(1, taskId);
                ps.setInt(2, seq);
                ps.setLong(3, origin);
                ps.setString(4, name);
                ps.setString(5, value.valueType());
                ps.setString(6, value.contentType());
                ps.setBytes(7, value.payload());
                ps.setTimestamp(8, Timestamp.from(now));
                if (ps.executeUpdate() == 1) {
                    return null;
                }
            }
            try (PreparedStatement ps = conn.prepareStatement(schema.render(LOAD_ONE))) {
                ps.setLong(1, taskId);
                ps.setInt(2, seq);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return read(rs);
                    }
                }
            }
        }
        throw new SQLException("Checkpoint " + taskId + ":" + seq + " conflicted but could not be read back");
    }

    /** Deletes a task's checkpoints on {@code conn} (the task's completion transaction). */
    void deleteTask(Connection conn, long taskId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(schema.render(DELETE_TASK))) {
            ps.setLong(1, taskId);
            ps.executeUpdate();
        }
    }

    /** Deletes up to {@code limit} orphaned checkpoints created before {@code cutoff}; returns how many. */
    int pruneOrphans(Instant cutoff, int limit) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(schema.render(PRUNE))) {
            ps.setTimestamp(1, Timestamp.from(cutoff));
            ps.setInt(2, limit);
            return ps.executeUpdate();
        }
    }

    private static Row read(ResultSet rs) throws SQLException {
        byte[] payload = rs.getBytes("payload");
        return new Row(
            rs.getInt("seq"),
            rs.getLong("origin_task_id"),
            rs.getString("name"),
            new CheckpointValues.Stored(
                rs.getString("value_type"),
                rs.getString("content_type"),
                payload != null ? payload : new byte[0]));
    }

    private static String loadResource() {
        try (InputStream in = CheckpointStore.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new VardeException("Missing flow schema resource: " + SCHEMA_RESOURCE);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new VardeException("Failed to read flow schema resource: " + SCHEMA_RESOURCE, e);
        }
    }

    private static void rollbackQuietly(Connection conn, Throwable primary) {
        try {
            conn.rollback();
        } catch (SQLException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }
}

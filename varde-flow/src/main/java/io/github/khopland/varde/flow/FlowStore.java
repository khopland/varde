package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import javax.sql.DataSource;

import io.github.khopland.varde.engine.SqlSchema;

import org.jspecify.annotations.Nullable;

/**
 * SQL for workflow runs: {@code varde.flow_run}, {@code flow_event} and {@code flow_state}. Every statement is
 * rendered for the engine's schema.
 *
 * <p>Fencing: an activation takes a new {@code activation} number when it starts, and every write it makes later
 * first runs {@code UPDATE flow_run ... WHERE id = ? AND activation = ?} in the same transaction. That update locks
 * the run's row, so a newer activation's start waits for the write to commit, and a stale activation updates no row
 * and writes nothing.
 */
final class FlowStore {

    /** Open statuses: the ones {@code flow_run_open_key_uidx} covers. */
    static final String OPEN_STATUSES = "(0, 1, 2, 7, 8)";

    private static final String FIND_CLAIMING_RUN = """
        SELECT id FROM varde.flow_run
         WHERE workflow_name = ? AND business_key = ?
           AND (status IN %s OR uniqueness_mode = 0 OR unique_until > ?)
         ORDER BY created_at DESC
         LIMIT 1
        """.formatted(OPEN_STATUSES);

    private static final String INSERT_RUN = """
        INSERT INTO varde.flow_run
            (id, workflow_name, business_key, uniqueness_mode, unique_window_ms, status, workflow_version,
             input_content_type, input_payload, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)
        ON CONFLICT DO NOTHING
        """;

    private static final String FIND_RUN = """
        SELECT id, workflow_name, business_key FROM varde.flow_run WHERE id = ?
        """;

    private static final String FIND_RUN_BY_KEY = """
        SELECT id, workflow_name, business_key FROM varde.flow_run
         WHERE workflow_name = ? AND business_key = ?
         ORDER BY created_at DESC
         LIMIT 1
        """;

    /** Starts an activation; a stuck run is resumed when its revived driver task runs. */
    private static final String ACTIVATE = """
        UPDATE varde.flow_run
           SET activation = activation + 1, status = 0, updated_at = ?
         WHERE id = ? AND workflow_name = ? AND status IN (0, 1, 2, 7)
        RETURNING activation, generation, workflow_version, business_key, cancel_requested, cancel_reason,
                  input_content_type, input_payload
        """;

    private static final String LOAD_EVENTS = """
        SELECT seq, kind, name, value_type, content_type, payload
          FROM varde.flow_event
         WHERE run_id = ? AND generation = ? AND branch_path = ''
         ORDER BY seq
        """;

    /** The fence of every write; a write also resets the failed-activation count, since the run made progress. */
    private static final String FENCE = """
        UPDATE varde.flow_run SET updated_at = ?, failed_activations = 0
         WHERE id = ? AND activation = ?
        """;

    private static final String INSERT_EVENT = """
        INSERT INTO varde.flow_event
            (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
             duration_ms, created_at)
        VALUES (?, ?, '', ?, ?, ?, 0, 1, ?, ?, ?, ?, ?)
        """;

    private static final String UPSERT_STATE = """
        INSERT INTO varde.flow_state (run_id, state_key, content_type, payload, updated_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (run_id, state_key) DO UPDATE
           SET content_type = EXCLUDED.content_type, payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at
        """;

    private static final String DELETE_STATE = "DELETE FROM varde.flow_state WHERE run_id = ? AND state_key = ?";

    private static final String READ_STATE = """
        SELECT content_type, payload FROM varde.flow_state WHERE run_id = ? AND state_key = ?
        """;

    private static final String PARK = """
        UPDATE varde.flow_run SET status = 1, updated_at = ? WHERE id = ? AND activation = ?
        """;

    private static final String RUN_STATUS = """
        SELECT workflow_name, status FROM varde.flow_run WHERE id = ?
        """;

    private static final String FIND_OPEN_RUN_BY_KEY = """
        SELECT id FROM varde.flow_run
         WHERE workflow_name = ? AND business_key = ? AND status IN %s
         ORDER BY created_at DESC
         LIMIT 1
        """.formatted(OPEN_STATUSES);

    private static final String INSERT_SIGNAL = """
        INSERT INTO varde.flow_signal (run_id, signal_name, dedup_key, content_type, payload, received_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (run_id, signal_name, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
        """;

    private static final String PENDING_SIGNALS = """
        SELECT id, signal_name, content_type, payload
          FROM varde.flow_signal
         WHERE run_id = ? AND consumed_at IS NULL AND signal_name = ANY (?) AND id > ?
         ORDER BY id
         LIMIT ?
        """;

    private static final String CONSUME_SIGNAL = """
        UPDATE varde.flow_signal SET consumed_at = ?, consumed_seq = ?
         WHERE id = ? AND run_id = ? AND consumed_at IS NULL
        """;

    private static final String RECORD_FAILURE = """
        UPDATE varde.flow_run
           SET failed_activations = failed_activations + ?, error_json = ?::jsonb, updated_at = ?
         WHERE id = ? AND activation = ?
        RETURNING failed_activations
        """;

    private static final String STUCK = """
        UPDATE varde.flow_run SET status = 7, error_json = ?::jsonb, updated_at = ? WHERE id = ? AND activation = ?
        """;

    /** Finishes a run and tells {@code RunHandle.await} on every node, in one statement. */
    private static final String FINISH = """
        WITH finished AS (
            UPDATE varde.flow_run
               SET status = ?, output_content_type = ?, output_payload = ?, error_json = ?::jsonb,
                   finished_at = ?, updated_at = ?, expires_at = ?,
                   unique_until = CASE WHEN uniqueness_mode = 2
                                       THEN ?::timestamptz + unique_window_ms * interval '1 millisecond' END
             WHERE id = ? AND activation = ?
            RETURNING id
        )
        SELECT pg_notify(?, id::text) FROM finished
        """;

    private static final String READ_RESULT = """
        SELECT status, output_content_type, output_payload, cancel_reason,
               error_json->>'type' AS error_type, error_json->>'message' AS error_message,
               error_json->>'stackTrace' AS error_stack
          FROM varde.flow_run
         WHERE id = ?
        """;

    /** When the run's next scheduled activation is due (for {@link FlowTester}). */
    private static final String NEXT_DRIVER_RUN_AT = """
        SELECT min(q.run_at)
          FROM varde.run_queue q
          JOIN varde.topic t ON t.id = q.topic_id
         WHERE t.name = ? AND q.identifier = ? AND q.state = 2
        """;

    private static final String REQUEST_CANCEL = """
        UPDATE varde.flow_run
           SET cancel_requested = true,
               cancel_reason = COALESCE(cancel_reason, ?),
               updated_at = ?
         WHERE id = ? AND status IN %s
        """.formatted(OPEN_STATUSES);

    private static final String IS_CANCEL_REQUESTED = """
        SELECT cancel_requested FROM varde.flow_run WHERE id = ?
        """;

    private static final String CANCEL_REASON = """
        SELECT cancel_reason FROM varde.flow_run WHERE id = ?
        """;

    private static final String PRUNE_EXPIRED_RUNS = """
        WITH doomed AS (
            SELECT id
              FROM varde.flow_run
             WHERE expires_at IS NOT NULL AND expires_at <= ?
             LIMIT ?
        )
        DELETE FROM varde.flow_run r
         USING doomed
         WHERE r.id = doomed.id
        """;

    private final DataSource dataSource;
    private final SqlSchema schema;
    private final String doneChannel;

    FlowStore(DataSource dataSource, SqlSchema schema, String doneChannel) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.doneChannel = Objects.requireNonNull(doneChannel, "doneChannel");
    }

    DataSource dataSource() {
        return dataSource;
    }

    /** The {@code NOTIFY} channel announcing finished runs: {@code <schema>_flow_done}. */
    String doneChannel() {
        return doneChannel;
    }

    String render(String sql) {
        return schema.render(sql);
    }

    // -------------------------------------------------------------------------
    // Records
    // -------------------------------------------------------------------------

    /** A new run as inserted by {@link #insertRun}. */
    record NewRun(UUID id, String workflow, String businessKey, short uniquenessMode, @Nullable Long uniqueWindowMs,
                  int version, CheckpointValues.Stored input, Instant now) {}

    /** A run's identity. */
    record RunRef(UUID id, String workflow, String businessKey) {}

    /** What an activation starts from. */
    @SuppressWarnings("ArrayRecordComponent")
    record Activation(long activation, int generation, int version, String businessKey, boolean cancelRequested,
                      @Nullable String cancelReason, String inputContentType, byte[] input) {}

    /** A journal entry. */
    record Event(int seq, EventKind kind, String name, CheckpointValues.Stored value) {}

    /** A finished or current run as {@link RunHandle} reads it. */
    @SuppressWarnings("ArrayRecordComponent")
    record Result(RunStatus status, @Nullable String outputContentType, byte @Nullable [] output,
                  @Nullable String cancelReason, @Nullable FlowError error) {}

    // -------------------------------------------------------------------------
    // Starting runs
    // -------------------------------------------------------------------------

    /** The run that currently claims {@code (workflow, businessKey)}, if any. */
    @Nullable UUID findClaimingRun(Connection conn, String workflow, String businessKey, Instant now)
        throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FIND_CLAIMING_RUN))) {
            ps.setString(1, workflow);
            ps.setString(2, businessKey);
            ps.setTimestamp(3, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1, UUID.class) : null;
            }
        }
    }

    /** Inserts a run; false when another run claims its key (or won a concurrent start). */
    boolean insertRun(Connection conn, NewRun run) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_RUN))) {
            ps.setObject(1, run.id());
            ps.setString(2, run.workflow());
            ps.setString(3, run.businessKey());
            ps.setShort(4, run.uniquenessMode());
            if (run.uniqueWindowMs() != null) {
                ps.setLong(5, run.uniqueWindowMs());
            } else {
                ps.setNull(5, Types.BIGINT);
            }
            ps.setInt(6, run.version());
            ps.setString(7, run.input().contentType());
            ps.setBytes(8, run.input().payload());
            ps.setTimestamp(9, Timestamp.from(run.now()));
            ps.setTimestamp(10, Timestamp.from(run.now()));
            return ps.executeUpdate() == 1;
        }
    }

    @Nullable RunRef findRun(UUID id) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FIND_RUN))) {
            ps.setObject(1, id);
            return readRef(ps);
        }
    }

    /** The newest run of {@code workflow} with {@code businessKey}. */
    @Nullable RunRef findRun(String workflow, String businessKey) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FIND_RUN_BY_KEY))) {
            ps.setString(1, workflow);
            ps.setString(2, businessKey);
            return readRef(ps);
        }
    }

    private static @Nullable RunRef readRef(PreparedStatement ps) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            if (!rs.next()) {
                return null;
            }
            return new RunRef(rs.getObject("id", UUID.class), rs.getString("workflow_name"),
                rs.getString("business_key"));
        }
    }

    // -------------------------------------------------------------------------
    // Activations
    // -------------------------------------------------------------------------

    /** Starts an activation of an open run, or returns null when the run is finished or gone. */
    @Nullable Activation activate(UUID runId, String workflow, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(ACTIVATE))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            ps.setString(3, workflow);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                byte[] input = rs.getBytes("input_payload");
                return new Activation(
                    rs.getLong("activation"),
                    rs.getInt("generation"),
                    rs.getInt("workflow_version"),
                    rs.getString("business_key"),
                    rs.getBoolean("cancel_requested"),
                    rs.getString("cancel_reason"),
                    rs.getString("input_content_type"),
                    input != null ? input : new byte[0]);
            }
        }
    }

    Map<Integer, Event> loadEvents(UUID runId, int generation) throws SQLException {
        Map<Integer, Event> events = new HashMap<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(LOAD_EVENTS))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    byte[] payload = rs.getBytes("payload");
                    String contentType = rs.getString("content_type");
                    Event event = new Event(
                        rs.getInt("seq"),
                        EventKind.of(rs.getShort("kind")),
                        rs.getString("name"),
                        new CheckpointValues.Stored(rs.getString("value_type"),
                            contentType != null ? contentType : CheckpointValues.VOID,
                            payload != null ? payload : new byte[0]));
                    events.put(event.seq(), event);
                }
            }
        }
        return events;
    }

    /** Runs the fence of an activation on {@code conn}; false when a newer activation took over. */
    boolean fence(Connection conn, UUID runId, long activation, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FENCE))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            return ps.executeUpdate() == 1;
        }
    }

    void insertEvent(Connection conn, UUID runId, int generation, int seq, EventKind kind, String name,
                     CheckpointValues.Stored value, long durationMs, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_EVENT))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, seq);
            ps.setShort(4, kind.code());
            ps.setString(5, name);
            ps.setString(6, value.valueType());
            ps.setString(7, value.contentType());
            ps.setBytes(8, value.payload());
            ps.setInt(9, (int) Math.min(Integer.MAX_VALUE, Math.max(0, durationMs)));
            ps.setTimestamp(10, Timestamp.from(now));
            ps.executeUpdate();
        }
    }

    void writeState(Connection conn, UUID runId, String key, CheckpointValues.@Nullable Stored value, Instant now)
        throws SQLException {
        if (value == null) {
            try (PreparedStatement ps = conn.prepareStatement(render(DELETE_STATE))) {
                ps.setObject(1, runId);
                ps.setString(2, key);
                ps.executeUpdate();
            }
            return;
        }
        try (PreparedStatement ps = conn.prepareStatement(render(UPSERT_STATE))) {
            ps.setObject(1, runId);
            ps.setString(2, key);
            ps.setString(3, value.contentType());
            ps.setBytes(4, value.payload());
            ps.setTimestamp(5, Timestamp.from(now));
            ps.executeUpdate();
        }
    }

    /** {@code [content_type, payload]} of a state value, or null. */
    CheckpointValues.@Nullable Stored readState(UUID runId, String key) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(READ_STATE))) {
            ps.setObject(1, runId);
            ps.setString(2, key);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                byte[] payload = rs.getBytes("payload");
                return new CheckpointValues.Stored(null, rs.getString("content_type"),
                    payload != null ? payload : new byte[0]);
            }
        }
    }

    /** Marks the run waiting on {@code conn} (the driver task's completion transaction), unless fenced out. */
    void park(Connection conn, UUID runId, long activation, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(PARK))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            ps.executeUpdate();
        }
    }

    /** A run's workflow and status, or null when it does not exist. */
    record RunState(String workflow, RunStatus status) {}

    @Nullable RunState runState(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(RUN_STATUS))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? new RunState(rs.getString(1), RunStatus.of(rs.getShort(2))) : null;
            }
        }
    }

    /** The newest open run of {@code workflow} for {@code businessKey}. */
    @Nullable UUID findOpenRun(Connection conn, String workflow, String businessKey) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FIND_OPEN_RUN_BY_KEY))) {
            ps.setString(1, workflow);
            ps.setString(2, businessKey);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1, UUID.class) : null;
            }
        }
    }

    /** Stores a signal; false when one with the same name and dedup key was already stored. */
    boolean insertSignal(Connection conn, UUID runId, String name, @Nullable String dedupKey,
                         CheckpointValues.Stored payload, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_SIGNAL))) {
            ps.setObject(1, runId);
            ps.setString(2, name);
            ps.setString(3, dedupKey);
            ps.setString(4, payload.contentType());
            ps.setBytes(5, payload.payload());
            ps.setTimestamp(6, Timestamp.from(now));
            return ps.executeUpdate() == 1;
        }
    }

    /** An unconsumed signal. */
    record PendingSignal(long id, String name, CheckpointValues.Stored payload) {}

    /** Up to {@code limit} unconsumed signals named in {@code names} with ids above {@code afterId}, oldest first. */
    List<PendingSignal> pendingSignals(UUID runId, String[] names, long afterId, int limit)
        throws SQLException {
        List<PendingSignal> signals = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(PENDING_SIGNALS))) {
            ps.setObject(1, runId);
            ps.setArray(2, conn.createArrayOf("text", names));
            ps.setLong(3, afterId);
            ps.setInt(4, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    byte[] payload = rs.getBytes("payload");
                    signals.add(new PendingSignal(rs.getLong("id"), rs.getString("signal_name"),
                        new CheckpointValues.Stored(null, rs.getString("content_type"),
                            payload != null ? payload : new byte[0])));
                }
            }
        }
        return signals;
    }

    /** Marks a signal consumed by the journal entry at {@code seq}; false if it already was. */
    boolean consumeSignal(Connection conn, UUID runId, long signalId, int seq, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CONSUME_SIGNAL))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setInt(2, seq);
            ps.setLong(3, signalId);
            ps.setObject(4, runId);
            return ps.executeUpdate() == 1;
        }
    }

    /**
     * Records a failed activation and returns how many failed in a row (including this one, unless
     * {@code counted} is false), or null when fenced out.
     */
    @Nullable Integer recordFailure(UUID runId, long activation, boolean counted, FlowError error, Instant now)
        throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(RECORD_FAILURE))) {
            ps.setInt(1, counted ? 1 : 0);
            ps.setString(2, toJson(error));
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setObject(4, runId);
            ps.setLong(5, activation);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : null;
            }
        }
    }

    /** Marks the run stuck; false when fenced out. */
    boolean stuck(UUID runId, long activation, FlowError error, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(STUCK))) {
            ps.setString(1, toJson(error));
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            ps.setLong(4, activation);
            return ps.executeUpdate() == 1;
        }
    }

    /** Finishes the run as completed (with {@code output}) or failed (with {@code error}); false when fenced out. */
    boolean finish(UUID runId, long activation, RunStatus status, CheckpointValues.@Nullable Stored output,
                   @Nullable FlowError error, Instant now, Instant expiresAt) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FINISH))) {
            ps.setShort(1, status.code());
            ps.setString(2, output != null ? output.contentType() : null);
            ps.setBytes(3, output != null ? output.payload() : null);
            ps.setString(4, error != null ? toJson(error) : null);
            ps.setTimestamp(5, Timestamp.from(now));
            ps.setTimestamp(6, Timestamp.from(now));
            ps.setTimestamp(7, Timestamp.from(expiresAt));
            ps.setTimestamp(8, Timestamp.from(now));
            ps.setObject(9, runId);
            ps.setLong(10, activation);
            ps.setString(11, doneChannel);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    @Nullable Result readResult(UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(READ_RESULT))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                String errorType = rs.getString("error_type");
                FlowError error = errorType == null ? null
                    : new FlowError(errorType, rs.getString("error_message"), rs.getString("error_stack"));
                return new Result(
                    RunStatus.of(rs.getShort("status")),
                    rs.getString("output_content_type"),
                    rs.getBytes("output_payload"),
                    rs.getString("cancel_reason"),
                    error);
            }
        }
    }

    @Nullable Instant nextDriverRunAt(String topic, UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(NEXT_DRIVER_RUN_AT))) {
            ps.setString(1, topic);
            ps.setString(2, runId.toString());
            try (ResultSet rs = ps.executeQuery()) {
                Timestamp at = rs.next() ? rs.getTimestamp(1) : null;
                return at != null ? at.toInstant() : null;
            }
        }
    }

    /** Marks an open run for cancellation; false if the run does not exist or is already terminal. */
    boolean requestCancel(Connection conn, UUID runId, @Nullable String reason, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(REQUEST_CANCEL))) {
            ps.setString(1, reason);
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            return ps.executeUpdate() == 1;
        }
    }

    boolean isCancelRequested(UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(IS_CANCEL_REQUESTED))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    @Nullable String cancelReason(UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(CANCEL_REASON))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    /** Deletes up to {@code limit} expired terminal runs ({@code expires_at <= now}); returns how many. */
    int pruneExpiredRuns(Instant now, int limit) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(PRUNE_EXPIRED_RUNS))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setInt(2, limit);
            return ps.executeUpdate();
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    static String toJson(FlowError error) {
        StringBuilder sb = new StringBuilder(128).append("{\"type\":");
        appendJsonString(sb, error.type());
        if (error.message() != null) {
            sb.append(",\"message\":");
            appendJsonString(sb, error.message());
        }
        if (error.stackTrace() != null) {
            sb.append(",\"stackTrace\":");
            appendJsonString(sb, error.stackTrace());
        }
        return sb.append('}').toString();
    }

    private static void appendJsonString(StringBuilder sb, String value) {
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    // Postgres jsonb rejects \u0000; drop it.
                    if (c == 0) {
                        continue;
                    }
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }
}

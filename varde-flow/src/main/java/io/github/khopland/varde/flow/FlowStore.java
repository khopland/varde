package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import javax.sql.DataSource;

import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.QueryTimeouts;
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

    private static final String SQL_DIR = "/io/github/khopland/varde/flow/sql/";

    /**
     * Loads {@code sql/<name>.sql}, expanding {@code {{open_statuses}}}, {@code {{run_info_columns}}} and
     * {@code {{events_after}}} (the {@code fragment_*} files) once, when the statement constants are initialized.
     */
    static String sql(String name) {
        String text = ExtensionJdbc.loadSqlResource(FlowStore.class, SQL_DIR + name + ".sql")
            .replace("{{open_statuses}}", OPEN_STATUSES);
        if (text.contains("{{run_info_columns}}")) {
            text = text.replace("{{run_info_columns}}", fragment("run_info_columns"));
        }
        if (text.contains("{{events_after}}")) {
            text = text.replace("{{events_after}}", fragment("events_after"));
        }
        if (text.contains("{{")) {
            throw new IllegalStateException("Unexpanded placeholder in " + name + ".sql");
        }
        return text;
    }

    /** A {@code fragment_<name>.sql} file, trimmed for inlining into a statement. */
    static String fragment(String name) {
        return ExtensionJdbc.loadSqlResource(FlowStore.class, SQL_DIR + "fragment_" + name + ".sql").strip();
    }

    private static final String FIND_CLAIMING_RUN = sql("find_claiming_run");

    private static final String INSERT_RUN = sql("insert_run");

    private static final String INSERT_CHILD_RUN = sql("insert_child_run");

    private static final String FIND_RUN = sql("find_run");

    private static final String FIND_RUN_BY_KEY = sql("find_run_by_key");

    /** Starts an activation; a stuck run is resumed when its revived driver task runs, and COMPENSATING stays COMPENSATING. */
    private static final String ACTIVATE = sql("activate");

    private static final String LOAD_EVENTS = sql("load_events");

    /** The fence of every write; a write also resets the failed-activation count, since the run made progress. */
    private static final String FENCE = sql("fence");

    private static final String INSERT_EVENT = sql("insert_event");

    /** Fused fence + event insert in one auto-commit statement (1 RTT instead of BEGIN + fence + insert + COMMIT). */
    private static final String FENCED_INSERT_EVENT = sql("fenced_insert_event");

    private static final String FENCED_UPSERT_STATE_EVENT = sql("fenced_upsert_state_event");

    private static final String FENCED_DELETE_STATE_EVENT = sql("fenced_delete_state_event");

    private static final String READ_STATE = sql("read_state");

    private static final String PARK = sql("park");

    private static final String RUN_STATUS = sql("run_status");

    private static final String FIND_OPEN_RUN_BY_KEY = sql("find_open_run_by_key");

    private static final String INSERT_SIGNAL = sql("insert_signal");

    private static final String PENDING_SIGNALS = sql("pending_signals");

    private static final String CONSUME_SIGNAL = sql("consume_signal");

    private static final String RECORD_FAILURE = sql("record_failure");

    private static final String STUCK = sql("stuck");

    private static final String BEGIN_COMPENSATION = sql("begin_compensation");

    /** The entry is there already when a run that got stuck while compensating was revived and failed forward again. */
    private static final String BEGIN_COMPENSATION_WITH_ERROR = sql("begin_compensation_with_error");

    private static final String COMPENSATION_FAILED = sql("compensation_failed");

    private static final String CONTINUE_AS_NEW = sql("continue_as_new");

    /** Earlier generations are never replayed again, and an entity workflow can have any number of them. */
    private static final String PRUNE_EARLIER_GENERATIONS = sql("prune_earlier_generations");

    /** Keeps recent deduplication keys, so a signal delivered twice around a continueAsNew is still dropped. */
    private static final String PRUNE_CONSUMED_SIGNALS = sql("prune_consumed_signals");

    /** Waits for a write that is still committing (it holds the run's row) and checks the fence, changing nothing. */
    private static final String LOCK_RUN = sql("lock_run");

    /** Finishes a run and tells {@code RunHandle.await} on every node, in one statement. */
    private static final String FINISH = sql("finish");

    private static final String READ_RESULT = sql("read_result");

    /** When the run's next scheduled activation is due (for {@link FlowTester}). */
    private static final String NEXT_DRIVER_RUN_AT = sql("next_driver_run_at");

    /** When the next scheduled activation of a run or any of its descendants is due (for {@link FlowTester}). */
    private static final String NEXT_TREE_RUN_AT = sql("next_tree_run_at");

    /** A run that gave up compensating goes back to COMPENSATING, since an activation skips COMPENSATION_FAILED runs. */
    private static final String REQUEST_CANCEL = sql("request_cancel");

    /** Marks open descendants whose on_parent_cancel = PROPAGATE (0) as cancel_requested. */
    private static final String PROPAGATE_CANCEL = sql("propagate_cancel");

    private static final String IS_CANCEL_REQUESTED = sql("is_cancel_requested");

    private static final String CANCEL_REASON = sql("cancel_reason");

    private static final String PRUNE_EXPIRED_RUNS = sql("prune_expired_runs");

    private static final String SCHEMA_RESOURCE = "/io/github/khopland/varde/flow/db/V001__varde_flow.sql";

    private final DataSource dataSource;
    private final SqlSchema schema;
    private final String doneChannel;

    FlowStore(DataSource dataSource, SqlSchema schema, String doneChannel) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.doneChannel = Objects.requireNonNull(doneChannel, "doneChannel");
    }

    /** The same store, whose statements fail once they have run for {@code timeout}. */
    FlowStore withQueryTimeout(Duration timeout) {
        return new FlowStore(QueryTimeouts.wrap(dataSource, timeout), schema, doneChannel);
    }

    /** The versioned schema scripts under {@code db/}, in order. */
    static final List<String> SCRIPT_NAMES = List.of(SCHEMA_RESOURCE.substring(SCHEMA_RESOURCE.lastIndexOf('/') + 1));

    /** Creates the flow tables (idempotent), serialized across nodes by an advisory lock. */
    void migrate() {
        migrate(dataSource, schema);
    }

    /** Creates the flow tables in {@code schema} (idempotent), serialized across nodes by an advisory lock. */
    static void migrate(DataSource dataSource, SqlSchema schema) {
        ExtensionJdbc.migrateSchema(schema.wrap(dataSource), 30,
            ExtensionJdbc.loadSqlResource(FlowStore.class, SCHEMA_RESOURCE),
            "Failed to migrate varde flow tables");
    }

    /** The schema scripts rendered for {@code schema}, in order. */
    static List<String> script(SqlSchema schema) {
        return List.of(schema.render(ExtensionJdbc.loadSqlResource(FlowStore.class, SCHEMA_RESOURCE)));
    }

    /** For {@code finally} blocks: a broken connection must not replace the failure that broke it. */
    static void restoreAutoCommit(Connection conn, boolean autoCommit) {
        ExtensionJdbc.restoreAutoCommit(conn, autoCommit);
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

    /** A new child run as inserted by {@link #insertChildRun}. */
    record NewChildRun(UUID id, String workflow, String businessKey, short uniquenessMode, @Nullable Long uniqueWindowMs,
                       int version, UUID parentRunId, String parentBranchPath, int parentSeq, short onParentCancel,
                       CheckpointValues.Stored input, Instant now) {}

    /** A run's identity. */
    record RunRef(UUID id, String workflow, String businessKey) {}

    /** A parent run to wake when a child reaches a terminal state. */
    record ParentRef(UUID id, String workflow, RunStatus status) {}

    /** Outcome of {@link #finish} or {@link FlowAdminStore#terminate}. */
    record FinishResult(boolean finished, @Nullable ParentRef parent) {}

    /** What an activation starts from. */
    @SuppressWarnings("ArrayRecordComponent")
    record Activation(long activation, int generation, RunStatus status, int version, String businessKey,
                      boolean cancelRequested, @Nullable String cancelReason, String inputContentType, byte[] input,
                      @Nullable FlowError error) {
        boolean compensating() {
            return status == RunStatus.COMPENSATING;
        }
    }

    /** A journal entry. */
    record Event(int seq, EventKind kind, String name, short status, CheckpointValues.Stored value,
                 @Nullable FlowError error) {}

    /** A finished or current run as {@link RunHandle} reads it. */
    @SuppressWarnings("ArrayRecordComponent")
    record Result(RunStatus status, @Nullable String outputContentType, byte @Nullable [] output,
                  @Nullable String cancelReason, @Nullable FlowError error, @Nullable UUID parentRunId) {}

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

    /** Inserts a child run linked to {@code run.parentRunId()}; false when another run claims its key. */
    boolean insertChildRun(Connection conn, NewChildRun run) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_CHILD_RUN))) {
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
            ps.setObject(7, run.parentRunId());
            ps.setString(8, run.parentBranchPath());
            ps.setInt(9, run.parentSeq());
            ps.setShort(10, run.onParentCancel());
            ps.setString(11, run.input().contentType());
            ps.setBytes(12, run.input().payload());
            ps.setTimestamp(13, Timestamp.from(run.now()));
            ps.setTimestamp(14, Timestamp.from(run.now()));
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

    /** An activation and its loaded journal, fetched on a single borrowed connection. */
    record ActivatedRun(Activation activation, Map<String, Map<Integer, Event>> journal) {}

    /** Starts an activation of an open run and loads its journal on one connection, or returns null when finished/gone. */
    @Nullable ActivatedRun activateWithJournal(UUID runId, String workflow, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            Activation activation;
            try (PreparedStatement ps = conn.prepareStatement(render(ACTIVATE))) {
                ps.setTimestamp(1, Timestamp.from(now));
                ps.setObject(2, runId);
                ps.setString(3, workflow);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return null;
                    }
                    byte[] input = rs.getBytes("input_payload");
                    String errorType = rs.getString("error_type");
                    FlowError error = errorType == null ? null
                        : new FlowError(errorType, rs.getString("error_message"), rs.getString("error_stack"));
                    activation = new Activation(
                        rs.getLong("activation"),
                        rs.getInt("generation"),
                        RunStatus.of(rs.getShort("status")),
                        rs.getInt("workflow_version"),
                        rs.getString("business_key"),
                        rs.getBoolean("cancel_requested"),
                        rs.getString("cancel_reason"),
                        rs.getString("input_content_type"),
                        input != null ? input : new byte[0],
                        error);
                }
            }
            // Separate auto-commit statement on the same connection takes a fresh READ COMMITTED snapshot
            // after ACTIVATE waited on any in-flight fenced write's row lock.
            return new ActivatedRun(activation, loadJournal(conn, runId, activation.generation()));
        }
    }

    private Map<String, Map<Integer, Event>> loadJournal(Connection conn, UUID runId, int generation)
        throws SQLException {
        Map<String, Map<Integer, Event>> byBranch = new HashMap<>();
        try (PreparedStatement ps = conn.prepareStatement(render(LOAD_EVENTS))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String branchPath = rs.getString("branch_path");
                    byte[] payload = rs.getBytes("payload");
                    String contentType = rs.getString("content_type");
                    String errorType = rs.getString("error_type");
                    FlowError error = errorType == null ? null
                        : new FlowError(errorType, rs.getString("error_message"), rs.getString("error_stack"));
                    Event event = new Event(
                        rs.getInt("seq"),
                        EventKind.of(rs.getShort("kind")),
                        rs.getString("name"),
                        rs.getShort("status"),
                        new CheckpointValues.Stored(rs.getString("value_type"),
                            contentType != null ? contentType : CheckpointValues.VOID,
                            payload != null ? payload : new byte[0]),
                        error);
                    byBranch.computeIfAbsent(branchPath, _ -> new HashMap<>()).put(event.seq(), event);
                }
            }
        }
        return byBranch;
    }

    /**
     * The journal as it is once every write in flight has committed, or null when fenced out. An activation reads it
     * again to see what the losing branches of a race recorded before they stopped.
     */
    @Nullable Map<String, Map<Integer, Event>> reloadJournal(UUID runId, long activation, int generation)
        throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            try (PreparedStatement ps = conn.prepareStatement(render(LOCK_RUN))) {
                ps.setObject(1, runId);
                ps.setLong(2, activation);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return null;
                    }
                }
            }
            return loadJournal(conn, runId, generation);
        }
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

    /** Single-statement auto-commit fence + event insert; returns false when fenced out. */
    boolean fencedInsertEvent(UUID runId, long activation, int generation, String branchPath, int seq, EventKind kind,
                              String name, short status, CheckpointValues.Stored value, @Nullable FlowError error,
                              long durationMs, Instant now) throws SQLException {
        Timestamp ts = Timestamp.from(now);
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FENCED_INSERT_EVENT))) {
            ps.setTimestamp(1, ts);
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            ps.setInt(4, generation);
            ps.setString(5, branchPath);
            ps.setInt(6, seq);
            ps.setShort(7, kind.code());
            ps.setString(8, name);
            ps.setShort(9, status);
            ps.setString(10, value.valueType());
            ps.setString(11, value.contentType());
            ps.setBytes(12, value.payload());
            ps.setString(13, error != null ? toJson(error) : null);
            ps.setInt(14, (int) Math.min(Integer.MAX_VALUE, Math.max(0, durationMs)));
            ps.setTimestamp(15, ts);
            return ps.executeUpdate() == 1;
        }
    }

    /** Single-statement auto-commit fence + state upsert/delete + journal event; returns false when fenced out. */
    boolean fencedPublishState(UUID runId, long activation, int generation, String branchPath, int seq,
                               String key, CheckpointValues.@Nullable Stored state, Instant now) throws SQLException {
        Timestamp ts = Timestamp.from(now);
        CheckpointValues.Stored voidVal = CheckpointValues.voidResult();
        if (state == null) {
            try (Connection conn = dataSource.getConnection();
                 PreparedStatement ps = conn.prepareStatement(render(FENCED_DELETE_STATE_EVENT))) {
                ps.setTimestamp(1, ts);
                ps.setObject(2, runId);
                ps.setLong(3, activation);
                ps.setString(4, key);
                ps.setInt(5, generation);
                ps.setString(6, branchPath);
                ps.setInt(7, seq);
                ps.setShort(8, EventKind.STATE.code());
                ps.setString(9, key);
                ps.setString(10, voidVal.contentType());
                ps.setBytes(11, voidVal.payload());
                ps.setTimestamp(12, ts);
                return ps.executeUpdate() == 1;
            }
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FENCED_UPSERT_STATE_EVENT))) {
            ps.setTimestamp(1, ts);
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            ps.setString(4, key);
            ps.setString(5, state.contentType());
            ps.setBytes(6, state.payload());
            ps.setTimestamp(7, ts);
            ps.setInt(8, generation);
            ps.setString(9, branchPath);
            ps.setInt(10, seq);
            ps.setShort(11, EventKind.STATE.code());
            ps.setString(12, key);
            ps.setString(13, voidVal.contentType());
            ps.setBytes(14, voidVal.payload());
            ps.setTimestamp(15, ts);
            return ps.executeUpdate() == 1;
        }
    }

    void insertEvent(Connection conn, UUID runId, int generation, String branchPath, int seq, EventKind kind,
                     String name, CheckpointValues.Stored value, long durationMs, Instant now) throws SQLException {
        insertEvent(conn, runId, generation, branchPath, seq, kind, name, (short) 0, value, null, durationMs, now);
    }

    void insertEvent(Connection conn, UUID runId, int generation, String branchPath, int seq, EventKind kind,
                     String name, short status, CheckpointValues.Stored value, @Nullable FlowError error,
                     long durationMs, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_EVENT))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setString(3, branchPath);
            ps.setInt(4, seq);
            ps.setShort(5, kind.code());
            ps.setString(6, name);
            ps.setShort(7, status);
            ps.setString(8, value.valueType());
            ps.setString(9, value.contentType());
            ps.setBytes(10, value.payload());
            ps.setString(11, error != null ? toJson(error) : null);
            ps.setInt(12, (int) Math.min(Integer.MAX_VALUE, Math.max(0, durationMs)));
            ps.setTimestamp(13, Timestamp.from(now));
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

    /** Marks a signal consumed by the journal entry at {@code seq} of {@code branchPath}; false if it already was. */
    boolean consumeSignal(Connection conn, UUID runId, long signalId, int generation, String branchPath, int seq,
                          Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CONSUME_SIGNAL))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setInt(2, generation);
            ps.setString(3, branchPath);
            ps.setInt(4, seq);
            ps.setLong(5, signalId);
            ps.setObject(6, runId);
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

    /** Transitions the run to COMPENSATING, resetting failed_activations for compensation retries; false when fenced out. */
    boolean beginCompensation(UUID runId, long activation, int generation, @Nullable FlowError forwardError,
                              Instant now) throws SQLException {
        Timestamp ts = Timestamp.from(now);
        if (forwardError == null) {
            try (Connection conn = dataSource.getConnection();
                 PreparedStatement ps = conn.prepareStatement(render(BEGIN_COMPENSATION))) {
                ps.setString(1, null);
                ps.setTimestamp(2, ts);
                ps.setObject(3, runId);
                ps.setLong(4, activation);
                return ps.executeUpdate() == 1;
            }
        }
        String errorJson = toJson(forwardError);
        CheckpointValues.Stored voidVal = CheckpointValues.voidResult();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(BEGIN_COMPENSATION_WITH_ERROR))) {
            ps.setString(1, errorJson);
            ps.setTimestamp(2, ts);
            ps.setObject(3, runId);
            ps.setLong(4, activation);
            ps.setInt(5, generation);
            ps.setShort(6, EventKind.STEP.code());
            ps.setString(7, voidVal.contentType());
            ps.setBytes(8, voidVal.payload());
            ps.setString(9, errorJson);
            ps.setTimestamp(10, ts);
            return ps.executeUpdate() == 1;
        }
    }

    /** Marks the run COMPENSATION_FAILED; false when fenced out. */
    boolean compensationFailed(UUID runId, long activation, FlowError error, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(COMPENSATION_FAILED))) {
            ps.setString(1, toJson(error));
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            ps.setLong(4, activation);
            return ps.executeUpdate() == 1;
        }
    }

    /**
     * Advances the run from {@code generation} to the next one with new input, deleting the journal and the consumed
     * signals it no longer needs; false when fenced out. Consumed deduplication keys stay until
     * {@code dedupKeepAfter}.
     */
    boolean continueAsNew(Connection conn, UUID runId, long activation, int generation,
                          CheckpointValues.Stored nextInput, Instant now, Instant dedupKeepAfter) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CONTINUE_AS_NEW))) {
            ps.setString(1, nextInput.contentType());
            ps.setBytes(2, nextInput.payload());
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setObject(4, runId);
            ps.setLong(5, activation);
            if (ps.executeUpdate() != 1) {
                return false;
            }
        }
        try (PreparedStatement ps = conn.prepareStatement(render(PRUNE_EARLIER_GENERATIONS))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation + 1);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement(render(PRUNE_CONSUMED_SIGNALS))) {
            ps.setObject(1, runId);
            ps.setTimestamp(2, Timestamp.from(dedupKeepAfter));
            ps.executeUpdate();
        }
        return true;
    }

    /**
     * Finishes the run on {@code conn} as completed (with {@code output}) or failed (with {@code error}), and reports
     * any parent to wake. Runs in the driver task's completion transaction: the wake-ups it calls for commit with it.
     */
    FinishResult finish(Connection conn, UUID runId, long activation, RunStatus status,
                        CheckpointValues.@Nullable Stored output, @Nullable FlowError error, Instant now,
                        Instant expiresAt) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FINISH))) {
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
                return readFinishResult(rs);
            }
        }
    }

    static FinishResult readFinishResult(ResultSet rs) throws SQLException {
        if (!rs.next()) {
            return new FinishResult(false, null);
        }
        UUID parentId = rs.getObject("parent_id", UUID.class);
        if (parentId == null) {
            return new FinishResult(true, null);
        }
        return new FinishResult(true, new ParentRef(parentId, rs.getString("parent_workflow"),
            RunStatus.of(rs.getShort("parent_status"))));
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
                    error,
                    rs.getObject("parent_run_id", UUID.class));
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

    /** The earliest scheduled activation of {@code runId} or of any child run under it, at any depth. */
    @Nullable Instant nextTreeRunAt(UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(NEXT_TREE_RUN_AT))) {
            ps.setObject(1, runId);
            ps.setString(2, WorkflowDefinition.TOPIC_PREFIX);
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

    /** Marks all open propagating descendants of {@code parentRunId} for cancellation and returns them. */
    List<RunRef> propagateCancel(Connection conn, UUID parentRunId, @Nullable String reason, Instant now)
        throws SQLException {
        List<RunRef> cancelled = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(render(PROPAGATE_CANCEL))) {
            ps.setObject(1, parentRunId);
            ps.setString(2, reason);
            ps.setTimestamp(3, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    cancelled.add(new RunRef(rs.getObject("id", UUID.class), rs.getString("workflow_name"),
                        rs.getString("business_key")));
                }
            }
        }
        return cancelled;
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
        try (Connection conn = dataSource.getConnection()) {
            return cancelReason(conn, runId);
        }
    }

    @Nullable String cancelReason(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CANCEL_REASON))) {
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

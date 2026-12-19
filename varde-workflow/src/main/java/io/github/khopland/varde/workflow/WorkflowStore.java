package io.github.khopland.varde.workflow;

import java.sql.Array;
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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;

import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.QueryTimeouts;
import io.github.khopland.varde.engine.SqlSchema;

import org.jspecify.annotations.Nullable;

/**
 * Plain-SQL persistence for {@code varde.workflow_run}, {@code workflow_event}, {@code workflow_signal},
 * and {@code workflow_state}. Supports both bulk batch operations (for wave-coalescing activations) and
 * single-run transactional operations.
 */
final class WorkflowStore {

    static final String OPEN_STATUSES = "(0, 1, 2, 7, 8)";
    static final List<String> SCRIPT_NAMES = List.of("V001__varde_workflow.sql");
    private static final String SCRIPT_DIR = "/io/github/khopland/varde/workflow/db/";
    private static final String SQL_DIR = "/io/github/khopland/varde/workflow/sql/";

    static String sql(String name) {
        String text = ExtensionJdbc.loadSqlResource(WorkflowStore.class, SQL_DIR + name + ".sql")
            .replace("{{open_statuses}}", OPEN_STATUSES);
        if (text.contains("{{run_info_columns}}")) {
            text = text.replace("{{run_info_columns}}", fragment("run_info_columns"));
        }
        if (text.contains("{{")) {
            throw new IllegalStateException("Unexpanded placeholder in " + name + ".sql");
        }
        return text;
    }

    static String fragment(String name) {
        return ExtensionJdbc.loadSqlResource(WorkflowStore.class, SQL_DIR + "fragment_" + name + ".sql").strip();
    }

    static List<String> script(SqlSchema schema) {
        List<String> out = new ArrayList<>(SCRIPT_NAMES.size());
        for (String name : SCRIPT_NAMES) {
            out.add(schema.render(ExtensionJdbc.loadSqlResource(WorkflowStore.class, SCRIPT_DIR + name)));
        }
        return List.copyOf(out);
    }

    static void migrate(DataSource dataSource, SqlSchema schema) {
        ExtensionJdbc.inTransactionVoid(dataSource, "Failed to migrate Varde Workflow schema", conn -> {
            try (java.sql.Statement st = conn.createStatement()) {
                for (String ddl : script(schema)) {
                    st.execute(ddl);
                }
            }
        });
    }

    // ---- Statements ----
    private static final String ACTIVATE_BATCH = sql("activate_batch");
    private static final String LOAD_EVENTS_BATCH = sql("load_events_batch");
    private static final String FENCED_INSERT_EVENTS_BATCH = sql("fenced_insert_events_batch");
    private static final String FENCED_INSERT_EVENT = sql("fenced_insert_event");
    private static final String INSERT_EVENT = sql("insert_event");
    private static final String FENCED_UPSERT_STATE = sql("fenced_upsert_state");
    private static final String FENCED_DELETE_STATE = sql("fenced_delete_state");
    private static final String READ_STATE = sql("read_state");
    private static final String PARK_BATCH = sql("park_batch");
    private static final String PARK = sql("park");
    private static final String FINISH = sql("finish");
    private static final String FENCE = sql("fence");
    private static final String LOCK_RUN = sql("lock_run");
    private static final String RECORD_FAILURE = sql("record_failure");
    private static final String STUCK = sql("stuck");
    private static final String BEGIN_COMPENSATION = sql("begin_compensation");
    private static final String COMPENSATION_FAILED = sql("compensation_failed");
    private static final String CONTINUE_AS_NEW = sql("continue_as_new");
    private static final String PRUNE_EARLIER_GENERATIONS = sql("prune_earlier_generations");
    private static final String PRUNE_CONSUMED_SIGNALS = sql("prune_consumed_signals");
    private static final String PRUNE_EXPIRED_RUNS = sql("prune_expired_runs");
    private static final String INSERT_RUN = sql("insert_run");
    private static final String INSERT_CHILD_RUN = sql("insert_child_run");
    private static final String FIND_CLAIMING_RUN = sql("find_claiming_run");
    private static final String FIND_OPEN_RUN_BY_KEY = sql("find_open_run_by_key");
    private static final String FIND_RUN = sql("find_run");
    private static final String FIND_RUN_BY_KEY = sql("find_run_by_key");
    private static final String RUN_STATUS = sql("run_status");
    private static final String READ_RESULT = sql("read_result");
    private static final String INSERT_SIGNAL = sql("insert_signal");
    private static final String PENDING_SIGNALS = sql("pending_signals");
    private static final String CONSUME_SIGNAL = sql("consume_signal");
    private static final String REQUEST_CANCEL = sql("request_cancel");
    private static final String PROPAGATE_CANCEL = sql("propagate_cancel");
    private static final String IS_CANCEL_REQUESTED = sql("is_cancel_requested");
    private static final String CANCEL_REASON = sql("cancel_reason");
    private static final String NEXT_TREE_RUN_AT = sql("next_tree_run_at");

    private final DataSource dataSource;
    private final SqlSchema schema;
    private final String doneChannel;

    WorkflowStore(DataSource dataSource, SqlSchema schema) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.doneChannel = schema.name() + "_workflow_done";
    }

    WorkflowStore withQueryTimeout(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        return new WorkflowStore(QueryTimeouts.wrap(dataSource, timeout), schema);
    }

    DataSource dataSource() {
        return dataSource;
    }

    SqlSchema schema() {
        return schema;
    }

    String doneChannel() {
        return doneChannel;
    }

    String render(String sql) {
        return schema.render(sql);
    }

    void applyTimeout(PreparedStatement ps) throws SQLException {
        // Query timeout is applied via QueryTimeouts.wrap(dataSource, timeout)
    }

    // ---- Records ----

    @SuppressWarnings("ArrayRecordComponent")
    record Activation(
        UUID runId,
        long activation,
        int generation,
        RunStatus status,
        int workflowVersion,
        String businessKey,
        boolean cancelRequested,
        @Nullable String cancelReason,
        String inputContentType,
        byte[] inputPayload,
        @Nullable WorkflowError error
    ) {
        boolean compensating() {
            return status == RunStatus.COMPENSATING;
        }
    }

    @SuppressWarnings("ArrayRecordComponent")
    record Event(
        String stepPath,
        int ordinal,
        EventKind kind,
        String name,
        short status,
        int attempt,
        @Nullable String valueType,
        @Nullable String contentType,
        byte @Nullable [] payload,
        @Nullable String slotsJson,
        @Nullable WorkflowError error
    ) {
        static final short STATUS_OK = 0;
        static final short STATUS_FAILED = 1;
        static final short STATUS_SKIPPED = 2;
        static final short STATUS_TIMED_OUT = 3;
    }

    @SuppressWarnings("ArrayRecordComponent")
    record BatchEventWrite(
        UUID runId,
        long activation,
        int generation,
        String stepPath,
        int ordinal,
        EventKind kind,
        String name,
        short status,
        int attempt,
        @Nullable String valueType,
        @Nullable String contentType,
        byte @Nullable [] payload,
        @Nullable String slotsJson,
        @Nullable WorkflowError error,
        int durationMs
    ) {}

    record ActivatedBatch(
        Map<UUID, Activation> activations,
        Map<UUID, Map<String, Event>> eventsByRun,
        Map<UUID, Integer> maxOrdinalByRun
    ) {}

    record RunRef(UUID id, String workflowName, String businessKey) {}

    record RunStatusRow(String workflowName, RunStatus status) {}

    @SuppressWarnings("ArrayRecordComponent")
    record Result(
        RunStatus status,
        @Nullable String outputContentType,
        byte @Nullable [] outputPayload,
        @Nullable String cancelReason,
        @Nullable UUID parentRunId,
        @Nullable WorkflowError error
    ) {}

    @SuppressWarnings("ArrayRecordComponent")
    record PendingSignal(long id, String signalName, String contentType, byte[] payload) {}

    record FinishedParent(@Nullable UUID parentId, @Nullable String parentWorkflow, @Nullable RunStatus parentStatus) {}

    @SuppressWarnings("ArrayRecordComponent")
    record StoredState(String contentType, byte[] payload) {}

    // ---- Bulk Activation & Loading ----

    ActivatedBatch activateBatchWithEvents(List<UUID> runIds, String workflowName, Instant now) throws SQLException {
        if (runIds.isEmpty()) {
            return new ActivatedBatch(Map.of(), Map.of(), Map.of());
        }
        Map<UUID, Activation> activations = new LinkedHashMap<>();
        Map<UUID, Map<String, Event>> eventsByRun = new HashMap<>();
        Map<UUID, Integer> maxOrdinalByRun = new HashMap<>();
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement ps = conn.prepareStatement(render(ACTIVATE_BATCH))) {
                    ps.setTimestamp(1, Timestamp.from(now));
                    Array idArray = conn.createArrayOf("uuid", runIds.toArray(UUID[]::new));
                    ps.setArray(2, idArray);
                    ps.setString(3, workflowName);
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            UUID id = rs.getObject("id", UUID.class);
                            Activation act = new Activation(
                                id,
                                rs.getLong("activation"),
                                rs.getInt("generation"),
                                RunStatus.fromCode(rs.getShort("status")),
                                rs.getInt("workflow_version"),
                                rs.getString("business_key"),
                                rs.getBoolean("cancel_requested"),
                                rs.getString("cancel_reason"),
                                rs.getString("input_content_type"),
                                rs.getBytes("input_payload"),
                                readError(rs)
                            );
                            activations.put(id, act);
                            eventsByRun.put(id, new LinkedHashMap<>());
                            maxOrdinalByRun.put(id, 0);
                        }
                    } finally {
                        idArray.free();
                    }
                }
                if (!activations.isEmpty()) {
                    UUID[] actIds = new UUID[activations.size()];
                    Integer[] actGens = new Integer[activations.size()];
                    int i = 0;
                    for (Activation act : activations.values()) {
                        actIds[i] = act.runId();
                        actGens[i] = act.generation();
                        i++;
                    }
                    try (PreparedStatement ps = conn.prepareStatement(render(LOAD_EVENTS_BATCH))) {
                        Array idArr = conn.createArrayOf("uuid", actIds);
                        Array genArr = conn.createArrayOf("integer", actGens);
                        ps.setArray(1, idArr);
                        ps.setArray(2, genArr);
                        try (ResultSet rs = ps.executeQuery()) {
                            while (rs.next()) {
                                UUID rid = rs.getObject("run_id", UUID.class);
                                Event ev = new Event(
                                    rs.getString("step_path"),
                                    rs.getInt("ordinal"),
                                    EventKind.fromCode(rs.getShort("kind")),
                                    rs.getString("name"),
                                    rs.getShort("status"),
                                    rs.getInt("attempt"),
                                    rs.getString("value_type"),
                                    rs.getString("content_type"),
                                    rs.getBytes("payload"),
                                    rs.getString("slots_json"),
                                    readError(rs)
                                );
                                Map<String, Event> map = eventsByRun.get(rid);
                                if (map != null) {
                                    map.put(ev.stepPath(), ev);
                                    maxOrdinalByRun.merge(rid, ev.ordinal(), Math::max);
                                }
                            }
                        } finally {
                            idArr.free();
                            genArr.free();
                        }
                    }
                }
                conn.commit();
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        }
        return new ActivatedBatch(activations, eventsByRun, maxOrdinalByRun);
    }

    // ---- Bulk Fenced Checkpointing ----

    /**
     * Inserts a batch of events, each fenced on its run's {@code (run_id, activation)}, in one SQL round trip.
     * Returns the set of {@code runId}s whose fence held.
     */
    Set<UUID> fencedInsertEventsBatch(List<BatchEventWrite> writes, Instant now) throws SQLException {
        if (writes.isEmpty()) {
            return Set.of();
        }
        int n = writes.size();
        UUID[] runIds = new UUID[n];
        Long[] activations = new Long[n];
        Integer[] generations = new Integer[n];
        String[] stepPaths = new String[n];
        Integer[] ordinals = new Integer[n];
        Short[] kinds = new Short[n];
        String[] names = new String[n];
        Short[] statuses = new Short[n];
        Integer[] attempts = new Integer[n];
        @Nullable String[] valueTypes = new @Nullable String[n];
        @Nullable String[] contentTypes = new @Nullable String[n];
        byte[] @Nullable [] payloads = new byte[n][];
        @Nullable String[] slotsJsons = new @Nullable String[n];
        @Nullable String[] errorJsons = new @Nullable String[n];
        Integer[] durations = new Integer[n];

        for (int i = 0; i < n; i++) {
            BatchEventWrite w = writes.get(i);
            runIds[i] = w.runId();
            activations[i] = w.activation();
            generations[i] = w.generation();
            stepPaths[i] = w.stepPath();
            ordinals[i] = w.ordinal();
            kinds[i] = w.kind().code();
            names[i] = w.name();
            statuses[i] = w.status();
            attempts[i] = w.attempt();
            valueTypes[i] = w.valueType();
            contentTypes[i] = w.contentType();
            payloads[i] = w.payload();
            slotsJsons[i] = w.slotsJson();
            errorJsons[i] = formatErrorJson(w.error());
            durations[i] = w.durationMs();
        }

        Set<UUID> committed = new HashSet<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FENCED_INSERT_EVENTS_BATCH))) {
            Array[] arrays = new Array[]{
                conn.createArrayOf("uuid", runIds),
                conn.createArrayOf("bigint", activations),
                conn.createArrayOf("integer", generations),
                conn.createArrayOf("text", stepPaths),
                conn.createArrayOf("integer", ordinals),
                conn.createArrayOf("smallint", kinds),
                conn.createArrayOf("text", names),
                conn.createArrayOf("smallint", statuses),
                conn.createArrayOf("integer", attempts),
                conn.createArrayOf("text", valueTypes),
                conn.createArrayOf("text", contentTypes),
                conn.createArrayOf("bytea", payloads),
                conn.createArrayOf("jsonb", slotsJsons),
                conn.createArrayOf("jsonb", errorJsons),
                conn.createArrayOf("integer", durations)
            };
            try {
                for (int i = 0; i < arrays.length; i++) {
                    ps.setArray(i + 1, arrays[i]);
                }
                Timestamp ts = Timestamp.from(now);
                ps.setTimestamp(16, ts);
                ps.setTimestamp(17, ts);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        committed.add(rs.getObject("run_id", UUID.class));
                    }
                }
            } finally {
                for (Array a : arrays) {
                    if (a != null) {
                        a.free();
                    }
                }
            }
        }
        return committed;
    }

    /** Single-run fenced event insert/upsert (used for retries, timers, signals, compensations). */
    void fencedInsertEvent(BatchEventWrite w, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            fencedInsertEvent(conn, w, now);
        }
    }

    void fencedInsertEvent(Connection conn, BatchEventWrite w, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FENCED_INSERT_EVENT))) {
            Timestamp ts = Timestamp.from(now);
            ps.setTimestamp(1, ts);
            ps.setObject(2, w.runId());
            ps.setLong(3, w.activation());
            ps.setInt(4, w.generation());
            ps.setString(5, w.stepPath());
            ps.setInt(6, w.ordinal());
            ps.setShort(7, w.kind().code());
            ps.setString(8, w.name());
            ps.setShort(9, w.status());
            ps.setInt(10, w.attempt());
            ps.setString(11, w.valueType());
            ps.setString(12, w.contentType());
            ps.setBytes(13, w.payload());
            ps.setString(14, w.slotsJson());
            ps.setString(15, formatErrorJson(w.error()));
            ps.setInt(16, w.durationMs());
            ps.setTimestamp(17, ts);
            if (ps.executeUpdate() == 0) {
                throw new FenceLostException(w.runId(), w.activation());
            }
        }
    }

    /** Inserts an event on a connection where the caller already holds the fence lock. */
    void insertEventOnConnection(Connection conn, BatchEventWrite w, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_EVENT))) {
            ps.setObject(1, w.runId());
            ps.setInt(2, w.generation());
            ps.setString(3, w.stepPath());
            ps.setInt(4, w.ordinal());
            ps.setShort(5, w.kind().code());
            ps.setString(6, w.name());
            ps.setShort(7, w.status());
            ps.setInt(8, w.attempt());
            ps.setString(9, w.valueType());
            ps.setString(10, w.contentType());
            ps.setBytes(11, w.payload());
            ps.setString(12, w.slotsJson());
            ps.setString(13, formatErrorJson(w.error()));
            ps.setInt(14, w.durationMs());
            ps.setTimestamp(15, Timestamp.from(now));
            ps.executeUpdate();
        }
    }

    void fenceOnConnection(Connection conn, UUID runId, long activation, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FENCE))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            if (ps.executeUpdate() == 0) {
                throw new FenceLostException(runId, activation);
            }
        }
    }

    void lockRun(Connection conn, UUID runId, long activation) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(LOCK_RUN))) {
            ps.setObject(1, runId);
            ps.setLong(2, activation);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new FenceLostException(runId, activation);
                }
            }
        }
    }

    // ---- Live State ----

    void fencedUpsertState(UUID runId, long activation, String stateKey, String contentType, byte[] payload, Instant now)
        throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FENCED_UPSERT_STATE))) {
            Timestamp ts = Timestamp.from(now);
            ps.setTimestamp(1, ts);
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            ps.setString(4, stateKey);
            ps.setString(5, contentType);
            ps.setBytes(6, payload);
            ps.setTimestamp(7, ts);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new FenceLostException(runId, activation);
                }
            }
        }
    }

    void fencedDeleteState(UUID runId, long activation, String stateKey, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FENCED_DELETE_STATE))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            ps.setString(4, stateKey);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new FenceLostException(runId, activation);
                }
            }
        }
    }

    @Nullable StoredState readState(UUID runId, String stateKey) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(READ_STATE))) {
            applyTimeout(ps);
            ps.setObject(1, runId);
            ps.setString(2, stateKey);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new StoredState(rs.getString("content_type"), rs.getBytes("payload"));
            }
        }
    }

    // ---- Parking, Finishing, Failure, Compensation, ContinueAsNew ----

    Set<UUID> parkBatch(Map<UUID, Long> runActivations, Instant now) throws SQLException {
        if (runActivations.isEmpty()) {
            return Set.of();
        }
        UUID[] ids = new UUID[runActivations.size()];
        Long[] acts = new Long[runActivations.size()];
        int i = 0;
        for (Map.Entry<UUID, Long> e : runActivations.entrySet()) {
            ids[i] = e.getKey();
            acts[i] = e.getValue();
            i++;
        }
        Set<UUID> parked = new HashSet<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(PARK_BATCH))) {
            Array idArr = conn.createArrayOf("uuid", ids);
            Array actArr = conn.createArrayOf("bigint", acts);
            try {
                ps.setTimestamp(1, Timestamp.from(now));
                ps.setArray(2, idArr);
                ps.setArray(3, actArr);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        parked.add(rs.getObject("id", UUID.class));
                    }
                }
            } finally {
                idArr.free();
                actArr.free();
            }
        }
        return parked;
    }

    boolean park(UUID runId, long activation, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(PARK))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            ps.setLong(3, activation);
            return ps.executeUpdate() > 0;
        }
    }

    @Nullable FinishedParent finish(
        Connection conn,
        UUID runId,
        long activation,
        RunStatus status,
        @Nullable String outputContentType,
        byte @Nullable [] outputPayload,
        @Nullable WorkflowError error,
        Instant now,
        Instant expiresAt
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FINISH))) {
            Timestamp ts = Timestamp.from(now);
            ps.setShort(1, status.code());
            ps.setString(2, outputContentType);
            ps.setBytes(3, outputPayload);
            ps.setString(4, formatErrorJson(error));
            ps.setTimestamp(5, ts);
            ps.setTimestamp(6, ts);
            ps.setTimestamp(7, Timestamp.from(expiresAt));
            ps.setTimestamp(8, ts);
            ps.setObject(9, runId);
            ps.setLong(10, activation);
            ps.setString(11, doneChannel);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                UUID parentId = rs.getObject("parent_id", UUID.class);
                if (parentId == null) {
                    return new FinishedParent(null, null, null);
                }
                return new FinishedParent(
                    parentId,
                    rs.getString("parent_workflow"),
                    RunStatus.fromCode(rs.getShort("parent_status"))
                );
            }
        }
    }

    int recordFailure(UUID runId, long activation, int increment, WorkflowError error, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(RECORD_FAILURE))) {
            ps.setInt(1, increment);
            ps.setString(2, formatErrorJson(error));
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setObject(4, runId);
            ps.setLong(5, activation);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new FenceLostException(runId, activation);
                }
                return rs.getInt(1);
            }
        }
    }

    boolean markStuck(UUID runId, long activation, WorkflowError error, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(STUCK))) {
            ps.setString(1, formatErrorJson(error));
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            ps.setLong(4, activation);
            return ps.executeUpdate() > 0;
        }
    }

    boolean beginCompensation(UUID runId, long activation, @Nullable WorkflowError error, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(BEGIN_COMPENSATION))) {
            ps.setString(1, formatErrorJson(error));
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            ps.setLong(4, activation);
            return ps.executeUpdate() > 0;
        }
    }

    boolean compensationFailed(UUID runId, long activation, WorkflowError error, Instant now) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(COMPENSATION_FAILED))) {
            ps.setString(1, formatErrorJson(error));
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            ps.setLong(4, activation);
            return ps.executeUpdate() > 0;
        }
    }

    boolean continueAsNew(
        Connection conn,
        UUID runId,
        long activation,
        int newGeneration,
        String inputContentType,
        byte[] inputPayload,
        Instant now,
        Instant dedupCutoff
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CONTINUE_AS_NEW))) {
            ps.setString(1, inputContentType);
            ps.setBytes(2, inputPayload);
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setObject(4, runId);
            ps.setLong(5, activation);
            if (ps.executeUpdate() == 0) {
                return false;
            }
        }
        try (PreparedStatement ps = conn.prepareStatement(render(PRUNE_EARLIER_GENERATIONS))) {
            ps.setObject(1, runId);
            ps.setInt(2, newGeneration);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement(render(PRUNE_CONSUMED_SIGNALS))) {
            ps.setObject(1, runId);
            ps.setTimestamp(2, Timestamp.from(dedupCutoff));
            ps.executeUpdate();
        }
        return true;
    }

    // ---- Run Creation, Lookups, Signals, Cancellation ----

    boolean insertRun(
        Connection conn,
        UUID id,
        String workflowName,
        String businessKey,
        KeyUniqueness uniqueness,
        int workflowVersion,
        String inputContentType,
        byte[] inputPayload,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_RUN))) {
            Timestamp ts = Timestamp.from(now);
            ps.setObject(1, id);
            ps.setString(2, workflowName);
            ps.setString(3, businessKey);
            ps.setShort(4, uniqueness.modeCode());
            Long win = uniqueness.windowMillis();
            if (win == null) {
                ps.setNull(5, Types.BIGINT);
            } else {
                ps.setLong(5, win);
            }
            ps.setInt(6, workflowVersion);
            ps.setString(7, inputContentType);
            ps.setBytes(8, inputPayload);
            ps.setTimestamp(9, ts);
            ps.setTimestamp(10, ts);
            return ps.executeUpdate() > 0;
        }
    }

    boolean insertChildRun(
        Connection conn,
        UUID id,
        String workflowName,
        String businessKey,
        KeyUniqueness uniqueness,
        int workflowVersion,
        UUID parentRunId,
        String parentStepPath,
        OnParentCancel onParentCancel,
        String inputContentType,
        byte[] inputPayload,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_CHILD_RUN))) {
            Timestamp ts = Timestamp.from(now);
            ps.setObject(1, id);
            ps.setString(2, workflowName);
            ps.setString(3, businessKey);
            ps.setShort(4, uniqueness.modeCode());
            Long win = uniqueness.windowMillis();
            if (win == null) {
                ps.setNull(5, Types.BIGINT);
            } else {
                ps.setLong(5, win);
            }
            ps.setInt(6, workflowVersion);
            ps.setObject(7, parentRunId);
            ps.setString(8, parentStepPath);
            ps.setShort(9, onParentCancel.code());
            ps.setString(10, inputContentType);
            ps.setBytes(11, inputPayload);
            ps.setTimestamp(12, ts);
            ps.setTimestamp(13, ts);
            return ps.executeUpdate() > 0;
        }
    }

    @Nullable UUID findClaimingRun(Connection conn, String workflowName, String businessKey, Instant now)
        throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FIND_CLAIMING_RUN))) {
            ps.setString(1, workflowName);
            ps.setString(2, businessKey);
            ps.setTimestamp(3, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject("id", UUID.class) : null;
            }
        }
    }

    @Nullable UUID findOpenRunByKey(Connection conn, String workflowName, String businessKey) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(FIND_OPEN_RUN_BY_KEY))) {
            ps.setString(1, workflowName);
            ps.setString(2, businessKey);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject("id", UUID.class) : null;
            }
        }
    }

    @Nullable RunRef findRun(UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FIND_RUN))) {
            applyTimeout(ps);
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new RunRef(
                    rs.getObject("id", UUID.class),
                    rs.getString("workflow_name"),
                    rs.getString("business_key")
                );
            }
        }
    }

    @Nullable RunRef findRunByKey(String workflowName, String businessKey) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(FIND_RUN_BY_KEY))) {
            applyTimeout(ps);
            ps.setString(1, workflowName);
            ps.setString(2, businessKey);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new RunRef(
                    rs.getObject("id", UUID.class),
                    rs.getString("workflow_name"),
                    rs.getString("business_key")
                );
            }
        }
    }

    @Nullable RunStatusRow readRunStatus(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(RUN_STATUS))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new RunStatusRow(rs.getString("workflow_name"), RunStatus.fromCode(rs.getShort("status")));
            }
        }
    }

    @Nullable Result readResult(UUID runId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(READ_RESULT))) {
            applyTimeout(ps);
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new Result(
                    RunStatus.fromCode(rs.getShort("status")),
                    rs.getString("output_content_type"),
                    rs.getBytes("output_payload"),
                    rs.getString("cancel_reason"),
                    rs.getObject("parent_run_id", UUID.class),
                    readError(rs)
                );
            }
        }
    }

    boolean insertSignal(
        Connection conn,
        UUID runId,
        String signalName,
        @Nullable String dedupKey,
        String contentType,
        byte[] payload,
        Instant now
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(INSERT_SIGNAL))) {
            ps.setObject(1, runId);
            ps.setString(2, signalName);
            ps.setString(3, dedupKey);
            ps.setString(4, contentType);
            ps.setBytes(5, payload);
            ps.setTimestamp(6, Timestamp.from(now));
            return ps.executeUpdate() > 0;
        }
    }

    List<PendingSignal> pendingSignals(Connection conn, UUID runId, List<String> signalNames, long afterId, int limit)
        throws SQLException {
        List<PendingSignal> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(render(PENDING_SIGNALS))) {
            Array arr = conn.createArrayOf("text", signalNames.toArray(String[]::new));
            try {
                ps.setObject(1, runId);
                ps.setArray(2, arr);
                ps.setLong(3, afterId);
                ps.setInt(4, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(new PendingSignal(
                            rs.getLong("id"),
                            rs.getString("signal_name"),
                            rs.getString("content_type"),
                            rs.getBytes("payload")
                        ));
                    }
                }
            } finally {
                arr.free();
            }
        }
        return out;
    }

    boolean consumeSignal(Connection conn, long signalId, UUID runId, int generation, String stepPath, Instant now)
        throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(CONSUME_SIGNAL))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setInt(2, generation);
            ps.setString(3, stepPath);
            ps.setLong(4, signalId);
            ps.setObject(5, runId);
            return ps.executeUpdate() > 0;
        }
    }

    boolean requestCancel(Connection conn, UUID runId, @Nullable String reason, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(render(REQUEST_CANCEL))) {
            ps.setString(1, reason);
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            return ps.executeUpdate() > 0;
        }
    }

    List<RunRef> propagateCancel(Connection conn, UUID parentRunId, @Nullable String reason, Instant now)
        throws SQLException {
        List<RunRef> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(render(PROPAGATE_CANCEL))) {
            ps.setObject(1, parentRunId);
            ps.setString(2, reason);
            ps.setTimestamp(3, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new RunRef(
                        rs.getObject("id", UUID.class),
                        rs.getString("workflow_name"),
                        rs.getString("business_key")
                    ));
                }
            }
        }
        return out;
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

    int pruneExpiredRuns(Instant now, int limit) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(PRUNE_EXPIRED_RUNS))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setInt(2, limit);
            return ps.executeUpdate();
        }
    }

    @Nullable Instant nextTreeRunAt(UUID rootRunId) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(render(NEXT_TREE_RUN_AT))) {
            ps.setObject(1, rootRunId);
            ps.setString(2, WorkflowDefinition.TOPIC_PREFIX);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                Timestamp ts = rs.getTimestamp(1);
                return ts == null ? null : ts.toInstant();
            }
        }
    }

    static @Nullable WorkflowError readError(ResultSet rs) throws SQLException {
        String type = rs.getString("error_type");
        if (type == null) {
            return null;
        }
        return new WorkflowError(type, rs.getString("error_message"), rs.getString("error_stack"));
    }

    static @Nullable String formatErrorJson(@Nullable WorkflowError error) {
        if (error == null) {
            return null;
        }
        StringBuilder sb = new StringBuilder();
        sb.append("{\"type\":").append(jsonString(error.type()));
        if (error.message() != null) {
            sb.append(",\"message\":").append(jsonString(error.message()));
        }
        if (error.stackTrace() != null) {
            sb.append(",\"stackTrace\":").append(jsonString(error.stackTrace()));
        }
        sb.append('}');
        return sb.toString();
    }

    static String jsonString(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 2);
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
        return sb.toString();
    }
}

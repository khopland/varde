package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.jspecify.annotations.Nullable;

/**
 * The {@link FlowAdmin} statements: reading runs, journals, signals and state, and the operator mutations
 * (terminate, revive, reopen and truncate). Runtime statements stay in {@link FlowStore}, whose connection and schema
 * this shares.
 *
 * <p>Journal truncation uses {@code fragment_events_after.sql}: entries after a root position, which are the root's
 * own, those of parallel blocks that start after it (a branch path begins with the block's root position), and
 * everything on other paths, which is the compensation journal.
 */
final class FlowAdminStore {

    private static final String RUN_INFO_COLUMNS = FlowStore.fragment("run_info_columns");

    private static final String READ_RUN_INFO = FlowStore.sql("read_run_info");

    private static final String READ_CHILDREN = FlowStore.sql("read_children");

    private static final String STATUS_COUNTS_ALL = FlowStore.sql("status_counts_all");

    private static final String STATUS_COUNTS_BY_WORKFLOW = FlowStore.sql("status_counts_by_workflow");

    private static final String READ_JOURNAL = FlowStore.sql("read_journal");

    private static final String READ_SIGNALS = FlowStore.sql("read_signals");

    private static final String READ_STATE_ENTRIES = FlowStore.sql("read_state_entries");

    /** Immediately terminates an open run, fencing out any in-flight activation and notifying awaiters. */
    private static final String TERMINATE = FlowStore.sql("terminate");

    private static final String REVIVE = FlowStore.sql("revive");

    private static final String REOPEN_SAME_GEN = FlowStore.sql("reopen_same_gen");

    private static final String REOPEN_NEXT_GEN = FlowStore.sql("reopen_next_gen");

    private static final String CLEAR_ALL_STATE = FlowStore.sql("clear_all_state");

    private static final String TRUNCATE_EVENTS_AFTER = FlowStore.sql("truncate_events_after");

    /** State that only truncated entries published. Runs before {@link #TRUNCATE_EVENTS_AFTER}. */
    private static final String CLEAR_STATE_AFTER = FlowStore.sql("clear_state_after");

    private static final String CLEAR_COMPENSATION_JOURNAL = FlowStore.sql("clear_compensation_journal");

    private static final String UNCONSUME_SIGNALS_AFTER = FlowStore.sql("unconsume_signals_after");

    private final FlowStore store;

    FlowAdminStore(FlowStore store) {
        this.store = store;
    }


    FlowAdmin.@Nullable RunInfo readRunInfo(UUID runId) throws SQLException {
        try (Connection conn = store.dataSource().getConnection()) {
            return readRunInfo(conn, runId);
        }
    }

    FlowAdmin.@Nullable RunInfo readRunInfo(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(READ_RUN_INFO))) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? mapRunInfo(rs) : null;
            }
        }
    }

    List<FlowAdmin.RunInfo> readChildren(UUID parentRunId, int limit) throws SQLException {
        List<FlowAdmin.RunInfo> result = new ArrayList<>();
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(READ_CHILDREN))) {
            ps.setObject(1, parentRunId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(mapRunInfo(rs));
                }
            }
        }
        return result;
    }

    List<FlowAdmin.RunInfo> listRuns(FlowAdmin.RunQuery query) throws SQLException {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT ").append(RUN_INFO_COLUMNS).append(" FROM varde.flow_run");
        appendRunQueryWhere(sql, params, query);
        sql.append(" ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?");
        params.add(query.limit());
        params.add(query.offset());

        List<FlowAdmin.RunInfo> result = new ArrayList<>();
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(sql.toString()))) {
            bindParams(conn, ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(mapRunInfo(rs));
                }
            }
        }
        return result;
    }

    long countRuns(FlowAdmin.RunQuery query) throws SQLException {
        List<Object> params = new ArrayList<>();
        StringBuilder sql = new StringBuilder("SELECT count(*) FROM varde.flow_run");
        appendRunQueryWhere(sql, params, query);
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(sql.toString()))) {
            bindParams(conn, ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    Map<RunStatus, Long> statusCounts(@Nullable String workflowName) throws SQLException {
        Map<RunStatus, Long> counts = new EnumMap<>(RunStatus.class);
        String sql = workflowName == null ? STATUS_COUNTS_ALL : STATUS_COUNTS_BY_WORKFLOW;
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(sql))) {
            if (workflowName != null) {
                ps.setString(1, workflowName);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    counts.put(RunStatus.of(rs.getShort(1)), rs.getLong(2));
                }
            }
        }
        return counts;
    }

    List<FlowAdmin.JournalEntry> readJournal(UUID runId, int generation, int limit) throws SQLException {
        List<FlowAdmin.JournalEntry> entries = new ArrayList<>();
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(READ_JOURNAL))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String errType = rs.getString("error_type");
                    FlowError error = errType == null ? null
                        : new FlowError(errType, rs.getString("error_message"), rs.getString("error_stack"));
                    int durRaw = rs.getInt("duration_ms");
                    Integer durationMs = rs.wasNull() ? null : durRaw;
                    entries.add(new FlowAdmin.JournalEntry(
                        rs.getInt("generation"),
                        rs.getString("branch_path"),
                        rs.getInt("seq"),
                        EventKind.of(rs.getShort("kind")),
                        rs.getString("name"),
                        rs.getShort("status"),
                        rs.getInt("attempt"),
                        rs.getString("value_type"),
                        rs.getString("content_type"),
                        rs.getInt("payload_bytes"),
                        error,
                        durationMs,
                        rs.getTimestamp("created_at").toInstant()));
                }
            }
        }
        return entries;
    }

    List<FlowAdmin.SignalInfo> readSignals(UUID runId, int limit) throws SQLException {
        List<FlowAdmin.SignalInfo> signals = new ArrayList<>();
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(READ_SIGNALS))) {
            ps.setObject(1, runId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp consumedAt = rs.getTimestamp("consumed_at");
                    int consumedSeqRaw = rs.getInt("consumed_seq");
                    Integer consumedSeq = rs.wasNull() ? null : consumedSeqRaw;
                    signals.add(new FlowAdmin.SignalInfo(
                        rs.getLong("id"),
                        rs.getString("signal_name"),
                        rs.getString("dedup_key"),
                        rs.getString("content_type"),
                        rs.getInt("payload_bytes"),
                        rs.getTimestamp("received_at").toInstant(),
                        consumedAt != null ? consumedAt.toInstant() : null,
                        consumedSeq));
                }
            }
        }
        return signals;
    }

    List<FlowAdmin.StateEntry> readStateEntries(UUID runId, int limit) throws SQLException {
        List<FlowAdmin.StateEntry> entries = new ArrayList<>();
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(READ_STATE_ENTRIES))) {
            ps.setObject(1, runId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    entries.add(new FlowAdmin.StateEntry(
                        rs.getString("state_key"),
                        rs.getString("content_type"),
                        rs.getInt("payload_bytes"),
                        rs.getTimestamp("updated_at").toInstant()));
                }
            }
        }
        return entries;
    }

    FlowStore.FinishResult terminate(Connection conn, UUID runId, @Nullable String reason, Instant now, Instant expiresAt)
        throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(TERMINATE))) {
            ps.setString(1, reason);
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setTimestamp(3, Timestamp.from(now));
            ps.setTimestamp(4, Timestamp.from(expiresAt));
            ps.setTimestamp(5, Timestamp.from(now));
            ps.setObject(6, runId);
            ps.setString(7, store.doneChannel());
            try (ResultSet rs = ps.executeQuery()) {
                return FlowStore.readFinishResult(rs);
            }
        }
    }

    boolean revive(Connection conn, UUID runId, RunStatus expected, RunStatus target, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(REVIVE))) {
            ps.setShort(1, target.code());
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            ps.setShort(4, expected.code());
            return ps.executeUpdate() == 1;
        }
    }

    boolean reopen(Connection conn, UUID runId, boolean nextGeneration, Instant now) throws SQLException {
        String sql = nextGeneration ? REOPEN_NEXT_GEN : REOPEN_SAME_GEN;
        try (PreparedStatement ps = conn.prepareStatement(store.render(sql))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            return ps.executeUpdate() == 1;
        }
    }

    void clearAllState(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(CLEAR_ALL_STATE))) {
            ps.setObject(1, runId);
            ps.executeUpdate();
        }
    }

    void truncateEventsAfter(Connection conn, UUID runId, int generation, int upToSeq) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(CLEAR_STATE_AFTER))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, upToSeq);
            ps.setInt(4, upToSeq);
            ps.setObject(5, runId);
            ps.setInt(6, generation);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement(store.render(TRUNCATE_EVENTS_AFTER))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, upToSeq);
            ps.setInt(4, upToSeq);
            ps.executeUpdate();
        }
    }

    /** Forgets which compensations ran, so the run can compensate again if it fails again. */
    void clearCompensationJournal(Connection conn, UUID runId, int generation) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(CLEAR_COMPENSATION_JOURNAL))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.executeUpdate();
        }
    }

    void unconsumeSignalsAfter(Connection conn, UUID runId, int generation, int upToSeq) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(UNCONSUME_SIGNALS_AFTER))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, upToSeq);
            ps.setInt(4, upToSeq);
            ps.executeUpdate();
        }
    }

    private static void appendRunQueryWhere(StringBuilder sql, List<Object> params, FlowAdmin.RunQuery query) {
        List<String> clauses = new ArrayList<>();
        if (query.workflowName() != null) {
            clauses.add("workflow_name = ?");
            params.add(query.workflowName());
        }
        if (!query.statuses().isEmpty()) {
            clauses.add("status = ANY (?)");
            Short[] codes = query.statuses().stream().map(RunStatus::code).toArray(Short[]::new);
            params.add(codes);
        }
        if (query.businessKey() != null) {
            clauses.add("business_key = ?");
            params.add(query.businessKey());
        }
        if (query.businessKeyPrefix() != null) {
            clauses.add("business_key LIKE ? ESCAPE '\\'");
            params.add(escapeLike(query.businessKeyPrefix()) + "%");
        }
        if (query.parentRunId() != null) {
            clauses.add("parent_run_id = ?");
            params.add(query.parentRunId());
        }
        if (query.createdAfter() != null) {
            clauses.add("created_at >= ?");
            params.add(query.createdAfter());
        }
        if (query.createdBefore() != null) {
            clauses.add("created_at < ?");
            params.add(query.createdBefore());
        }
        if (!clauses.isEmpty()) {
            sql.append(" WHERE ").append(String.join(" AND ", clauses));
        }
    }

    private static String escapeLike(String prefix) {
        return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

    private static void bindParams(Connection conn, PreparedStatement ps, List<Object> params) throws SQLException {
        for (int i = 0; i < params.size(); i++) {
            Object p = params.get(i);
            int idx = i + 1;
            switch (p) {
                case String s -> ps.setString(idx, s);
                case Integer n -> ps.setInt(idx, n);
                case UUID u -> ps.setObject(idx, u);
                case Instant t -> ps.setTimestamp(idx, Timestamp.from(t));
                case Short[] arr -> ps.setArray(idx, conn.createArrayOf("smallint", arr));
                default -> ps.setObject(idx, p);
            }
        }
    }

    private static FlowAdmin.RunInfo mapRunInfo(ResultSet rs) throws SQLException {
        String errorType = rs.getString("error_type");
        FlowError error = errorType == null ? null
            : new FlowError(errorType, rs.getString("error_message"), rs.getString("error_stack"));
        int parentSeqRaw = rs.getInt("parent_seq");
        Integer parentSeq = rs.wasNull() ? null : parentSeqRaw;
        Timestamp finishedAt = rs.getTimestamp("finished_at");
        Timestamp expiresAt = rs.getTimestamp("expires_at");
        return new FlowAdmin.RunInfo(
            rs.getObject("id", UUID.class),
            rs.getString("workflow_name"),
            rs.getString("business_key"),
            RunStatus.of(rs.getShort("status")),
            rs.getLong("activation"),
            rs.getInt("generation"),
            rs.getInt("workflow_version"),
            rs.getObject("parent_run_id", UUID.class),
            rs.getString("parent_branch_path"),
            parentSeq,
            rs.getBoolean("cancel_requested"),
            rs.getString("cancel_reason"),
            rs.getInt("failed_activations"),
            error,
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant(),
            finishedAt != null ? finishedAt.toInstant() : null,
            expiresAt != null ? expiresAt.toInstant() : null);
    }
}

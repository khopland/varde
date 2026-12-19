package io.github.khopland.varde.workflow;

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

/** Admin SQL queries and mutations for {@link WorkflowAdmin}. */
final class WorkflowAdminStore {

    private static final String READ_RUN_INFO = WorkflowStore.sql("read_run_info");
    private static final String STATUS_COUNTS_ALL = WorkflowStore.sql("status_counts_all");
    private static final String STATUS_COUNTS_BY_WORKFLOW = WorkflowStore.sql("status_counts_by_workflow");
    private static final String READ_JOURNAL = WorkflowStore.sql("read_journal");
    private static final String READ_SIGNALS = WorkflowStore.sql("read_signals");
    private static final String READ_CHILDREN = WorkflowStore.sql("read_children");
    private static final String READ_STATE_ENTRIES = WorkflowStore.sql("read_state_entries");
    private static final String TERMINATE = WorkflowStore.sql("terminate");
    private static final String REVIVE = WorkflowStore.sql("revive");
    private static final String REOPEN_SAME_GEN = WorkflowStore.sql("reopen_same_gen");
    private static final String REOPEN_NEXT_GEN = WorkflowStore.sql("reopen_next_gen");
    private static final String CLEAR_COMPENSATION_EVENTS = WorkflowStore.sql("clear_compensation_events");
    private static final String CLEAR_ALL_STATE = WorkflowStore.sql("clear_all_state");
    private static final String FIND_STEP_ORDINAL = WorkflowStore.sql("find_step_ordinal");
    private static final String TRUNCATE_EVENTS_FROM_ORDINAL = WorkflowStore.sql("truncate_events_from_ordinal");
    private static final String UNCONSUME_SIGNALS_FROM_STEPS = WorkflowStore.sql("unconsume_signals_from_steps");
    private static final String RUN_INFO_COLUMNS = WorkflowStore.fragment("run_info_columns");

    private final WorkflowStore store;

    WorkflowAdminStore(WorkflowStore store) {
        this.store = store;
    }

    WorkflowAdmin.@Nullable RunInfo readRunInfo(UUID runId) throws SQLException {
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(READ_RUN_INFO))) {
            store.applyTimeout(ps);
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? mapRunInfo(rs) : null;
            }
        }
    }

    List<WorkflowAdmin.RunInfo> listRuns(WorkflowAdmin.RunQuery q) throws SQLException {
        StringBuilder sql = new StringBuilder("SELECT ").append(RUN_INFO_COLUMNS)
            .append(" FROM varde.workflow_run WHERE 1=1");
        List<Object> params = new ArrayList<>();
        appendFilters(sql, params, q);
        sql.append(" ORDER BY updated_at DESC, id DESC LIMIT ? OFFSET ?");
        params.add(q.limit());
        params.add(q.offset());

        List<WorkflowAdmin.RunInfo> out = new ArrayList<>();
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(sql.toString()))) {
            store.applyTimeout(ps);
            bindParams(ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(mapRunInfo(rs));
                }
            }
        }
        return out;
    }

    long countRuns(WorkflowAdmin.RunQuery q) throws SQLException {
        StringBuilder sql = new StringBuilder("SELECT count(*) FROM varde.workflow_run WHERE 1=1");
        List<Object> params = new ArrayList<>();
        appendFilters(sql, params, q);
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(sql.toString()))) {
            store.applyTimeout(ps);
            bindParams(ps, params);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    Map<RunStatus, Long> statusCounts(@Nullable String workflowName) throws SQLException {
        Map<RunStatus, Long> out = new EnumMap<>(RunStatus.class);
        String sql = workflowName == null ? STATUS_COUNTS_ALL : STATUS_COUNTS_BY_WORKFLOW;
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(sql))) {
            store.applyTimeout(ps);
            if (workflowName != null) {
                ps.setString(1, workflowName);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.put(RunStatus.fromCode(rs.getShort(1)), rs.getLong(2));
                }
            }
        }
        return out;
    }

    List<WorkflowAdmin.JournalEntry> readJournal(UUID runId, int generation, int limit) throws SQLException {
        List<WorkflowAdmin.JournalEntry> out = new ArrayList<>();
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(READ_JOURNAL))) {
            store.applyTimeout(ps);
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new WorkflowAdmin.JournalEntry(
                        rs.getInt("generation"),
                        rs.getString("step_path"),
                        rs.getInt("ordinal"),
                        EventKind.fromCode(rs.getShort("kind")),
                        rs.getString("name"),
                        rs.getShort("status"),
                        rs.getInt("attempt"),
                        rs.getString("value_type"),
                        rs.getString("content_type"),
                        rs.getInt("payload_bytes"),
                        WorkflowStore.readError(rs),
                        rs.getObject("duration_ms", Integer.class),
                        rs.getTimestamp("created_at").toInstant()
                    ));
                }
            }
        }
        return out;
    }

    List<WorkflowAdmin.SignalInfo> readSignals(UUID runId, int limit) throws SQLException {
        List<WorkflowAdmin.SignalInfo> out = new ArrayList<>();
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(READ_SIGNALS))) {
            store.applyTimeout(ps);
            ps.setObject(1, runId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp consumedTs = rs.getTimestamp("consumed_at");
                    out.add(new WorkflowAdmin.SignalInfo(
                        rs.getLong("id"),
                        rs.getString("signal_name"),
                        rs.getString("dedup_key"),
                        rs.getString("content_type"),
                        rs.getInt("payload_bytes"),
                        rs.getTimestamp("received_at").toInstant(),
                        consumedTs == null ? null : consumedTs.toInstant(),
                        rs.getString("consumed_step_path")
                    ));
                }
            }
        }
        return out;
    }

    List<WorkflowAdmin.RunInfo> readChildren(UUID parentRunId, int limit) throws SQLException {
        List<WorkflowAdmin.RunInfo> out = new ArrayList<>();
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(READ_CHILDREN))) {
            store.applyTimeout(ps);
            ps.setObject(1, parentRunId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(mapRunInfo(rs));
                }
            }
        }
        return out;
    }

    List<WorkflowAdmin.StateEntry> readStateEntries(UUID runId, int limit) throws SQLException {
        List<WorkflowAdmin.StateEntry> out = new ArrayList<>();
        try (Connection conn = store.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(store.render(READ_STATE_ENTRIES))) {
            store.applyTimeout(ps);
            ps.setObject(1, runId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new WorkflowAdmin.StateEntry(
                        rs.getString("state_key"),
                        rs.getString("content_type"),
                        rs.getInt("payload_bytes"),
                        rs.getTimestamp("updated_at").toInstant()
                    ));
                }
            }
        }
        return out;
    }

    WorkflowStore.@Nullable FinishedParent terminate(
        Connection conn, UUID runId, @Nullable String reason, Instant now, Instant expiresAt
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(TERMINATE))) {
            Timestamp ts = Timestamp.from(now);
            ps.setString(1, reason);
            ps.setTimestamp(2, ts);
            ps.setTimestamp(3, ts);
            ps.setTimestamp(4, Timestamp.from(expiresAt));
            ps.setTimestamp(5, ts);
            ps.setObject(6, runId);
            ps.setString(7, store.doneChannel());
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                UUID parentId = rs.getObject("parent_id", UUID.class);
                if (parentId == null) {
                    return new WorkflowStore.FinishedParent(null, null, null);
                }
                return new WorkflowStore.FinishedParent(
                    parentId,
                    rs.getString("parent_workflow"),
                    RunStatus.fromCode(rs.getShort("parent_status"))
                );
            }
        }
    }

    boolean revive(Connection conn, UUID runId, RunStatus fromStatus, RunStatus toStatus, Instant now)
        throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(REVIVE))) {
            ps.setShort(1, toStatus.code());
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setObject(3, runId);
            ps.setShort(4, fromStatus.code());
            return ps.executeUpdate() > 0;
        }
    }

    boolean reopenSameGen(Connection conn, UUID runId, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(REOPEN_SAME_GEN))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            return ps.executeUpdate() > 0;
        }
    }

    boolean reopenNextGen(Connection conn, UUID runId, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(REOPEN_NEXT_GEN))) {
            ps.setTimestamp(1, Timestamp.from(now));
            ps.setObject(2, runId);
            return ps.executeUpdate() > 0;
        }
    }

    void clearCompensationEvents(Connection conn, UUID runId, int generation) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(CLEAR_COMPENSATION_EVENTS))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.executeUpdate();
        }
    }

    void clearAllState(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(CLEAR_ALL_STATE))) {
            ps.setObject(1, runId);
            ps.executeUpdate();
        }
    }

    @Nullable Integer findStepOrdinal(Connection conn, UUID runId, int generation, String stepPath) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(FIND_STEP_ORDINAL))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setString(3, stepPath);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : null;
            }
        }
    }

    void truncateFromOrdinal(Connection conn, UUID runId, int generation, int ordinal) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(store.render(UNCONSUME_SIGNALS_FROM_STEPS))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setObject(3, runId);
            ps.setInt(4, generation);
            ps.setInt(5, ordinal);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement(store.render(TRUNCATE_EVENTS_FROM_ORDINAL))) {
            ps.setObject(1, runId);
            ps.setInt(2, generation);
            ps.setInt(3, ordinal);
            ps.executeUpdate();
        }
    }

    private static void appendFilters(StringBuilder sql, List<Object> params, WorkflowAdmin.RunQuery q) {
        if (q.workflowName() != null) {
            sql.append(" AND workflow_name = ?");
            params.add(q.workflowName());
        }
        if (q.businessKey() != null) {
            sql.append(" AND business_key = ?");
            params.add(q.businessKey());
        }
        if (q.businessKeyPrefix() != null) {
            sql.append(" AND business_key LIKE ?");
            params.add(q.businessKeyPrefix() + "%");
        }
        if (q.parentRunId() != null) {
            sql.append(" AND parent_run_id = ?");
            params.add(q.parentRunId());
        }
        if (q.createdAfter() != null) {
            sql.append(" AND created_at >= ?");
            params.add(Timestamp.from(q.createdAfter()));
        }
        if (q.createdBefore() != null) {
            sql.append(" AND created_at <= ?");
            params.add(Timestamp.from(q.createdBefore()));
        }
        if (q.statuses() != null && !q.statuses().isEmpty()) {
            sql.append(" AND status IN (");
            int i = 0;
            for (RunStatus s : q.statuses()) {
                if (i++ > 0) {
                    sql.append(',');
                }
                sql.append(s.code());
            }
            sql.append(')');
        }
    }

    private static void bindParams(PreparedStatement ps, List<Object> params) throws SQLException {
        for (int i = 0; i < params.size(); i++) {
            ps.setObject(i + 1, params.get(i));
        }
    }

    private static WorkflowAdmin.RunInfo mapRunInfo(ResultSet rs) throws SQLException {
        Timestamp finishedTs = rs.getTimestamp("finished_at");
        Timestamp expiresTs = rs.getTimestamp("expires_at");
        return new WorkflowAdmin.RunInfo(
            rs.getObject("id", UUID.class),
            rs.getString("workflow_name"),
            rs.getString("business_key"),
            RunStatus.fromCode(rs.getShort("status")),
            rs.getLong("activation"),
            rs.getInt("generation"),
            rs.getInt("workflow_version"),
            rs.getObject("parent_run_id", UUID.class),
            rs.getString("parent_step_path"),
            rs.getBoolean("cancel_requested"),
            rs.getString("cancel_reason"),
            rs.getInt("failed_activations"),
            WorkflowStore.readError(rs),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant(),
            finishedTs == null ? null : finishedTs.toInstant(),
            expiresTs == null ? null : expiresTs.toInstant()
        );
    }
}

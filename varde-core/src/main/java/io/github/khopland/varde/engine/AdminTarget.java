package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;

/**
 * The rows an admin mutation targets: explicit task ids, or a bounded {@link VardeAdmin.Selector} on one topic.
 *
 * <p>Both forms render to a {@code target} CTE yielding {@code task_id} (plus {@code completed_at} for outcomes) that
 * the mutation joins against, so the per-id and bulk variants of each admin action share one SQL statement. A
 * selector renders as an ordered, {@code LIMIT}ed scan of the topic; queue and dead-letter selections add
 * {@code FOR UPDATE SKIP LOCKED} so they never wait on (or disturb) a concurrent claim, completion or admin call.
 */
public final class AdminTarget {

    /** Which table a target selects from, which decides the filters it accepts. */
    enum Kind {
        QUEUE,
        DEAD_LETTER,
        OUTCOME
    }

    private final long @Nullable [] taskIds;
    private final @Nullable Integer topicId;
    private final VardeAdmin.@Nullable Selector selector;

    private AdminTarget(long @Nullable [] taskIds, @Nullable Integer topicId, VardeAdmin.@Nullable Selector selector) {
        this.taskIds = taskIds;
        this.topicId = topicId;
        this.selector = selector;
    }

    /** Explicit task ids (sorted ascending so bulk row locks acquire in deterministic order without deadlocking). */
    public static AdminTarget ids(long... taskIds) {
        long[] copy = Objects.requireNonNull(taskIds, "taskIds").clone();
        if (copy.length > 1) {
            Arrays.sort(copy);
        }
        return new AdminTarget(copy, null, null);
    }

    /** Explicit task ids scoped to {@code topicId}; ids belonging to any other topic are ignored. */
    public static AdminTarget idsForTopic(int topicId, long... taskIds) {
        long[] copy = Objects.requireNonNull(taskIds, "taskIds").clone();
        if (copy.length > 1) {
            Arrays.sort(copy);
        }
        return new AdminTarget(copy, topicId, null);
    }

    /** A bounded selection on the topic with id {@code topicId} (the selector's topic name is not re-resolved). */
    public static AdminTarget selector(int topicId, VardeAdmin.Selector selector) {
        return new AdminTarget(null, topicId, Objects.requireNonNull(selector, "selector"));
    }

    boolean isEmpty() {
        return taskIds != null && taskIds.length == 0;
    }

    boolean isSelector() {
        return selector != null;
    }

    /**
     * Rejects selector filters that do not apply to {@code kind}, so an operator's filter is never silently ignored.
     */
    static void validate(VardeAdmin.Selector s, Kind kind) {
        validate(s, kind, false);
    }

    static void validate(VardeAdmin.Selector s, Kind kind, boolean allowSuspendReason) {
        List<String> bad = new ArrayList<>();
        if (kind != Kind.QUEUE && s.state() != null) {
            bad.add("state");
        }
        if (kind == Kind.QUEUE && s.errorContains() != null
                && !allowSuspendReason && s.state() != VardeAdmin.QueueState.SUSPENDED) {
            bad.add("errorContains");
        }
        if (kind != Kind.DEAD_LETTER && (s.deadAfter() != null || s.deadBefore() != null)) {
            bad.add("deadAfter/deadBefore");
        }
        if (kind != Kind.OUTCOME && (s.completedAfter() != null || s.completedBefore() != null)) {
            bad.add("completedBetween");
        }
        if (kind != Kind.OUTCOME && s.outcome() != null) {
            bad.add("outcome");
        }
        if (!bad.isEmpty()) {
            String what = switch (kind) {
                case QUEUE -> "queued-task";
                case DEAD_LETTER -> "dead-letter";
                case OUTCOME -> "replay";
            };
            throw new IllegalArgumentException("Selector filters " + bad + " do not apply to " + what + " operations");
        }
    }

    /**
     * Renders the {@code target} CTE body for {@code run_queue} rows matching {@code eligible} (a predicate on alias
     * {@code q} that the mutation itself also enforces), appending its bind values to {@code params}.
     */
    String queueSql(Connection conn, String eligible, List<Object> eligibleParams, List<Object> params)
            throws SQLException {
        if (selector == null) {
            if (topicId != null) {
                params.add(topicId);
                params.add(idArray(conn));
                return "SELECT q.task_id FROM varde.run_queue q WHERE q.topic_id = ? AND q.task_id = ANY(CAST(? AS bigint[])) ORDER BY q.task_id ASC";
            }
            params.add(idArray(conn));
            return "SELECT unnest(CAST(? AS bigint[])) AS task_id";
        }
        validate(selector, Kind.QUEUE, "q.state = 3".equals(eligible));
        StringBuilder sql = new StringBuilder("SELECT q.task_id FROM varde.run_queue q WHERE q.topic_id = ?");
        params.add(Objects.requireNonNull(topicId));
        if (selector.state() != null) {
            sql.append(" AND q.state = ?");
            params.add(selector.state().code());
        }
        sql.append(" AND ").append(eligible);
        params.addAll(eligibleParams);
        appendCommon(sql, params, "q");
        errorFilter(sql, params, "q", "suspend_reason");
        sql.append(" ORDER BY q.task_id ASC LIMIT ? FOR UPDATE OF q SKIP LOCKED");
        params.add(selector.limit());
        return sql.toString();
    }

    /** Renders the {@code target} CTE body for {@code dead_letter} rows. */
    String deadLetterSql(Connection conn, List<Object> params) throws SQLException {
        if (selector == null) {
            if (topicId != null) {
                params.add(topicId);
                params.add(idArray(conn));
                return "SELECT d.task_id FROM varde.dead_letter d WHERE d.topic_id = ? AND d.task_id = ANY(CAST(? AS bigint[])) ORDER BY d.task_id ASC";
            }
            params.add(idArray(conn));
            return "SELECT unnest(CAST(? AS bigint[])) AS task_id";
        }
        validate(selector, Kind.DEAD_LETTER);
        StringBuilder sql = new StringBuilder("SELECT d.task_id FROM varde.dead_letter d WHERE d.topic_id = ?");
        params.add(Objects.requireNonNull(topicId));
        appendCommon(sql, params, "d");
        range(sql, params, "d.dead_at", selector.deadAfter(), selector.deadBefore());
        errorFilter(sql, params, "d", "last_error");
        sql.append(" ORDER BY d.task_id ASC LIMIT ? FOR UPDATE OF d SKIP LOCKED");
        params.add(selector.limit());
        return sql.toString();
    }

    /**
     * Renders the {@code target} CTE body for replayable {@code task_outcome} rows, yielding the columns
     * needed by {@code admin/replay.sql}. Outcomes are immutable, so no row locks are taken.
     */
    String outcomeSql(List<Object> params) {
        if (selector == null) {
            throw new IllegalStateException("outcome targets are selector-only");
        }
        validate(selector, Kind.OUTCOME);
        StringBuilder sql = new StringBuilder("""
            SELECT o.task_id, o.topic_id, o.identifier, o.content_type, o.payload,
                   o.headers, o.system_meta, o.root_id
            FROM varde.task_outcome o
            WHERE o.topic_id = ?""");
        params.add(Objects.requireNonNull(topicId));
        appendCommon(sql, params, "o");
        range(sql, params, "o.completed_at", selector.completedAfter(), selector.completedBefore());
        if (selector.outcome() != null) {
            sql.append(" AND o.outcome = ?");
            params.add(selector.outcome().code());
        }
        errorFilter(sql, params, "o", "last_error");
        sql.append(" ORDER BY o.task_id ASC LIMIT ?");
        params.add(selector.limit());
        return sql.toString();
    }

    /**
     * Renders a read-only {@code SELECT task_id ...} query for dry-run {@code count} and {@code preview} calls
     * without taking row locks.
     */
    String readOnlySql(Kind kind, boolean applyLimit, List<Object> params) {
        return readOnlySql(kind, applyLimit, false, params);
    }

    String readOnlySql(Kind kind, boolean applyLimit, boolean descending, List<Object> params) {
        if (selector == null) {
            throw new IllegalStateException("readOnlySql requires a selector target");
        }
        validate(selector, kind);
        String dir = descending ? "DESC" : "ASC";
        StringBuilder sql = new StringBuilder();
        switch (kind) {
            case QUEUE -> {
                sql.append("SELECT q.task_id FROM varde.run_queue q WHERE q.topic_id = ?");
                params.add(Objects.requireNonNull(topicId));
                if (selector.state() != null) {
                    sql.append(" AND q.state = ?");
                    params.add(selector.state().code());
                }
                appendCommon(sql, params, "q");
                errorFilter(sql, params, "q", "suspend_reason");
                if (applyLimit) {
                    sql.append(" ORDER BY q.task_id ").append(dir).append(" LIMIT ?");
                    params.add(selector.limit());
                }
            }
            case DEAD_LETTER -> {
                sql.append("SELECT d.task_id FROM varde.dead_letter d WHERE d.topic_id = ?");
                params.add(Objects.requireNonNull(topicId));
                appendCommon(sql, params, "d");
                range(sql, params, "d.dead_at", selector.deadAfter(), selector.deadBefore());
                errorFilter(sql, params, "d", "last_error");
                if (applyLimit) {
                    sql.append(" ORDER BY d.task_id ").append(dir).append(" LIMIT ?");
                    params.add(selector.limit());
                }
            }
            case OUTCOME -> {
                sql.append("""
                    SELECT o.task_id
                    FROM varde.task_outcome o
                    WHERE o.topic_id = ?""");
                params.add(Objects.requireNonNull(topicId));
                appendCommon(sql, params, "o");
                range(sql, params, "o.completed_at", selector.completedAfter(), selector.completedBefore());
                if (selector.outcome() != null) {
                    sql.append(" AND o.outcome = ?");
                    params.add(selector.outcome().code());
                }
                errorFilter(sql, params, "o", "last_error");
                if (applyLimit) {
                    sql.append(" ORDER BY o.task_id ").append(dir).append(" LIMIT ?");
                    params.add(selector.limit());
                }
            }
        }
        return sql.toString();
    }

    private void appendCommon(StringBuilder sql, List<Object> params, String alias) {
        VardeAdmin.Selector s = Objects.requireNonNull(selector);
        if (s.afterTaskId() > 0) {
            sql.append(" AND ").append(alias).append(".task_id > ?");
            params.add(s.afterTaskId());
        }
        if (s.beforeTaskId() > 0) {
            sql.append(" AND ").append(alias).append(".task_id < ?");
            params.add(s.beforeTaskId());
        }
        if (s.identifier() != null) {
            sql.append(" AND ").append(alias).append(".identifier = ?");
            params.add(s.identifier());
        }
        if (!s.headers().isEmpty()) {
            sql.append(" AND ").append(alias).append(".headers @> CAST(? AS jsonb)");
            params.add(HeadersJson.encode(s.headers()));
        }
        range(sql, params, alias + ".created_at", s.createdAfter(), s.createdBefore());
    }

    private void errorFilter(StringBuilder sql, List<Object> params, String alias, String column) {
        VardeAdmin.Selector s = Objects.requireNonNull(selector);
        if (s.errorContains() != null) {
            // strpos rather than LIKE so '%' and '_' in operator input are literal
            sql.append(" AND strpos(").append(alias).append('.').append(column).append(", ?) > 0");
            params.add(s.errorContains());
        }
    }

    private static void range(
        StringBuilder sql, List<Object> params, String column, @Nullable Instant from, @Nullable Instant to
    ) {
        if (from != null) {
            sql.append(" AND ").append(column).append(" >= ?");
            params.add(Timestamp.from(from));
        }
        if (to != null) {
            sql.append(" AND ").append(column).append(" < ?");
            params.add(Timestamp.from(to));
        }
    }

    private java.sql.Array idArray(Connection conn) throws SQLException {
        return conn.createArrayOf("bigint", PostgresProtocol.boxLongs(Objects.requireNonNull(taskIds)));
    }

    /** Binds {@code params} positionally starting at index 1. */
    static void bind(PreparedStatement ps, List<Object> params) throws SQLException {
        for (int i = 0; i < params.size(); i++) {
            int idx = i + 1;
            switch (params.get(i)) {
                case null -> ps.setNull(idx, Types.VARCHAR);
                case Boolean v -> ps.setBoolean(idx, v);
                case Short v -> ps.setShort(idx, v);
                case Integer v -> ps.setInt(idx, v);
                case Long v -> ps.setLong(idx, v);
                case String v -> ps.setString(idx, v);
                case Timestamp v -> ps.setTimestamp(idx, v);
                case java.sql.Array v -> ps.setArray(idx, v);
                default -> throw new IllegalArgumentException("Unsupported bind value: " + params.get(i));
            }
        }
    }
}

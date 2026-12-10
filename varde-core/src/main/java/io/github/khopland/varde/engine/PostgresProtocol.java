package io.github.khopland.varde.engine;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;

/**
 * Thin JDBC protocol calling Varde's {@code VOLATILE} PL/pgSQL state machine functions.
 * Every operation executes in a single round trip (plus optional test clock GUC setup).
 */
final class PostgresProtocol {

    static final String SQLSTATE_FENCED = "P0409";
    static final String SQLSTATE_SETTINGS_CONFLICT = "P0412";

    private final Supplier<Duration> clockOffsetSupplier;

    PostgresProtocol(Supplier<Duration> clockOffsetSupplier) {
        this.clockOffsetSupplier = clockOffsetSupplier;
    }

    /** Applies {@code varde.clock_offset} locally to the active transaction when non-zero (tests only). */
    void applyClockOffset(Connection conn) throws SQLException {
        Duration offset = clockOffsetSupplier.get();
        if (offset != null && !offset.isZero()) {
            String interval = offset.toMillis() + " milliseconds";
            try (PreparedStatement ps = conn.prepareStatement("SELECT set_config('varde.clock_offset', ?, true)")) {
                ps.setString(1, interval);
                ps.execute();
            }
        }
    }

    short ensureTopic(Connection conn, String name, TopicOptions options) throws SQLException {
        applyClockOffset(conn);
        RetryPolicy rp = options.retryPolicy();
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT varde._ensure_topic(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
            ps.setString(1, name);
            ps.setShort(2, options.ordering().code());
            ps.setBoolean(3, options.blockLaneOnDeadLetter());
            ps.setInt(4, options.maxActivePerGroup());
            ps.setLong(5, rp.initialDelay().toMillis());
            ps.setDouble(6, rp.multiplier());
            ps.setLong(7, rp.maxDelay().toMillis());
            ps.setDouble(8, rp.jitter());
            ps.setInt(9, rp.maxAttempts());
            if (rp.budget() != null) {
                ps.setLong(10, rp.budget().toMillis());
            } else {
                ps.setNull(10, java.sql.Types.BIGINT);
            }
            ps.setInt(11, options.succeededRetentionDays());
            ps.setInt(12, options.settingsVersion());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getShort(1);
            }
        }
    }

    @Nullable Short findTopicId(Connection conn, String name) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT id FROM varde.topic WHERE name = ?")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getShort(1) : null;
            }
        }
    }

    short getOrCreateTopic(Connection conn, String name) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._get_or_create_topic(?)")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getShort(1);
            }
        }
    }

    long registerNode(Connection conn, String name, Duration lease) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._register_node(?, ?)")) {
            ps.setString(1, name);
            ps.setLong(2, lease.toMillis());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    int unregisterNode(Connection conn, long nodeId) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._unregister_node(?)")) {
            ps.setLong(1, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    TickResult nodeTick(Connection conn, long nodeId, Duration lease, List<ProgressUpdate> progress) throws SQLException {
        applyClockOffset(conn);
        int n = progress.size();
        Long[] ids = new Long[n];
        Integer[] claims = new Integer[n];
        Short[] pcts = new Short[n];
        @Nullable String[] msgs = new @Nullable String[n];
        for (int i = 0; i < n; i++) {
            ProgressUpdate p = progress.get(i);
            ids[i] = p.taskId();
            claims[i] = p.claimToken();
            pcts[i] = (short) p.percent();
            msgs[i] = p.message();
        }
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT alive, server_now, cancel_requested_ids, active_task_ids, active_claims "
                + "FROM varde._node_tick(?, ?, ?, ?, ?, ?)")) {
            ps.setLong(1, nodeId);
            ps.setLong(2, lease.toMillis());
            ps.setArray(3, conn.createArrayOf("bigint", ids));
            ps.setArray(4, conn.createArrayOf("int4", claims));
            ps.setArray(5, conn.createArrayOf("int2", pcts));
            ps.setArray(6, conn.createArrayOf("text", msgs));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                boolean alive = rs.getBoolean(1);
                Instant serverNow = rs.getTimestamp(2).toInstant();
                Set<Long> cancelled = readLongSet(rs.getArray(3));
                long[] activeIds = readLongArray(rs.getArray(4));
                int[] activeClaims = readIntArray(rs.getArray(5));
                return new TickResult(alive, serverNow, cancelled, activeIds, activeClaims);
            }
        }
    }

    int requeueOrphans(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._requeue_orphans(?, ?, ?)")) {
            ps.setLong(1, nodeId);
            ps.setArray(2, conn.createArrayOf("bigint", boxLongs(taskIds)));
            ps.setArray(3, conn.createArrayOf("int4", boxInts(claims)));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    int cancelActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._cancel_active_batch(?, ?, ?)")) {
            ps.setLong(1, nodeId);
            ps.setArray(2, conn.createArrayOf("bigint", boxLongs(taskIds)));
            ps.setArray(3, conn.createArrayOf("int4", boxInts(claims)));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    int filterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, String[] reasons) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._filter_batch(?, ?, ?, ?)")) {
            ps.setLong(1, nodeId);
            ps.setArray(2, conn.createArrayOf("bigint", boxLongs(taskIds)));
            ps.setArray(3, conn.createArrayOf("int4", boxInts(claims)));
            ps.setArray(4, conn.createArrayOf("text", reasons));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    List<PushResult> pushBatch(Connection conn, short topicId, List<EncodedPush> items) throws SQLException {
        applyClockOffset(conn);
        int n = items.size();
        String[] identifiers = new String[n];
        String[] contentTypes = new String[n];
        byte[] @Nullable [] payloads = new byte[n][];
        String[] headers = new String[n];
        String[] systemMetas = new String[n];
        Boolean[] coalescable = new Boolean[n];
        Short[] priorities = new Short[n];
        @Nullable String[] groupKeys = new @Nullable String[n];
        @Nullable String[] dedupKeys = new @Nullable String[n];
        @Nullable Timestamp[] runAts = new @Nullable Timestamp[n];
        @Nullable Timestamp[] expiresAts = new @Nullable Timestamp[n];
        @Nullable Long[] parentIds = new @Nullable Long[n];
        @Nullable Long[] rootIds = new @Nullable Long[n];
        boolean hasLineage = false;

        for (int i = 0; i < n; i++) {
            EncodedPush e = items.get(i);
            identifiers[i] = e.identifier();
            contentTypes[i] = e.contentType();
            payloads[i] = e.payload();
            headers[i] = e.headersJson();
            systemMetas[i] = e.systemMetaJson();
            coalescable[i] = e.coalescable();
            priorities[i] = e.priority();
            groupKeys[i] = e.groupKey();
            dedupKeys[i] = e.dedupKey();
            runAts[i] = e.runAt() != null ? Timestamp.from(e.runAt()) : null;
            expiresAts[i] = e.expiresAt() != null ? Timestamp.from(e.expiresAt()) : null;
            parentIds[i] = e.parentId();
            rootIds[i] = e.rootId();
            if (e.parentId() != null || e.rootId() != null) {
                hasLineage = true;
            }
        }

        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT idx, task_id, status FROM varde._push_batch(?, ?, ?, ?, ?::jsonb[], ?::jsonb[], ?, ?, ?, ?, ?, ?, ?, ?) ORDER BY idx")) {
            ps.setShort(1, topicId);
            ps.setArray(2, conn.createArrayOf("text", identifiers));
            ps.setArray(3, conn.createArrayOf("text", contentTypes));
            ps.setArray(4, conn.createArrayOf("bytea", payloads));
            ps.setArray(5, conn.createArrayOf("text", headers));
            ps.setArray(6, conn.createArrayOf("text", systemMetas));
            ps.setArray(7, conn.createArrayOf("bool", coalescable));
            ps.setArray(8, conn.createArrayOf("int2", priorities));
            ps.setArray(9, conn.createArrayOf("text", groupKeys));
            ps.setArray(10, conn.createArrayOf("text", dedupKeys));
            ps.setArray(11, conn.createArrayOf("timestamptz", runAts));
            ps.setArray(12, conn.createArrayOf("timestamptz", expiresAts));
            if (hasLineage) {
                ps.setArray(13, conn.createArrayOf("bigint", parentIds));
                ps.setArray(14, conn.createArrayOf("bigint", rootIds));
            } else {
                ps.setNull(13, java.sql.Types.ARRAY);
                ps.setNull(14, java.sql.Types.ARRAY);
            }
            List<PushResult> results = new ArrayList<>(n);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    results.add(new PushResult(rs.getLong(2), PushResult.Status.fromCode(rs.getShort(3))));
                }
            }
            return results;
        }
    }

    List<ClaimedRow> claim(Connection conn, short topicId, long nodeId, int limit, int startShard) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT task_id, created_at, identifier, group_key, claims, failures, content_type, payload, headers, system_meta, parent_id, root_id "
                + "FROM varde._claim(?, ?, ?, ?)")) {
            ps.setShort(1, topicId);
            ps.setLong(2, nodeId);
            ps.setInt(3, limit);
            ps.setInt(4, startShard);
            return readClaimedRows(ps);
        }
    }

    int completeBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._complete_batch(?, ?, ?)")) {
            ps.setLong(1, nodeId);
            ps.setArray(2, conn.createArrayOf("bigint", boxLongs(taskIds)));
            ps.setArray(3, conn.createArrayOf("int4", boxInts(claims)));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    List<ClaimedRow> completeAndClaim(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        short topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT task_id, created_at, identifier, group_key, claims, failures, content_type, payload, headers, system_meta, parent_id, root_id "
                + "FROM varde._complete_and_claim(?, ?, ?, ?, ?, ?)")) {
            ps.setLong(1, nodeId);
            ps.setArray(2, conn.createArrayOf("bigint", boxLongs(doneTaskIds)));
            ps.setArray(3, conn.createArrayOf("int4", boxInts(doneClaims)));
            ps.setShort(4, topicId);
            ps.setInt(5, claimLimit);
            ps.setInt(6, startShard);
            return readClaimedRows(ps);
        }
    }

    void failBatch(
        Connection conn,
        long nodeId,
        long[] taskIds,
        int[] claims,
        short[] kinds,
        String[] errors,
        @Nullable Long[] retryInMs
    ) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT task_id, dead, next_run FROM varde._fail_batch(?, ?, ?, ?, ?, ?)")) {
            ps.setLong(1, nodeId);
            ps.setArray(2, conn.createArrayOf("bigint", boxLongs(taskIds)));
            ps.setArray(3, conn.createArrayOf("int4", boxInts(claims)));
            ps.setArray(4, conn.createArrayOf("int2", boxShorts(kinds)));
            ps.setArray(5, conn.createArrayOf("text", errors));
            ps.setArray(6, conn.createArrayOf("bigint", retryInMs));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    // consume
                }
            }
        }
    }

    int laterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, Instant[] runAts) throws SQLException {
        applyClockOffset(conn);
        Timestamp[] ts = new Timestamp[runAts.length];
        for (int i = 0; i < runAts.length; i++) {
            ts[i] = Timestamp.from(runAts[i]);
        }
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._later_batch(?, ?, ?, ?)")) {
            ps.setLong(1, nodeId);
            ps.setArray(2, conn.createArrayOf("bigint", boxLongs(taskIds)));
            ps.setArray(3, conn.createArrayOf("int4", boxInts(claims)));
            ps.setArray(4, conn.createArrayOf("timestamptz", ts));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    HousekeepResult promoteAndExpire(Connection conn, int limit) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT promoted, expired_ttl, requeued, next_wake_at, server_now, topic_ids FROM varde._promote_and_expire(?)")) {
            ps.setInt(1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                Timestamp next = rs.getTimestamp(4);
                Set<Short> topics = new LinkedHashSet<>();
                Array topicArray = rs.getArray(6);
                if (topicArray != null) {
                    for (Object id : (Object[]) topicArray.getArray()) {
                        topics.add(((Number) id).shortValue());
                    }
                }
                return new HousekeepResult(
                    rs.getInt(1),
                    rs.getInt(2),
                    rs.getInt(3),
                    next != null ? next.toInstant() : null,
                    rs.getTimestamp(5).toInstant(),
                    Collections.unmodifiableSet(topics)
                );
            }
        }
    }

    void ensurePartitions(Connection conn) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde.ensure_partitions(varde.tx_now(), 1, 14)")) {
            ps.execute();
        }
    }

    int purgeShortRetention(Connection conn, int limit) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._purge_short_retention(varde.tx_now(), ?)")) {
            ps.setInt(1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    List<ExpiredPartition> findExpiredPartitions(Connection conn, int minRetentionDays) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT parent_rel, partition_rel, detach_pending FROM varde.find_expired_partitions(varde.tx_now(), ?)")) {
            ps.setInt(1, minRetentionDays);
            List<ExpiredPartition> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(new ExpiredPartition(rs.getString(1), rs.getString(2), rs.getBoolean(3)));
                }
            }
            return result;
        }
    }

    /**
     * Detaches (or finalizes a pending detach) and drops an expired partition concurrently
     * outside a transaction block, serialized across nodes with a session advisory try-lock (M6).
     */
    boolean detachAndDropPartitionConcurrently(Connection autoCommitConn, ExpiredPartition part) throws SQLException {
        if (!autoCommitConn.getAutoCommit()) {
            throw new IllegalStateException("DETACH PARTITION CONCURRENTLY requires autoCommit=true");
        }
        if (!isSafePartitionIdent(part.parentRel()) || !isSafePartitionIdent(part.partitionRel())) {
            throw new IllegalArgumentException("Unexpected partition identifier: " + part);
        }
        boolean locked = false;
        try (PreparedStatement lockPs = autoCommitConn.prepareStatement("SELECT pg_try_advisory_lock(1003, 2)");
             ResultSet rs = lockPs.executeQuery()) {
            rs.next();
            locked = rs.getBoolean(1);
        }
        if (!locked) {
            return false;
        }
        try (var st = autoCommitConn.createStatement()) {
            String mode = part.detachPending() ? "FINALIZE" : "CONCURRENTLY";
            try {
                st.execute("ALTER TABLE varde." + part.parentRel()
                    + " DETACH PARTITION varde." + part.partitionRel() + " " + mode);
            } catch (SQLException e) {
                if (!"42P01".equals(e.getSQLState()) && !"42P17".equals(e.getSQLState())) {
                    throw e;
                }
            }
            st.execute("DROP TABLE IF EXISTS varde." + part.partitionRel());
            return true;
        } finally {
            try (PreparedStatement unlockPs = autoCommitConn.prepareStatement("SELECT pg_advisory_unlock(1003, 2)")) {
                unlockPs.execute();
            } catch (SQLException ignored) {
                // Lock will release when connection closes
            }
        }
    }

    private static boolean isSafePartitionIdent(String ident) {
        return ident.matches("^(task_body|task_outcome)(_[0-9]{8})?$");
    }

    Instant dbNow(Connection conn) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde.tx_now()")) {
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getTimestamp(1).toInstant();
            }
        }
    }

    VardeAdmin.TopicStats topicStats(Connection conn, short topicId) throws SQLException {
        long ready = 0;
        long active = 0;
        long scheduled = 0;
        long dead = 0;
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT state, count(*) FROM varde.run_queue WHERE topic_id = ? GROUP BY state")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    switch (rs.getShort(1)) {
                        case 0 -> ready = rs.getLong(2);
                        case 1 -> active = rs.getLong(2);
                        case 2 -> scheduled = rs.getLong(2);
                        default -> {}
                    }
                }
            }
        }
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT count(*) FROM varde.dead_letter WHERE topic_id = ?")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    dead = rs.getLong(1);
                }
            }
        }
        return new VardeAdmin.TopicStats(ready, active, scheduled, dead);
    }

    /** Returns the earliest scheduled {@code run_at} and current DB {@code tx_now()} for a topic, if any scheduled row exists. */
    Optional<NextScheduled> nextScheduledRun(Connection conn, short topicId) throws SQLException {
        applyClockOffset(conn);
        String sql = """
            SELECT min(run_at), varde.tx_now()
            FROM varde.run_queue
            WHERE topic_id = ? AND state = 2
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    Timestamp next = rs.getTimestamp(1);
                    if (next != null) {
                        return Optional.of(new NextScheduled(next.toInstant(), rs.getTimestamp(2).toInstant()));
                    }
                }
                return Optional.empty();
            }
        }
    }

    List<VardeAdmin.TopicQueueSnapshot> queueSnapshots(Connection conn) throws SQLException {
        applyClockOffset(conn);
        String sql = """
            SELECT t.name,
                   COALESCE(q.ready, 0)                                  AS ready,
                   COALESCE(q.active, 0)                                 AS active,
                   COALESCE(q.scheduled, 0)                              AS scheduled,
                   COALESCE(d.dead_letter, 0)                            AS dead_letter,
                   COALESCE(q.failing, 0) + COALESCE(d.dead_letter, 0)   AS failing,
                   q.oldest_ready_at,
                   LEAST(q.oldest_failing_at, d.oldest_dead_at)          AS oldest_failing_at,
                   varde.tx_now()                                        AS taken_at
            FROM varde.topic t
            LEFT JOIN (
                SELECT topic_id,
                       count(*) FILTER (WHERE state = 0)                 AS ready,
                       count(*) FILTER (WHERE state = 1)                 AS active,
                       count(*) FILTER (WHERE state = 2)                 AS scheduled,
                       count(*) FILTER (WHERE failures > 0)              AS failing,
                       min(created_at) FILTER (WHERE state = 0)          AS oldest_ready_at,
                       min(first_failed_at) FILTER (WHERE failures > 0)  AS oldest_failing_at
                FROM varde.run_queue
                GROUP BY topic_id
            ) q ON q.topic_id = t.id
            LEFT JOIN (
                SELECT topic_id,
                       count(*)      AS dead_letter,
                       min(dead_at)  AS oldest_dead_at
                FROM varde.dead_letter
                GROUP BY topic_id
            ) d ON d.topic_id = t.id
            ORDER BY t.name ASC
            """;
        List<VardeAdmin.TopicQueueSnapshot> result = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Timestamp oldestReady = rs.getTimestamp(7);
                Timestamp oldestFailing = rs.getTimestamp(8);
                result.add(new VardeAdmin.TopicQueueSnapshot(
                    rs.getString(1),
                    rs.getLong(2),
                    rs.getLong(3),
                    rs.getLong(4),
                    rs.getLong(5),
                    rs.getLong(6),
                    oldestReady != null ? oldestReady.toInstant() : null,
                    oldestFailing != null ? oldestFailing.toInstant() : null,
                    rs.getTimestamp(9).toInstant()
                ));
            }
        }
        return result;
    }

    List<VardeAdmin.DeadLetterTask> deadLetters(Connection conn, short topicId, String topicName, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT task_id, identifier, claims, failures, created_at, dead_at, content_type, payload, headers, last_error "
                + "FROM varde.dead_letter WHERE topic_id = ? ORDER BY dead_at DESC LIMIT ?")) {
            ps.setShort(1, topicId);
            ps.setInt(2, limit);
            List<VardeAdmin.DeadLetterTask> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(new VardeAdmin.DeadLetterTask(
                        rs.getLong(1),
                        topicName,
                        rs.getString(2),
                        rs.getInt(3),
                        rs.getInt(4),
                        rs.getTimestamp(5).toInstant(),
                        rs.getTimestamp(6).toInstant(),
                        rs.getString(7),
                        rs.getBytes(8),
                        HeadersJson.decode(rs.getString(9)),
                        rs.getString(10)
                    ));
                }
            }
            return result;
        }
    }

    TopicEffect reviveDeadLetters(Connection conn, long[] taskIds) throws SQLException {
        return perTopicEffect(conn, "SELECT topic_id, affected FROM varde._revive_dead_letters(?)", taskIds);
    }

    /** Rows changed by an admin mutation and the topics they belong to (for cross-node wake-ups). */
    record TopicEffect(int affected, Set<Short> topicIds) {}

    private TopicEffect perTopicEffect(Connection conn, String sql, long[] taskIds) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setArray(1, conn.createArrayOf("bigint", boxLongs(taskIds)));
            int total = 0;
            Set<Short> topics = new LinkedHashSet<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    topics.add(rs.getShort(1));
                    total += rs.getInt(2);
                }
            }
            return new TopicEffect(total, Collections.unmodifiableSet(topics));
        }
    }

    Optional<Long> reviveDeadLetterWithPayload(
        Connection conn,
        short topicId,
        long taskId,
        String contentType,
        byte @Nullable [] payload
    ) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT varde._revive_dead_letter_with_payload(?, ?, ?, ?)")) {
            ps.setShort(1, topicId);
            ps.setLong(2, taskId);
            ps.setString(3, contentType);
            if (payload != null) {
                ps.setBytes(4, payload);
            } else {
                ps.setNull(4, java.sql.Types.BINARY);
            }
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                long id = rs.getLong(1);
                return rs.wasNull() ? Optional.empty() : Optional.of(id);
            }
        }
    }

    TopicEffect discardDeadLetters(Connection conn, long[] taskIds) throws SQLException {
        return perTopicEffect(conn, "SELECT topic_id, affected FROM varde._discard_dead_letters(?)", taskIds);
    }

    TopicEffect runNow(Connection conn, long[] taskIds) throws SQLException {
        return perTopicEffect(conn, "SELECT topic_id, affected FROM varde._run_now(?)", taskIds);
    }

    boolean pauseTopic(Connection conn, short topicId) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._pause_topic(?)")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    boolean resumeTopic(Connection conn, short topicId) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT varde._resume_topic(?)")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    Optional<VardeAdmin.TaskSummary> findTask(Connection conn, long taskId) throws SQLException {
        String sql = """
            SELECT id, topic, identifier, state, claims, failures, group_key,
                   parent_id, root_id, created_at, completed_at, last_error, progress, progress_message
            FROM varde.task_view
            WHERE id = ?
            LIMIT 1
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(readTaskSummary(rs)) : Optional.empty();
            }
        }
    }

    List<VardeAdmin.TaskSummary> searchByIdentifier(Connection conn, String identifier, int limit) throws SQLException {
        String sql = """
            SELECT id, topic, identifier, state, claims, failures, group_key,
                   parent_id, root_id, created_at, completed_at, last_error, progress, progress_message
            FROM varde.task_view
            WHERE identifier = ?
            ORDER BY id DESC
            LIMIT ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, identifier);
            ps.setInt(2, limit);
            List<VardeAdmin.TaskSummary> out = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(readTaskSummary(rs));
                }
            }
            return out;
        }
    }

    private static VardeAdmin.TaskSummary readTaskSummary(ResultSet rs) throws SQLException {
        long rawParent = rs.getLong(8);
        Long parentId = rs.wasNull() ? null : rawParent;
        long rawRoot = rs.getLong(9);
        Long rootId = rs.wasNull() ? null : rawRoot;
        Timestamp completedTs = rs.getTimestamp(11);
        short rawProg = rs.getShort(13);
        Integer progress = rs.wasNull() ? null : (int) rawProg;
        return new VardeAdmin.TaskSummary(
            rs.getLong(1),
            rs.getString(2),
            rs.getString(3),
            rs.getString(4),
            rs.getInt(5),
            rs.getInt(6),
            rs.getString(7),
            parentId,
            rootId,
            rs.getTimestamp(10).toInstant(),
            completedTs != null ? completedTs.toInstant() : null,
            rs.getString(12),
            progress,
            rs.getString(14)
        );
    }

    List<VardeAdmin.TopicInfo> listTopics(Connection conn, Set<String> processingLocally) throws SQLException {
        String sql = """
            SELECT name, ordering, block_lane_on_dead_letter, max_active_per_group,
                   succeeded_retention_days, paused_at
            FROM varde.topic
            ORDER BY name ASC
            """;
        List<VardeAdmin.TopicInfo> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                String name = rs.getString(1);
                Timestamp pausedTs = rs.getTimestamp(6);
                out.add(new VardeAdmin.TopicInfo(
                    name,
                    rs.getShort(2) == 1 ? io.github.khopland.varde.Ordering.SINGULAR : io.github.khopland.varde.Ordering.FIFO,
                    rs.getBoolean(3),
                    rs.getInt(4),
                    rs.getInt(5),
                    pausedTs != null ? pausedTs.toInstant() : null,
                    processingLocally.contains(name)
                ));
            }
        }
        return out;
    }

    List<VardeAdmin.NodeInfo> listNodes(Connection conn) throws SQLException {
        applyClockOffset(conn);
        String sql = """
            SELECT id, name, started_at, heartbeat_at, expires_at, stopped_at,
                   (stopped_at IS NULL AND expires_at > varde.clock_now()) AS alive
            FROM varde.node
            ORDER BY id DESC
            LIMIT 200
            """;
        List<VardeAdmin.NodeInfo> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Timestamp stoppedTs = rs.getTimestamp(6);
                out.add(new VardeAdmin.NodeInfo(
                    rs.getLong(1),
                    rs.getString(2),
                    rs.getTimestamp(3).toInstant(),
                    rs.getTimestamp(4).toInstant(),
                    rs.getTimestamp(5).toInstant(),
                    stoppedTs != null ? stoppedTs.toInstant() : null,
                    rs.getBoolean(7)
                ));
            }
        }
        return out;
    }

    List<VardeAdmin.ActiveTaskInfo> activeTasks(Connection conn, short topicId, String topicName, int limit) throws SQLException {
        String sql = """
            SELECT q.task_id, q.identifier, q.claims, q.failures, n.name, q.created_at,
                   q.progress, q.progress_message, q.progress_at, q.cancel_requested_at
            FROM varde.run_queue q
            LEFT JOIN varde.node n ON n.id = q.node_id
            WHERE q.topic_id = ? AND q.state = 1
            ORDER BY q.task_id ASC
            LIMIT ?
            """;
        List<VardeAdmin.ActiveTaskInfo> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    short rawProg = rs.getShort(7);
                    Integer progress = rs.wasNull() ? null : (int) rawProg;
                    Timestamp progTs = rs.getTimestamp(9);
                    Timestamp cancelTs = rs.getTimestamp(10);
                    out.add(new VardeAdmin.ActiveTaskInfo(
                        rs.getLong(1),
                        topicName,
                        rs.getString(2),
                        rs.getInt(3),
                        rs.getInt(4),
                        rs.getString(5),
                        rs.getTimestamp(6).toInstant(),
                        progress,
                        rs.getString(8),
                        progTs != null ? progTs.toInstant() : null,
                        cancelTs != null ? cancelTs.toInstant() : null
                    ));
                }
            }
        }
        return out;
    }

    List<VardeAdmin.QueuedTask> queuedTasks(
        Connection conn,
        short topicId,
        String topicName,
        VardeAdmin.@Nullable QueueState state,
        long afterTaskId,
        int limit
    ) throws SQLException {
        // Keyset paging backed by run_queue_topic_state_id_idx (topic_id, state, task_id ASC).
        // Unfiltered merges top-LIMIT per state so every page stays O(limit) regardless of other topics' backlogs.
        String sql = state != null
            ? """
              SELECT q.task_id, q.identifier, q.state, q.priority, q.claims, q.failures, q.group_key,
                     q.created_at, q.run_at, q.expires_at, n.name, q.progress, q.cancel_requested_at
              FROM varde.run_queue q
              LEFT JOIN varde.node n ON n.id = q.node_id
              WHERE q.topic_id = ? AND q.state = ? AND q.task_id > ?
              ORDER BY q.task_id ASC
              LIMIT ?
              """
            : """
              SELECT q.task_id, q.identifier, q.state, q.priority, q.claims, q.failures, q.group_key,
                     q.created_at, q.run_at, q.expires_at, n.name, q.progress, q.cancel_requested_at
              FROM (
                  (SELECT * FROM varde.run_queue WHERE topic_id = ? AND state = 0 AND task_id > ? ORDER BY task_id ASC LIMIT ?)
                  UNION ALL
                  (SELECT * FROM varde.run_queue WHERE topic_id = ? AND state = 1 AND task_id > ? ORDER BY task_id ASC LIMIT ?)
                  UNION ALL
                  (SELECT * FROM varde.run_queue WHERE topic_id = ? AND state = 2 AND task_id > ? ORDER BY task_id ASC LIMIT ?)
              ) q
              LEFT JOIN varde.node n ON n.id = q.node_id
              ORDER BY q.task_id ASC
              LIMIT ?
              """;
        List<VardeAdmin.QueuedTask> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            if (state != null) {
                ps.setShort(1, topicId);
                ps.setShort(2, state.code());
                ps.setLong(3, afterTaskId);
                ps.setInt(4, limit);
            } else {
                ps.setShort(1, topicId);
                ps.setLong(2, afterTaskId);
                ps.setInt(3, limit);
                ps.setShort(4, topicId);
                ps.setLong(5, afterTaskId);
                ps.setInt(6, limit);
                ps.setShort(7, topicId);
                ps.setLong(8, afterTaskId);
                ps.setInt(9, limit);
                ps.setInt(10, limit);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp expiresTs = rs.getTimestamp(10);
                    short rawProg = rs.getShort(12);
                    Integer progress = rs.wasNull() ? null : (int) rawProg;
                    Timestamp cancelTs = rs.getTimestamp(13);
                    out.add(new VardeAdmin.QueuedTask(
                        rs.getLong(1),
                        topicName,
                        rs.getString(2),
                        VardeAdmin.QueueState.fromCode(rs.getShort(3)),
                        rs.getShort(4),
                        rs.getInt(5),
                        rs.getInt(6),
                        rs.getString(7),
                        rs.getTimestamp(8).toInstant(),
                        rs.getTimestamp(9).toInstant(),
                        expiresTs != null ? expiresTs.toInstant() : null,
                        rs.getString(11),
                        progress,
                        cancelTs != null ? cancelTs.toInstant() : null
                    ));
                }
            }
        }
        return out;
    }

    TopicEffect cancelTasks(Connection conn, long[] taskIds) throws SQLException {
        return perTopicEffect(conn, "SELECT topic_id, affected FROM varde._cancel_tasks(?)", taskIds);
    }

    /** A task created by an admin action (replay or revive) and the topic it was queued on. */
    record NewTask(long taskId, short topicId) {}

    Optional<NewTask> replayOutcome(Connection conn, long taskId, Instant completedAt) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("SELECT task_id, topic_id FROM varde._replay_outcome(?, ?)")) {
            ps.setLong(1, taskId);
            ps.setTimestamp(2, Timestamp.from(completedAt));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(new NewTask(rs.getLong(1), rs.getShort(2))) : Optional.empty();
            }
        }
    }

    List<VardeAdmin.CompletedTask> recentOutcomes(Connection conn, short topicId, String topicName, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT task_id, identifier, outcome, claims, failures, created_at, completed_at, last_error "
                + "FROM varde.task_outcome WHERE topic_id = ? ORDER BY completed_at DESC LIMIT ?")) {
            ps.setShort(1, topicId);
            ps.setInt(2, limit);
            List<VardeAdmin.CompletedTask> result = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(new VardeAdmin.CompletedTask(
                        rs.getLong(1),
                        topicName,
                        rs.getString(2),
                        VardeAdmin.Outcome.fromCode(rs.getShort(3)),
                        rs.getInt(4),
                        rs.getInt(5),
                        rs.getTimestamp(6).toInstant(),
                        rs.getTimestamp(7).toInstant(),
                        rs.getString(8)
                    ));
                }
            }
            return result;
        }
    }

    List<String> findMissingUpcomingPartitions(Connection conn, int daysAhead) throws SQLException {
        applyClockOffset(conn);
        try (PreparedStatement ps = conn.prepareStatement("""
            SELECT rel FROM (
                SELECT 'task_body_' || to_char(d, 'YYYYMMDD') AS rel
                FROM generate_series(
                    (varde.tx_now() AT TIME ZONE 'UTC')::date,
                    (varde.tx_now() AT TIME ZONE 'UTC')::date + ?,
                    interval '1 day'
                ) AS d
                UNION ALL
                SELECT 'task_outcome_' || to_char(d, 'YYYYMMDD') AS rel
                FROM generate_series(
                    (varde.tx_now() AT TIME ZONE 'UTC')::date,
                    (varde.tx_now() AT TIME ZONE 'UTC')::date + ?,
                    interval '1 day'
                ) AS d
            ) expected
            WHERE to_regclass('varde.' || expected.rel) IS NULL
            ORDER BY expected.rel
            """)) {
            ps.setInt(1, daysAhead);
            ps.setInt(2, daysAhead);
            List<String> missing = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    missing.add(rs.getString(1));
                }
            }
            return missing;
        }
    }

    List<String> findTopicConfigDrifts(Connection conn, List<io.github.khopland.varde.Varde.TopicRegistration<?>> regs) throws SQLException {
        List<String> drifts = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT ordering, block_lane_on_dead_letter, max_active_per_group, "
                + "retry_initial_ms, retry_multiplier, retry_max_ms, retry_jitter, "
                + "retry_max_attempts, retry_budget_ms, succeeded_retention_days, settings_version "
                + "FROM varde.topic WHERE name = ?")) {
            for (var reg : regs) {
                TopicOptions opts = reg.options();
                if (opts == null) {
                    continue;
                }
                String topic = reg.ref().name();
                ps.setString(1, topic);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        drifts.add(topic + ": missing from varde.topic");
                        continue;
                    }
                    RetryPolicy rp = opts.retryPolicy();
                    short dbOrdering = rs.getShort(1);
                    if (dbOrdering != opts.ordering().code()) {
                        drifts.add(topic + ": ordering differs (local=" + opts.ordering()
                            + ", db=" + formatOrdering(dbOrdering) + ")");
                    }
                    boolean dbBlockDl = rs.getBoolean(2);
                    if (dbBlockDl != opts.blockLaneOnDeadLetter()) {
                        drifts.add(topic + ": block_lane_on_dead_letter differs (local=" + opts.blockLaneOnDeadLetter()
                            + ", db=" + dbBlockDl + ")");
                    }
                    int dbMaxGroup = rs.getInt(3);
                    if (dbMaxGroup != opts.maxActivePerGroup()) {
                        drifts.add(topic + ": max_active_per_group differs (local=" + opts.maxActivePerGroup()
                            + ", db=" + dbMaxGroup + ")");
                    }
                    long dbRetryInitial = rs.getLong(4);
                    long localRetryInitial = rp.initialDelay().toMillis();
                    if (dbRetryInitial != localRetryInitial) {
                        drifts.add(topic + ": retry_initial_ms differs (local=" + localRetryInitial
                            + ", db=" + dbRetryInitial + ")");
                    }
                    double dbRetryMult = rs.getDouble(5);
                    if (Double.compare(dbRetryMult, rp.multiplier()) != 0) {
                        drifts.add(topic + ": retry_multiplier differs (local=" + rp.multiplier()
                            + ", db=" + dbRetryMult + ")");
                    }
                    long dbRetryMax = rs.getLong(6);
                    long localRetryMax = rp.maxDelay().toMillis();
                    if (dbRetryMax != localRetryMax) {
                        drifts.add(topic + ": retry_max_ms differs (local=" + localRetryMax
                            + ", db=" + dbRetryMax + ")");
                    }
                    double dbRetryJitter = rs.getDouble(7);
                    if (Double.compare(dbRetryJitter, rp.jitter()) != 0) {
                        drifts.add(topic + ": retry_jitter differs (local=" + rp.jitter()
                            + ", db=" + dbRetryJitter + ")");
                    }
                    int dbMaxAttempts = rs.getInt(8);
                    if (dbMaxAttempts != rp.maxAttempts()) {
                        drifts.add(topic + ": retry_max_attempts differs (local=" + rp.maxAttempts()
                            + ", db=" + dbMaxAttempts + ")");
                    }
                    long rawBudget = rs.getLong(9);
                    Long dbBudget = rs.wasNull() ? null : rawBudget;
                    Long localBudget = rp.budget() != null ? rp.budget().toMillis() : null;
                    if (!Objects.equals(dbBudget, localBudget)) {
                        drifts.add(topic + ": retry_budget_ms differs (local=" + localBudget
                            + ", db=" + dbBudget + ")");
                    }
                    int dbRetention = rs.getInt(10);
                    if (dbRetention != opts.succeededRetentionDays()) {
                        drifts.add(topic + ": succeeded_retention_days differs (local=" + opts.succeededRetentionDays()
                            + ", db=" + dbRetention + ")");
                    }
                    int rawVersion = rs.getInt(11);
                    Integer dbVersion = rs.wasNull() ? null : rawVersion;
                    if (!Objects.equals(dbVersion, opts.settingsVersion())) {
                        drifts.add(topic + ": settings_version differs (local=" + opts.settingsVersion()
                            + ", db=" + dbVersion + ")");
                    }
                }
            }
        }
        return drifts;
    }

    private static String formatOrdering(short code) {
        for (Ordering o : Ordering.values()) {
            if (o.code() == code) {
                return o.name();
            }
        }
        return String.valueOf(code);
    }

    private static List<ClaimedRow> readClaimedRows(PreparedStatement ps) throws SQLException {
        List<ClaimedRow> rows = new ArrayList<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                long rawParent = rs.getLong(11);
                Long parentId = rs.wasNull() ? null : rawParent;
                long rawRoot = rs.getLong(12);
                Long rootId = rs.wasNull() ? null : rawRoot;
                rows.add(new ClaimedRow(
                    rs.getLong(1),
                    rs.getTimestamp(2).toInstant(),
                    rs.getString(3),
                    rs.getString(4),
                    rs.getInt(5),
                    rs.getInt(6),
                    rs.getString(7),
                    rs.getBytes(8),
                    HeadersJson.decode(rs.getString(9)),
                    HeadersJson.decode(rs.getString(10)),
                    parentId,
                    rootId
                ));
            }
        }
        return rows;
    }

    private static Set<Long> readLongSet(@Nullable Array arr) throws SQLException {
        if (arr == null) {
            return Set.of();
        }
        Long[] raw = (Long[]) arr.getArray();
        if (raw == null || raw.length == 0) {
            return Set.of();
        }
        Set<Long> set = new HashSet<>(raw.length * 2);
        for (Long id : raw) {
            if (id != null) {
                set.add(id);
            }
        }
        return set;
    }

    private static long[] readLongArray(@Nullable Array arr) throws SQLException {
        if (arr == null) {
            return new long[0];
        }
        Long[] raw = (Long[]) arr.getArray();
        if (raw == null || raw.length == 0) {
            return new long[0];
        }
        long[] out = new long[raw.length];
        for (int i = 0; i < raw.length; i++) {
            out[i] = raw[i] != null ? raw[i] : 0L;
        }
        return out;
    }

    private static int[] readIntArray(@Nullable Array arr) throws SQLException {
        if (arr == null) {
            return new int[0];
        }
        Integer[] raw = (Integer[]) arr.getArray();
        if (raw == null || raw.length == 0) {
            return new int[0];
        }
        int[] out = new int[raw.length];
        for (int i = 0; i < raw.length; i++) {
            out[i] = raw[i] != null ? raw[i] : 0;
        }
        return out;
    }

    private static Long[] boxLongs(long[] values) {
        Long[] out = new Long[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = values[i];
        }
        return out;
    }

    private static Integer[] boxInts(int[] values) {
        Integer[] out = new Integer[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = values[i];
        }
        return out;
    }

    private static Short[] boxShorts(short[] values) {
        Short[] out = new Short[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = values[i];
        }
        return out;
    }

    @SuppressWarnings("ArrayRecordComponent")
    record EncodedPush(
        String identifier,
        String contentType,
        byte @Nullable [] payload,
        String headersJson,
        String systemMetaJson,
        boolean coalescable,
        short priority,
        @Nullable String groupKey,
        @Nullable String dedupKey,
        @Nullable Instant runAt,
        @Nullable Instant expiresAt,
        @Nullable Long parentId,
        @Nullable Long rootId
    ) {}

    @SuppressWarnings("ArrayRecordComponent")
    record ClaimedRow(
        long taskId,
        Instant createdAt,
        String identifier,
        @Nullable String groupKey,
        int claimToken,
        int failures,
        String contentType,
        byte @Nullable [] payload,
        Map<String, String> headers,
        Map<String, String> systemMeta,
        @Nullable Long parentId,
        @Nullable Long rootId
    ) {}

    record ProgressUpdate(long taskId, int claimToken, int percent, @Nullable String message) {}

    @SuppressWarnings("ArrayRecordComponent")
    record TickResult(
        boolean alive,
        Instant serverNow,
        Set<Long> cancelRequestedIds,
        long[] activeTaskIds,
        int[] activeClaims
    ) {}

    /** One housekeeping pass: counts, the next due time, the server clock, and topics that gained ready tasks. */
    record HousekeepResult(
        int promoted,
        int expiredTtl,
        int requeued,
        @Nullable Instant nextWakeAt,
        Instant serverNow,
        Set<Short> topicIds
    ) {}

    record ExpiredPartition(String parentRel, String partitionRel, boolean detachPending) {}

    record NextScheduled(Instant nextRunAt, Instant dbNow) {}
}

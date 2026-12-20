package io.github.khopland.varde.engine;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import io.github.khopland.varde.RetentionPurgeCallback;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.PostgresProtocol.HousekeepResult;
import io.github.khopland.varde.engine.PostgresProtocol.TopicEffect;

import org.jspecify.annotations.Nullable;

/**
 * Event-driven housekeeping in plain Java + SQL:
 * promotes due scheduled tasks, expires TTL-exceeded tasks, requeues active tasks of dead nodes
 * (dead-lettering suspected crash loops), marks expired nodes stopped, computes {@code next_wake_at},
 * and purges short-retention topic outcomes.
 */
final class HousekeepingStore {

    private final DbClock clock;
    private final BatchStore batches;

    HousekeepingStore(DbClock clock, BatchStore batches) {
        this.clock = clock;
        this.batches = batches;
    }

    /**
     * Phase 1 of a housekeeping pass, one statement. Promotes due scheduled tasks, expires TTL-exceeded
     * waiting/ready tasks, marks expired nodes that own no active task as stopped, repairs misaligned
     * {@code lane_shard}s, computes {@code next_wake_at}, and <em>reads</em> (never writes) the active tasks of
     * dead or missing nodes with their claim counts.
     *
     * <p>That read is {@code RequeueSelect} of {@code model/Shards.tla}: the fenced requeue that consumes it
     * ({@link #SQL_REQUEUE_DEAD}) is always a later statement with its own {@code READ COMMITTED} snapshot.
     *
     * <p>The shard-repair probes run per topic ({@code LATERAL}) and are ordered like the ready partial indexes
     * ({@code run_queue_fifo_ready_idx}, {@code run_queue_shard_ready_idx}, {@code run_queue_fair_ready_idx}), so
     * with nothing to repair each probe is one empty index descent; a bare {@code LIMIT} lets the planner pick a full seq scan instead.
     *
     * <p>Every write locates its rows with {@code ctid = ANY(ARRAY(SELECT tid ...))}, so it stays a Tid Scan
     * under a generic plan instead of a hash join against {@code run_queue}. No two writes touch the same
     * row, and outcome and counts match running promote, then expire, then repair as separate statements: a
     * due row whose TTL has also elapsed is locked by both {@code due} and {@code ttl}, deleted once by
     * {@code expired} and counted as promoted too; shard repair skips rows whose TTL has elapsed. A row that a
     * concurrent transaction updates between our snapshot and our row lock is left for the next pass; its due
     * {@code run_at}/{@code expires_at} then pulls {@code next_wake_at} into the past, so that pass comes at once.
     *
     * <p>{@code next_wake_at} sees the pre-statement snapshot, so rows this statement promoted or expired
     * are excluded by {@code task_id} (promoted rows still count toward the TTL minimum: they keep their
     * {@code expires_at}).
     *
     * <p>Parameters: 1 offset micros, 2 offset micros, 3 promote limit, 4 TTL limit, 5-6, 7-8 and 9-10 per-topic and
     * total limits of the repair of unsharded, SINGULAR-shaped and FAIR-shaped tasks, 11 dead-node scan limit.
     */
    static final String SQL_HOUSEKEEP = Sql.load("housekeeping/housekeep");
    private static final HotPlan.Pinned HOUSEKEEP = HotPlan.pin(SQL_HOUSEKEEP);

    /**
     * Phase 2, run only when phase 1 found active tasks of dead nodes: {@code RequeueApply} of
     * {@code model/Shards.tla}. A fresh {@code READ COMMITTED} snapshot, fenced on
     * {@code (task_id, claims, state = 1)}, so a task that completed or was re-claimed since phase 1 is left
     * alone. Suspected crash loops are dead-lettered instead. Expired nodes whose last active tasks this
     * statement released are then marked stopped (their rows are excluded by {@code task_id}, since the
     * statement snapshot still shows them active).
     *
     * <p>Parameters: 1 offset micros, 2 offset micros, 3 requeue ids, 4 requeue claims, 5 crash ids,
     * 6 crash claims.
     */
    static final String SQL_REQUEUE_DEAD = Sql.load("housekeeping/requeue_dead");

    HousekeepResult promoteAndExpire(Connection conn, int limit) throws SQLException {
        long offsetMicros = clock.offsetMicros();
        Set<Integer> wokenTopics = new LinkedHashSet<>();
        int promoted;
        int expiredTtl;
        @Nullable Instant nextWakeAt;
        Instant serverNow;
        List<Long> deadIds = new ArrayList<>();
        List<Integer> deadClaims = new ArrayList<>();
        List<Long> crashIds = new ArrayList<>();
        List<Integer> crashClaims = new ArrayList<>();
        Long[] readyBatches;
        try (PreparedStatement ps = HotPlan.prepare(conn, HOUSEKEEP)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, offsetMicros);
            ps.setInt(3, limit);
            ps.setInt(4, limit);
            ps.setInt(5, limit);
            ps.setInt(6, limit);
            ps.setInt(7, limit);
            ps.setInt(8, limit);
            ps.setInt(9, limit);
            ps.setInt(10, limit);
            ps.setInt(11, limit);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                rs.next();
                promoted = rs.getInt(1);
                expiredTtl = rs.getInt(2);
                addTopics(rs.getArray(3), wokenTopics);
                Array ids = rs.getArray(4);
                if (ids != null) {
                    Object[] idv = (Object[]) ids.getArray();
                    Object[] claimv = (Object[]) rs.getArray(5).getArray();
                    Object[] crashv = (Object[]) rs.getArray(6).getArray();
                    for (int i = 0; i < idv.length; i++) {
                        long id = ((Number) idv[i]).longValue();
                        int claims = ((Number) claimv[i]).intValue();
                        if (Boolean.TRUE.equals(crashv[i])) {
                            crashIds.add(id);
                            crashClaims.add(claims);
                        } else {
                            deadIds.add(id);
                            deadClaims.add(claims);
                        }
                    }
                }
                Timestamp wake = rs.getTimestamp(7);
                nextWakeAt = wake != null ? wake.toInstant() : null;
                serverNow = rs.getTimestamp(8).toInstant();
                readyBatches = TaskClaimer.readLongArray(rs, 9);
            }
        }
        if (readyBatches.length > 0) {
            // Expired tasks were the last pending members of sealed batches
            wokenTopics.addAll(batches.completeReady(conn, List.of(readyBatches)));
        }

        int requeued = 0;
        int reclaimed = 0;
        if (!deadIds.isEmpty() || !crashIds.isEmpty()) {
            try (PreparedStatement ps = conn.prepareStatement(SQL_REQUEUE_DEAD)) {
                ps.setLong(1, offsetMicros);
                ps.setLong(2, offsetMicros);
                ps.setArray(3, conn.createArrayOf("bigint", deadIds.toArray(Long[]::new)));
                ps.setArray(4, conn.createArrayOf("int4", deadClaims.toArray(Integer[]::new)));
                ps.setArray(5, conn.createArrayOf("bigint", crashIds.toArray(Long[]::new)));
                ps.setArray(6, conn.createArrayOf("int4", crashClaims.toArray(Integer[]::new)));
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    requeued = rs.getInt(1);
                    addTopics(rs.getArray(2), wokenTopics);
                    reclaimed = rs.getInt(3);
                    wokenTopics.addAll(batches.completeReady(conn, rs, 4));
                }
            }
        }

        return new HousekeepResult(promoted, expiredTtl, requeued, reclaimed, nextWakeAt, serverNow, wokenTopics);
    }

    private static void addTopics(@Nullable Array topics, Set<Integer> out) throws SQLException {
        if (topics == null) {
            return;
        }
        for (Object id : (Object[]) topics.getArray()) {
            out.add(((Number) id).intValue());
        }
    }

    /** SQL expression for a {@code varde.topic} row's longest outcome retention, in days. */
    static final String LONGEST_OUTCOME_RETENTION = "GREATEST(succeeded_retention_days, filtered_retention_days, "
        + "cancelled_retention_days, expired_retention_days, discarded_retention_days)";

    /**
     * Deletes up to {@code limit} outcomes, over all topics and outcomes together, whose age exceeds their
     * topic and outcome retention, invoking any registered {@link RetentionPurgeCallback}s in the same
     * transaction for each non-empty deleted batch. Returns the number deleted; {@code limit} means there may
     * be more.
     */
    int purgeExpiredOutcomes(
        Connection conn,
        int limit,
        Function<String, List<RetentionPurgeCallback>> callbacksForTopic
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_xact_lock(1003, 3)");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return 0;
            }
        }

        Instant now = clock.txNow(conn);
        List<ShortRetention> retentions = new ArrayList<>();
        String pairsSql = Sql.load("housekeeping/purge_short_retention_pairs");
        try (PreparedStatement ps = conn.prepareStatement(pairsSql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                retentions.add(new ShortRetention(rs.getInt(1), rs.getString(4), rs.getShort(2), rs.getInt(3)));
            }
        }

        int total = 0;
        String deleteOutcomesSql = Sql.load("housekeeping/purge_short_retention_delete_outcomes");

        for (ShortRetention sr : retentions) {
            if (total >= limit) {
                break;
            }
            Instant cutoff = now.minus(java.time.Duration.ofDays(sr.retentionDays()));
            try (PreparedStatement ps = conn.prepareStatement(deleteOutcomesSql)) {
                ps.setInt(1, sr.topicId());
                ps.setShort(2, sr.outcome());
                ps.setTimestamp(3, Timestamp.from(cutoff));
                ps.setInt(4, limit - total);
                total += deleteAndNotify(conn, ps, callbacksForTopic.apply(sr.topicName()), ids ->
                    new RetentionPurgeCallback.PurgeBatch(
                        sr.topicName(),
                        RetentionPurgeCallback.Target.OUTCOME,
                        VardeAdmin.Outcome.fromCode(sr.outcome()),
                        ids,
                        cutoff
                    ));
            }
        }
        return total;
    }

    /**
     * Runs {@code delete}, which returns the id of each row it deletes, and hands the ids to {@code callbacks} in this
     * transaction when there are any. Returns the rows deleted.
     */
    private static int deleteAndNotify(
        Connection conn,
        PreparedStatement delete,
        List<RetentionPurgeCallback> callbacks,
        Function<List<Long>, RetentionPurgeCallback.PurgeBatch> batchOf
    ) throws SQLException {
        List<Long> deletedIds = callbacks.isEmpty() ? null : new ArrayList<>();
        int deleted = 0;
        try (ResultSet rs = delete.executeQuery()) {
            while (rs.next()) {
                deleted++;
                if (deletedIds != null) {
                    deletedIds.add(rs.getLong(1));
                }
            }
        }
        if (deletedIds != null && !deletedIds.isEmpty()) {
            RetentionPurgeCallback.PurgeBatch batch = batchOf.apply(deletedIds);
            for (RetentionPurgeCallback cb : callbacks) {
                cb.onPurge(conn, batch);
            }
        }
        return deleted;
    }

    private record ShortRetention(int topicId, String topicName, short outcome, int retentionDays) {}

    /**
     * Deletes up to {@code limit} dead letters, over all topics together, that died longer ago than their
     * topic's dead-letter retention (topics without one keep theirs), invoking any registered
     * {@link RetentionPurgeCallback}s in the same transaction for each non-empty deleted batch. No outcome
     * row is written.
     */
    int purgeExpiredDeadLetters(
        Connection conn,
        int limit,
        Function<String, List<RetentionPurgeCallback>> callbacksForTopic
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_xact_lock(1003, 4)");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return 0;
            }
        }
        Instant now = clock.txNow(conn);
        List<ShortRetention> topics = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT id, name, dead_letter_retention_days FROM varde.topic WHERE dead_letter_retention_days IS NOT NULL ORDER BY id");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                topics.add(new ShortRetention(rs.getInt(1), rs.getString(2), (short) 0, rs.getInt(3)));
            }
        }
        String sql = Sql.load("housekeeping/purge_expired_dead_letters");
        int total = 0;
        for (ShortRetention topic : topics) {
            if (total >= limit) {
                break;
            }
            Instant cutoff = now.minus(java.time.Duration.ofDays(topic.retentionDays()));
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setInt(1, topic.topicId());
                ps.setTimestamp(2, Timestamp.from(cutoff));
                ps.setInt(3, limit - total);
                total += deleteAndNotify(conn, ps, callbacksForTopic.apply(topic.topicName()), ids ->
                    new RetentionPurgeCallback.PurgeBatch(
                        topic.topicName(),
                        RetentionPurgeCallback.Target.DEAD_LETTER,
                        null,
                        ids,
                        cutoff
                    ));
            }
        }
        return total;
    }

    /**
     * Deletes up to {@code limit} attempt-error rows of finished tasks (no longer queued or dead-lettered)
     * older than their topic's longest outcome retention. Rows of queued or dead-lettered tasks are kept whatever their age.
     * One node prunes at a time: others find the advisory lock taken and delete nothing.
     */
    int pruneAttemptErrors(Connection conn, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_xact_lock(1003, 5)");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return 0;
            }
        }
        String sql = Sql.load("housekeeping/prune_attempt_errors").formatted(LONGEST_OUTCOME_RETENTION);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(clock.txNow(conn)));
            ps.setInt(2, limit);
            return ps.executeUpdate();
        }
    }

    /**
     * Deletes up to {@code limit} ended {@code dedupKey(key, window)} windows, oldest first. Rows another transaction
     * holds (a push claiming the key again) are skipped, so nodes may prune concurrently. Returns the rows deleted.
     */
    int pruneDedupWindows(Connection conn, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(Sql.load("housekeeping/prune_dedup_windows"))) {
            ps.setLong(1, clock.offsetMicros());
            ps.setInt(2, limit);
            return ps.executeUpdate();
        }
    }

    /**
     * Automatically revives up to {@code limit} due dead letters across unpaused topics configured with a
     * dead-letter auto-revive policy. One node revives at a time; others find the advisory lock taken.
     */
    TopicEffect autoReviveDeadLetters(Connection conn, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_xact_lock(1003, 6)");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return new TopicEffect(0, Set.of());
            }
        }
        Instant now = clock.txNow(conn);
        List<AutoRevivePolicy> policies = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT id, dead_letter_auto_revive_ms, dead_letter_max_revives FROM varde.topic "
                    + "WHERE dead_letter_auto_revive_ms IS NOT NULL AND paused_at IS NULL ORDER BY id");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                policies.add(new AutoRevivePolicy(
                    rs.getInt(1),
                    rs.getLong(2),
                    rs.getObject(3, Integer.class)
                ));
            }
        }
        if (policies.isEmpty()) {
            return new TopicEffect(0, Set.of());
        }
        String sql = Sql.load("housekeeping/auto_revive_dead_letters");
        Timestamp nowTs = Timestamp.from(now);
        int total = 0;
        Set<Integer> wokenTopics = new LinkedHashSet<>();
        for (AutoRevivePolicy policy : policies) {
            if (total >= limit) {
                break;
            }
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setInt(1, policy.topicId());
                ps.setTimestamp(2, Timestamp.from(now.minusMillis(policy.afterMs())));
                if (policy.maxRevives() != null) {
                    ps.setInt(3, policy.maxRevives());
                    ps.setInt(4, policy.maxRevives());
                } else {
                    ps.setNull(3, Types.INTEGER);
                    ps.setNull(4, Types.INTEGER);
                }
                ps.setInt(5, limit - total);
                ps.setTimestamp(6, nowTs);
                ps.setTimestamp(7, nowTs);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    int revived = rs.getInt(1);
                    if (revived > 0) {
                        total += revived;
                        wokenTopics.add(policy.topicId());
                    }
                }
            }
        }
        return new TopicEffect(total, wokenTopics);
    }

    private record AutoRevivePolicy(int topicId, long afterMs, @Nullable Integer maxRevives) {}
}

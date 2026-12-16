package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;

/**
 * Facade over Varde's Java + plain-SQL state machine stores.
 *
 * <p>Delegates each lifecycle phase to its dedicated store class:
 * {@link TopicStore}, {@link NodeLeaseStore}, {@link TaskPusher}, {@link TaskClaimer},
 * {@link TaskCompleter}, {@link HousekeepingStore}, {@link PartitionManager}, and {@link AdminStore}.
 */
public final class PostgresProtocol {

    static final String SQLSTATE_FENCED = "P0409";
    static final String SQLSTATE_SETTINGS_CONFLICT = "P0412";

    private final DbClock clock;
    private final TopicStore topicStore;
    private final NodeLeaseStore nodeLeaseStore;
    private final TaskPusher pusher;
    private final TaskClaimer claimer;
    private final TaskCompleter completer;
    private final TaskFailer failer;
    private final HousekeepingStore housekeepingStore;
    private final PartitionManager partitionManager;
    private final AdminStore adminStore;
    private final AdminQueries adminQueries;

    PostgresProtocol(Supplier<Duration> clockOffsetSupplier) {
        this.clock = new DbClock(clockOffsetSupplier);
        this.topicStore = new TopicStore(clock);
        this.nodeLeaseStore = new NodeLeaseStore(clock);
        this.pusher = new TaskPusher(clock);
        this.claimer = new TaskClaimer(clock);
        this.completer = new TaskCompleter(clock, claimer);
        this.failer = new TaskFailer(clock);
        this.housekeepingStore = new HousekeepingStore(clock);
        this.partitionManager = new PartitionManager(clock);
        this.adminStore = new AdminStore(clock);
        this.adminQueries = new AdminQueries(clock);
    }

    /** Public factory for tests that exercise the state machine directly against a JDBC connection. */
    public static PostgresProtocol create(Supplier<Duration> clockOffsetSupplier) {
        return new PostgresProtocol(clockOffsetSupplier);
    }

    // --- Topics ---

    public short ensureTopic(Connection conn, String name, TopicOptions options) throws SQLException {
        return topicStore.ensureTopic(conn, name, options);
    }

    public @Nullable Short findTopicId(Connection conn, String name) throws SQLException {
        return topicStore.findTopicId(conn, name);
    }

    public short getOrCreateTopic(Connection conn, String name) throws SQLException {
        return topicStore.getOrCreateTopic(conn, name);
    }

    List<String> findTopicConfigDrifts(Connection conn, List<Varde.TopicRegistration<?>> regs) throws SQLException {
        return topicStore.findTopicConfigDrifts(conn, regs);
    }

    // --- Nodes & Leases ---

    public long registerNode(Connection conn, String name, Duration lease) throws SQLException {
        return nodeLeaseStore.registerNode(conn, name, lease);
    }

    public int unregisterNode(Connection conn, long nodeId) throws SQLException {
        return nodeLeaseStore.unregisterNode(conn, nodeId);
    }

    public TickResult nodeTick(Connection conn, long nodeId, Duration lease, List<ProgressUpdate> progress)
            throws SQLException {
        return nodeLeaseStore.nodeTick(conn, nodeId, lease, progress);
    }

    public int requeueOrphans(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return nodeLeaseStore.requeueOrphans(conn, nodeId, taskIds, claims);
    }

    // --- Push / Claim / Complete / Fail ---

    public List<PushResult> pushBatch(Connection conn, short topicId, List<EncodedPush> items) throws SQLException {
        return pusher.pushBatch(conn, topicId, items);
    }

    List<PushResult> pushBatch(
        Connection conn, short topicId, List<EncodedPush> items, @Nullable Long batchId, boolean held
    ) throws SQLException {
        return pusher.pushBatch(conn, topicId, items, batchId, held);
    }

    public List<ClaimedRow> claim(Connection conn, short topicId, long nodeId, int limit, int startShard)
            throws SQLException {
        return claimer.claim(conn, topicId, nodeId, limit, startShard);
    }

    /** True when this node's ordering hint says {@code topicId} is FIFO (claims are then one statement). */
    boolean isFifoHint(short topicId) {
        return claimer.isFifoHint(topicId);
    }

    boolean recordSucceededHint(short topicId) {
        return claimer.recordSucceededHint(topicId);
    }

    /**
     * Single-statement FIFO claim for {@code autoCommit = true} connections; {@code null} means the topic
     * is SINGULAR (nothing changed) and the claim must be repeated via SINGULAR.
     */
    @Nullable List<ClaimedRow> claimFifoSingleStatement(Connection conn, short topicId, long nodeId, int limit)
            throws SQLException {
        return claimer.claimFifoSingleStatement(conn, topicId, nodeId, limit);
    }

    /**
     * Single-statement SINGULAR claim for {@code autoCommit = true} connections using leased shards in
     * {@code varde.singular_shard}; {@code null} means fallback to transactional claim is needed.
     */
    @Nullable List<ClaimedRow> claimSingularSingleStatement(
        Connection conn, short topicId, long nodeId, int limit, int startShard
    ) throws SQLException {
        return claimer.claimSingularSingleStatement(conn, topicId, nodeId, limit, startShard);
    }

    /**
     * Single-statement SINGULAR E1 {@code completeAndClaim} for {@code autoCommit = true} connections;
     * {@code null} means {@code lean_ok = false} (zero writes occurred) and caller should fall back to
     * transactional {@link #completeAndClaim}.
     */
    @Nullable List<ClaimedRow> completeAndClaimSingularSingleStatement(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        short topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        return completer.completeAndClaimSingularSingleStatement(
            conn, nodeId, doneTaskIds, doneClaims, topicId, claimLimit, startShard);
    }

    /**
     * Single-statement FIFO E1 {@code completeAndClaim} for {@code autoCommit = true} connections: a fenced
     * batch throws {@code SQLSTATE_FENCED} with zero changes made. {@code null} means the batch completed but
     * the topic is SINGULAR, so the next batch must be claimed separately inside an explicit transaction.
     */
    @Nullable List<ClaimedRow> completeAndClaimFifoSingleStatement(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        short topicId,
        int claimLimit
    ) throws SQLException {
        return completeAndClaimFifoSingleStatement(conn, nodeId, doneTaskIds, doneClaims, false, topicId, claimLimit);
    }

    @Nullable List<ClaimedRow> completeAndClaimFifoSingleStatement(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        boolean hasBatch,
        short topicId,
        int claimLimit
    ) throws SQLException {
        return completer.completeAndClaimFifoSingleStatement(
            conn, nodeId, doneTaskIds, doneClaims, hasBatch, topicId, claimLimit);
    }

    public int completeBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return completer.completeBatch(conn, nodeId, taskIds, claims, false);
    }

    int completeBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, boolean hasBatch) throws SQLException {
        return completer.completeBatch(conn, nodeId, taskIds, claims, hasBatch);
    }

    public int cancelActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return completer.cancelActiveBatch(conn, nodeId, taskIds, claims);
    }

    public int filterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons)
            throws SQLException {
        return completer.filterBatch(conn, nodeId, taskIds, claims, reasons);
    }

    public List<ClaimedRow> completeAndClaim(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        short topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        return completer.completeAndClaim(conn, nodeId, doneTaskIds, doneClaims, false, topicId, claimLimit, startShard);
    }

    List<ClaimedRow> completeAndClaim(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        boolean hasBatch,
        short topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        return completer.completeAndClaim(conn, nodeId, doneTaskIds, doneClaims, hasBatch, topicId, claimLimit, startShard);
    }

    public int failBatch(
        Connection conn,
        long nodeId,
        long[] taskIds,
        int[] claims,
        short[] kinds,
        @Nullable String[] errors,
        @Nullable Long[] retryInMs
    ) throws SQLException {
        return failer.failBatch(conn, nodeId, taskIds, claims, kinds, errors, retryInMs).size();
    }

    public List<FailOutcome> failBatchDetailed(
        Connection conn,
        long nodeId,
        long[] taskIds,
        int[] claims,
        short[] kinds,
        @Nullable String[] errors,
        @Nullable Long[] retryInMs
    ) throws SQLException {
        return failer.failBatch(conn, nodeId, taskIds, claims, kinds, errors, retryInMs);
    }

    /** Reschedules owned active tasks to run {@code delayMicros[i]} after the database's current time. */
    public int laterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, long[] delayMicros)
            throws SQLException {
        return failer.laterBatch(conn, nodeId, taskIds, claims, delayMicros);
    }

    // --- Housekeeping & Partitions ---

    public HousekeepResult promoteAndExpire(Connection conn, int limit) throws SQLException {
        return housekeepingStore.promoteAndExpire(conn, limit);
    }

    /**
     * Daily partitions kept ahead of today (UTC). Every attached partition is planned (and, for generic plans,
     * initialized) by statements that write or query {@code task_outcome}, so the horizon
     * is kept short: housekeeping re-runs {@link #ensurePartitions(Connection)} every 6 hours, and if it stops, the
     * partitions it already created last at least 72 hours past its last successful run. {@code VardeHealth} turns DEGRADED as soon as any partition for
     * today through today + 2 is missing.
     */
    public static final int PARTITION_DAYS_AHEAD = 3;

    /** Daily partitions kept behind today (UTC), for rows whose {@code created_at} is slightly in the past. */
    public static final int PARTITION_DAYS_BACK = 1;

    /** Ensures the default partition window; a single catalog query when every partition already exists. */
    public int ensurePartitions(Connection conn) throws SQLException {
        return partitionManager.ensurePartitions(conn, PARTITION_DAYS_BACK, PARTITION_DAYS_AHEAD);
    }

    public int ensurePartitions(Connection conn, Instant center, int daysBack, int daysAhead) throws SQLException {
        return partitionManager.ensurePartitions(conn, center, daysBack, daysAhead);
    }

    public int purgeShortRetention(Connection conn, int limit) throws SQLException {
        return housekeepingStore.purgeShortRetention(conn, limit);
    }

    public int purgeExpiredDeadLetters(Connection conn, int limit) throws SQLException {
        return housekeepingStore.purgeExpiredDeadLetters(conn, limit);
    }

    public int pruneAttemptErrors(Connection conn, int limit) throws SQLException {
        return housekeepingStore.pruneAttemptErrors(conn, limit);
    }

    public List<VardeAdmin.AttemptError> attemptErrors(Connection conn, long taskId) throws SQLException {
        return adminQueries.attemptErrors(conn, taskId);
    }

    public int pruneStoppedNodes(Connection conn, Duration retention, int limit) throws SQLException {
        return nodeLeaseStore.pruneStoppedNodes(conn, retention, limit);
    }

    public List<ExpiredPartition> findExpiredPartitions(Connection conn, int minRetentionDays) throws SQLException {
        return partitionManager.findExpiredPartitions(conn, minRetentionDays);
    }

    public boolean detachAndDropPartitionConcurrently(Connection autoCommitConn, ExpiredPartition part)
            throws SQLException {
        return partitionManager.detachAndDropPartitionConcurrently(autoCommitConn, part);
    }

    List<String> findMissingUpcomingPartitions(Connection conn, int daysAhead) throws SQLException {
        return partitionManager.findMissingUpcomingPartitions(conn, daysAhead);
    }

    // --- Time & Admin ---

    public Instant dbNow(Connection conn) throws SQLException {
        return clock.txNow(conn);
    }

    VardeAdmin.TopicStats topicStats(Connection conn, short topicId) throws SQLException {
        return adminQueries.topicStats(conn, topicId);
    }

    Optional<NextScheduled> nextScheduledRun(Connection conn, short topicId) throws SQLException {
        return adminQueries.nextScheduledRun(conn, topicId);
    }

    List<VardeAdmin.TopicQueueSnapshot> queueSnapshots(Connection conn) throws SQLException {
        return adminQueries.queueSnapshots(conn);
    }

    List<VardeAdmin.DeadLetterTask> deadLetters(Connection conn, short topicId, String topicName, int limit)
            throws SQLException {
        return adminQueries.deadLetters(conn, topicId, topicName, limit);
    }

    List<VardeAdmin.DeadLetterTask> deadLetters(
        Connection conn, short topicId, String topicName, long afterTaskId, int limit
    ) throws SQLException {
        return adminQueries.deadLetters(conn, topicId, topicName, afterTaskId, limit);
    }

    public TopicEffect reviveDeadLetters(Connection conn, long[] taskIds) throws SQLException {
        return adminStore.reviveDeadLetters(conn, AdminTarget.ids(taskIds));
    }

    public TopicEffect reviveDeadLetters(Connection conn, AdminTarget target) throws SQLException {
        return adminStore.reviveDeadLetters(conn, target);
    }

    public Optional<Long> reviveDeadLetterWithPayload(
        Connection conn,
        short topicId,
        long taskId,
        String contentType,
        byte @Nullable [] payload
    ) throws SQLException {
        return adminStore.reviveDeadLetterWithPayload(conn, topicId, taskId, contentType, payload);
    }

    public TopicEffect discardDeadLetters(Connection conn, long[] taskIds) throws SQLException {
        return adminStore.discardDeadLetters(conn, AdminTarget.ids(taskIds));
    }

    public TopicEffect discardDeadLetters(Connection conn, AdminTarget target) throws SQLException {
        return adminStore.discardDeadLetters(conn, target);
    }

    public TopicEffect runNow(Connection conn, long[] taskIds) throws SQLException {
        return adminStore.runNow(conn, AdminTarget.ids(taskIds));
    }

    public TopicEffect runNow(Connection conn, AdminTarget target) throws SQLException {
        return adminStore.runNow(conn, target);
    }

    /** Moves ready/scheduled tasks to run at {@code runAt} (scheduled if it is in the future, ready otherwise). */
    public TopicEffect reschedule(Connection conn, AdminTarget target, Instant runAt) throws SQLException {
        return adminStore.reschedule(conn, target, runAt);
    }

    /** Sets the priority of ready/scheduled tasks on FIFO topics; SINGULAR tasks are skipped. */
    public TopicEffect reprioritize(Connection conn, AdminTarget target, short priority) throws SQLException {
        return adminStore.reprioritize(conn, target, priority);
    }

    /** Replays the finished tasks a selector target matches, lowest original task id first. */
    public List<Replayed> replayOutcomes(Connection conn, AdminTarget target) throws SQLException {
        return adminStore.replayOutcomes(conn, target);
    }

    Optional<Short> topicOrdering(Connection conn, short topicId) throws SQLException {
        return adminQueries.topicOrdering(conn, topicId);
    }

    public boolean pauseTopic(Connection conn, short topicId) throws SQLException {
        return adminStore.pauseTopic(conn, topicId);
    }

    public boolean resumeTopic(Connection conn, short topicId) throws SQLException {
        return adminStore.resumeTopic(conn, topicId);
    }

    Optional<AdminStore.DroppedTopic> dropTopic(Connection conn, String name) throws SQLException {
        return adminStore.dropTopic(conn, name);
    }

    int purgeDroppedTopicOutcomes(Connection conn, short topicId, int limit) throws SQLException {
        return adminStore.purgeDroppedTopicOutcomes(conn, topicId, limit);
    }

    int purgeDroppedTopicAttemptErrors(Connection conn, short topicId, int limit) throws SQLException {
        return adminStore.purgeDroppedTopicAttemptErrors(conn, topicId, limit);
    }

    Optional<VardeAdmin.TaskSummary> findTask(Connection conn, long taskId) throws SQLException {
        return adminQueries.findTask(conn, taskId);
    }

    List<VardeAdmin.TaskSummary> searchByIdentifier(Connection conn, String identifier, int limit) throws SQLException {
        return adminQueries.searchByIdentifier(conn, identifier, limit);
    }

    List<VardeAdmin.TopicInfo> listTopics(Connection conn, Set<String> processingLocally) throws SQLException {
        return adminQueries.listTopics(conn, processingLocally);
    }

    List<VardeAdmin.NodeInfo> listNodes(Connection conn) throws SQLException {
        return adminQueries.listNodes(conn);
    }

    List<VardeAdmin.ActiveTaskInfo> activeTasks(Connection conn, short topicId, String topicName, int limit)
            throws SQLException {
        return adminQueries.activeTasks(conn, topicId, topicName, limit);
    }

    List<VardeAdmin.QueuedTask> queuedTasks(
        Connection conn,
        short topicId,
        String topicName,
        VardeAdmin.@Nullable QueueState state,
        long afterTaskId,
        int limit
    ) throws SQLException {
        return adminQueries.queuedTasks(conn, topicId, topicName, state, afterTaskId, limit);
    }

    public TopicEffect cancelTasks(Connection conn, long[] taskIds) throws SQLException {
        return adminStore.cancelTasks(conn, AdminTarget.ids(taskIds));
    }

    public TopicEffect cancelTasks(Connection conn, AdminTarget target) throws SQLException {
        return adminStore.cancelTasks(conn, target);
    }

    public int cancelPending(Connection conn, short topicId, String identifier) throws SQLException {
        return adminStore.cancelPending(conn, topicId, identifier);
    }

    public Optional<NewTask> replayOutcome(Connection conn, long taskId, Instant completedAt) throws SQLException {
        return adminStore.replayOutcome(conn, taskId, completedAt);
    }

    List<VardeAdmin.CompletedTask> recentOutcomes(Connection conn, short topicId, String topicName, int limit)
            throws SQLException {
        return adminQueries.recentOutcomes(conn, topicId, topicName, limit);
    }

    List<VardeAdmin.CompletedTask> outcomes(
        Connection conn,
        short topicId,
        String topicName,
        Instant from,
        Instant to,
        VardeAdmin.@Nullable Outcome outcome,
        VardeAdmin.@Nullable OutcomeCursor before,
        int limit
    ) throws SQLException {
        return adminQueries.outcomes(conn, topicId, topicName, from, to, outcome, before, limit);
    }

    List<VardeAdmin.OutcomeCounts> outcomeCounts(Connection conn, @Nullable Short topicId, Instant from, Instant to)
            throws SQLException {
        return adminQueries.outcomeCounts(conn, topicId, from, to);
    }

    long count(Connection conn, AdminTarget target, AdminTarget.Kind kind) throws SQLException {
        return adminQueries.count(conn, target, kind);
    }

    List<VardeAdmin.TaskSummary> preview(Connection conn, AdminTarget target, AdminTarget.Kind kind)
            throws SQLException {
        return adminQueries.preview(conn, target, kind);
    }

    List<VardeAdmin.TaskSummary> lineage(Connection conn, long taskId, int limit) throws SQLException {
        return adminQueries.lineage(conn, taskId, limit);
    }

    VardeAdmin.RateLimitOverride setRateLimit(
        Connection conn, String topic, int permits, Duration per, int burst
    ) throws SQLException {
        return adminStore.setRateLimit(conn, topic, permits, per, burst);
    }

    boolean clearRateLimit(Connection conn, String topic) throws SQLException {
        return adminStore.clearRateLimit(conn, topic);
    }

    List<VardeAdmin.RateLimitOverride> rateLimits(Connection conn) throws SQLException {
        return adminQueries.rateLimits(conn);
    }

    // --- Shared helpers & records ---

    static List<ClaimedRow> readClaimedRows(PreparedStatement ps) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            return readClaimedRows(rs);
        }
    }

    static List<ClaimedRow> readClaimedRows(ResultSet rs) throws SQLException {
        List<ClaimedRow> rows = new ArrayList<>();
        while (rs.next()) {
            rows.add(readClaimedRow(rs));
        }
        return rows;
    }

    static ClaimedRow readClaimedRow(ResultSet rs) throws SQLException {
        long rawParent = rs.getLong(10);
        Long parentId = rs.wasNull() ? null : rawParent;
        long rawRoot = rs.getLong(11);
        Long rootId = rs.wasNull() ? null : rawRoot;
        return new ClaimedRow(
            rs.getLong(1),
            rs.getTimestamp(2).toInstant(),
            rs.getString(3),
            rs.getInt(4),
            rs.getInt(5),
            rs.getString(6),
            rs.getBytes(7),
            HeadersJson.decode(rs.getString(8)),
            HeadersJson.decode(rs.getString(9)),
            parentId,
            rootId,
            rs.getBoolean(12)
        );
    }

    static Long[] boxLongs(long[] values) {
        Long[] out = new Long[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = values[i];
        }
        return out;
    }

    static Integer[] boxInts(int[] values) {
        Integer[] out = new Integer[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = values[i];
        }
        return out;
    }

    @SuppressWarnings("ArrayRecordComponent")
    public record EncodedPush(
        String identifier,
        String contentType,
        byte @Nullable [] payload,
        String headersJson,
        String systemMetaJson,
        Insertion insertion,
        short priority,
        @Nullable String dedupKey,
        @Nullable Instant runAt,
        @Nullable Instant expiresAt,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Long delayMicros,
        @Nullable Long ttlMicros
    ) {
        public EncodedPush {
            java.util.Objects.requireNonNull(insertion, "insertion");
        }

        public EncodedPush(
            String identifier,
            String contentType,
            byte @Nullable [] payload,
            String headersJson,
            String systemMetaJson,
            boolean coalescable,
            short priority,
            @Nullable String dedupKey,
            @Nullable Instant runAt,
            @Nullable Instant expiresAt,
            @Nullable Long parentId,
            @Nullable Long rootId
        ) {
            this(identifier, contentType, payload, headersJson, systemMetaJson,
                coalescable ? Insertion.COALESCE : Insertion.APPEND,
                priority, dedupKey, runAt, expiresAt, parentId, rootId, null, null);
        }

        public boolean coalescable() {
            return insertion == Insertion.COALESCE;
        }
    }

    @SuppressWarnings("ArrayRecordComponent")
    public record ClaimedRow(
        long taskId,
        Instant createdAt,
        String identifier,
        int claimToken,
        int failures,
        String contentType,
        byte @Nullable [] payload,
        Map<String, String> headers,
        Map<String, String> systemMeta,
        @Nullable Long parentId,
        @Nullable Long rootId,
        boolean inBatch
    ) {}

    public record ProgressUpdate(long taskId, int claimToken, int percent, @Nullable String message) {}

    @SuppressWarnings("ArrayRecordComponent")
    public record TickResult(
        boolean alive,
        Instant serverNow,
        Set<Long> cancelRequestedIds,
        long[] activeTaskIds,
        int[] activeClaims
    ) {}

    public record HousekeepResult(
        int promoted,
        int expiredTtl,
        int requeued,
        @Nullable Instant nextWakeAt,
        Instant serverNow,
        Set<Short> topicIds
    ) {}

    public record TopicEffect(int affected, Set<Short> topicIds) {}

    public record NewTask(long taskId, short topicId) {}

    /** One replayed task: the original task id, the new task id, and its topic. */
    public record Replayed(long originalTaskId, long newTaskId, short topicId) {}

    public record ExpiredPartition(String parentRel, String partitionRel, boolean detachPending) {}

    public record FailOutcome(long taskId, boolean dead, @Nullable Instant nextRun) {}

    record NextScheduled(Instant nextRunAt, Instant dbNow) {}
}

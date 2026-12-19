package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.InternalTopic;

import org.jspecify.annotations.Nullable;

/**
 * Facade over Varde's Java + plain-SQL state machine stores.
 *
 * <p>Delegates each lifecycle phase to its dedicated store class:
 * {@link TopicStore}, {@link NodeLeaseStore}, {@link TaskPusher}, {@link TaskClaimer},
 * {@link TaskCompleter}, {@link HousekeepingStore}, and {@link AdminStore}.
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
    private final AdminStore adminStore;
    private final AdminQueries adminQueries;

    PostgresProtocol(Supplier<Duration> clockOffsetSupplier) {
        this(clockOffsetSupplier, false);
    }

    PostgresProtocol(Supplier<Duration> clockOffsetSupplier, boolean startNewTopicsPaused) {
        this.clock = new DbClock(clockOffsetSupplier);
        this.topicStore = new TopicStore(clock, startNewTopicsPaused);
        this.nodeLeaseStore = new NodeLeaseStore(clock);
        this.pusher = new TaskPusher(clock);
        this.claimer = new TaskClaimer(clock);
        this.completer = new TaskCompleter(clock, claimer);
        this.failer = new TaskFailer(clock);
        this.housekeepingStore = new HousekeepingStore(clock);
        this.adminStore = new AdminStore(clock);
        this.adminQueries = new AdminQueries(clock);
    }

    /** Public factory for tests that exercise the state machine directly against a JDBC connection. */
    public static PostgresProtocol create(Supplier<Duration> clockOffsetSupplier) {
        return new PostgresProtocol(clockOffsetSupplier);
    }

    // --- Topics ---

    public int ensureTopic(Connection conn, String name, TopicOptions options) throws SQLException {
        return topicStore.ensureTopic(conn, name, options);
    }

    public @Nullable Integer findTopicId(Connection conn, String name) throws SQLException {
        return topicStore.findTopicId(conn, name);
    }

    public int getOrCreateTopic(Connection conn, String name) throws SQLException {
        return topicStore.getOrCreateTopic(conn, name);
    }

    List<String> findTopicConfigDrifts(Connection conn, List<InternalTopic<?>> regs) throws SQLException {
        return topicStore.findTopicConfigDrifts(conn, regs);
    }

    // --- Nodes & Leases ---

    public long registerNode(Connection conn, String name, Duration lease) throws SQLException {
        return nodeLeaseStore.registerNode(conn, name, lease);
    }

    public int unregisterNode(Connection conn, long nodeId) throws SQLException {
        return nodeLeaseStore.unregisterNode(conn, nodeId);
    }

    public TickResult nodeTick(Connection conn, long nodeId, Duration lease)
            throws SQLException {
        return nodeLeaseStore.nodeTick(conn, nodeId, lease);
    }

    public int requeueOrphans(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return nodeLeaseStore.requeueOrphans(conn, nodeId, taskIds, claims);
    }

    // --- Push / Claim / Complete / Fail ---

    public List<PushResult> pushBatch(Connection conn, int topicId, List<EncodedPush> items) throws SQLException {
        return pusher.pushBatch(conn, topicId, items, true);
    }

    List<PushResult> pushBatch(
        Connection conn, int topicId, List<EncodedPush> items, boolean synchronousCommit
    ) throws SQLException {
        return pusher.pushBatch(conn, topicId, items, synchronousCommit);
    }

    public List<ClaimedRow> claim(Connection conn, int topicId, long nodeId, int limit, int startShard)
            throws SQLException {
        return claimer.claim(conn, topicId, nodeId, limit, startShard);
    }

    /** True when this node's ordering hint says {@code topicId} is FIFO (claims are then one statement). */
    boolean isFifoHint(int topicId) {
        return claimer.isFifoHint(topicId);
    }

    boolean recordSucceededHint(int topicId) {
        return claimer.recordSucceededHint(topicId);
    }

    /**
     * Single-statement FIFO claim for {@code autoCommit = true} connections; {@code null} means the topic
     * is SINGULAR (nothing changed) and the claim must be repeated via SINGULAR.
     */
    @Nullable List<ClaimedRow> claimFifoSingleStatement(
        Connection conn, int topicId, long nodeId, int limit, boolean synchronousCommit
    ) throws SQLException {
        return claimer.claimFifoSingleStatement(conn, topicId, nodeId, limit, synchronousCommit);
    }

    /**
     * Single-statement SINGULAR claim for {@code autoCommit = true} connections using leased shards in
     * {@code varde.singular_shard}; {@code null} means fallback to transactional claim is needed.
     */
    @Nullable List<ClaimedRow> claimSingularSingleStatement(
        Connection conn, int topicId, long nodeId, int limit, int startShard, boolean synchronousCommit
    ) throws SQLException {
        return claimer.claimSingularSingleStatement(conn, topicId, nodeId, limit, startShard, synchronousCommit);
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
        int topicId,
        int claimLimit,
        int startShard,
        boolean synchronousCommit
    ) throws SQLException {
        return completer.completeAndClaimSingularSingleStatement(
            conn, nodeId, doneTaskIds, doneClaims, topicId, claimLimit, startShard, synchronousCommit);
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
        int topicId,
        int claimLimit
    ) throws SQLException {
        return completeAndClaimFifoSingleStatement(conn, nodeId, doneTaskIds, doneClaims, topicId, claimLimit, true);
    }

    @Nullable List<ClaimedRow> completeAndClaimFifoSingleStatement(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int topicId,
        int claimLimit,
        boolean synchronousCommit
    ) throws SQLException {
        return completer.completeAndClaimFifoSingleStatement(
            conn, nodeId, doneTaskIds, doneClaims, topicId, claimLimit, synchronousCommit);
    }

    public int completeBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return completer.completeBatch(conn, nodeId, taskIds, claims);
    }

    /** {@link #completeBatch(Connection, long, long[], int[])} for tasks of one topic: usually one round trip. */
    int completeBatch(Connection conn, long nodeId, int topicId, long[] taskIds, int[] claims) throws SQLException {
        return completer.completeBatch(conn, nodeId, topicId, taskIds, claims);
    }

    int completeBatchWithDetail(
        Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] details
    ) throws SQLException {
        return completer.completeBatchWithDetail(conn, nodeId, taskIds, claims, details);
    }

    public int cancelActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return completer.cancelActiveBatch(conn, nodeId, taskIds, claims).size();
    }

    /** {@link #cancelActiveBatch} returning the ids it finished; an id missing from the result was fenced. */
    Set<Long> cancelActiveBatchDetailed(Connection conn, long nodeId, long[] taskIds, int[] claims)
            throws SQLException {
        return completer.cancelActiveBatch(conn, nodeId, taskIds, claims);
    }

    public int filterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons)
            throws SQLException {
        return completer.filterBatch(conn, nodeId, taskIds, claims, reasons).size();
    }

    /** {@link #filterBatch} returning the ids it finished; an id missing from the result was fenced. */
    Set<Long> filterBatchDetailed(
        Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons
    ) throws SQLException {
        return completer.filterBatch(conn, nodeId, taskIds, claims, reasons);
    }

    public List<ClaimedRow> completeAndClaim(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        return completer.completeAndClaim(conn, nodeId, doneTaskIds, doneClaims, topicId, claimLimit, startShard);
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
        return failer.laterBatch(conn, nodeId, taskIds, claims, delayMicros).count();
    }

    /** {@link #laterBatch} returning which tasks were rescheduled and which were cancelled instead. */
    TaskFailer.Moved laterBatchDetailed(
        Connection conn, long nodeId, long[] taskIds, int[] claims, long[] delayMicros
    ) throws SQLException {
        return failer.laterBatch(conn, nodeId, taskIds, claims, delayMicros);
    }

    /** Suspends owned active tasks in state {@code 3} with optional reasons. */
    public int suspendBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons)
            throws SQLException {
        return failer.suspendBatch(conn, nodeId, taskIds, claims, reasons).count();
    }

    /** {@link #suspendBatch} returning which tasks were parked and which were cancelled instead. */
    TaskFailer.Moved suspendBatchDetailed(
        Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons
    ) throws SQLException {
        return failer.suspendBatch(conn, nodeId, taskIds, claims, reasons);
    }

    // --- Housekeeping ---

    public HousekeepResult promoteAndExpire(Connection conn, int limit) throws SQLException {
        return housekeepingStore.promoteAndExpire(conn, limit);
    }

    public int purgeExpiredOutcomes(Connection conn, int limit) throws SQLException {
        return housekeepingStore.purgeExpiredOutcomes(conn, limit, _ -> List.of());
    }

    public int purgeExpiredOutcomes(
        Connection conn,
        int limit,
        java.util.function.Function<String, List<io.github.khopland.varde.RetentionPurgeCallback>> callbacksForTopic
    ) throws SQLException {
        return housekeepingStore.purgeExpiredOutcomes(conn, limit, callbacksForTopic);
    }

    public int purgeExpiredDeadLetters(Connection conn, int limit) throws SQLException {
        return housekeepingStore.purgeExpiredDeadLetters(conn, limit, _ -> List.of());
    }

    public int purgeExpiredDeadLetters(
        Connection conn,
        int limit,
        java.util.function.Function<String, List<io.github.khopland.varde.RetentionPurgeCallback>> callbacksForTopic
    ) throws SQLException {
        return housekeepingStore.purgeExpiredDeadLetters(conn, limit, callbacksForTopic);
    }

    public TopicEffect autoReviveDeadLetters(Connection conn, int limit) throws SQLException {
        return housekeepingStore.autoReviveDeadLetters(conn, limit);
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

    // --- Time & Admin ---

    public Instant dbNow(Connection conn) throws SQLException {
        return clock.txNow(conn);
    }

    VardeAdmin.TopicStats topicStats(Connection conn, int topicId) throws SQLException {
        return adminQueries.topicStats(conn, topicId);
    }

    Optional<NextScheduled> nextScheduledRun(Connection conn, int topicId) throws SQLException {
        return adminQueries.nextScheduledRun(conn, topicId);
    }

    List<VardeAdmin.TopicQueueSnapshot> queueSnapshots(Connection conn) throws SQLException {
        return adminQueries.queueSnapshots(conn);
    }

    List<VardeAdmin.DeadLetterTask> deadLetters(Connection conn, int topicId, String topicName, int limit)
            throws SQLException {
        return adminQueries.deadLetters(conn, topicId, topicName, limit);
    }

    List<VardeAdmin.DeadLetterTask> deadLetters(
        Connection conn, int topicId, String topicName, long afterTaskId, int limit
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
        int topicId,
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

    public TopicEffect discardDeadLetters(
        Connection conn, AdminTarget target, @Nullable String reason, @Nullable String discardedBy
    ) throws SQLException {
        return adminStore.discardDeadLetters(conn, target, reason, discardedBy);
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

    Optional<Short> topicOrdering(Connection conn, int topicId) throws SQLException {
        return adminQueries.topicOrdering(conn, topicId);
    }

    public boolean pauseTopic(Connection conn, int topicId) throws SQLException {
        return adminStore.pauseTopic(conn, topicId);
    }

    public boolean pauseTopic(Connection conn, int topicId, @Nullable String reason, @Nullable String pausedBy)
            throws SQLException {
        return adminStore.pauseTopic(conn, topicId, reason, pausedBy);
    }

    public boolean resumeTopic(Connection conn, int topicId) throws SQLException {
        return adminStore.resumeTopic(conn, topicId);
    }

    public TopicEffect suspendTasks(Connection conn, AdminTarget target, @Nullable String reason) throws SQLException {
        return adminStore.suspendTasks(conn, target, reason);
    }

    public TopicEffect resumeSuspended(Connection conn, AdminTarget target) throws SQLException {
        return adminStore.resumeSuspended(conn, target);
    }

    Optional<AdminStore.DroppedTopic> dropTopic(Connection conn, String name) throws SQLException {
        return adminStore.dropTopic(conn, name);
    }

    int purgeDroppedTopicOutcomes(Connection conn, int topicId, int limit) throws SQLException {
        return adminStore.purgeDroppedTopicOutcomes(conn, topicId, limit);
    }

    int purgeDroppedTopicAttemptErrors(Connection conn, int topicId, int limit) throws SQLException {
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

    List<VardeAdmin.ActiveTaskInfo> activeTasks(Connection conn, int topicId, String topicName, int limit)
            throws SQLException {
        return adminQueries.activeTasks(conn, topicId, topicName, limit);
    }

    List<VardeAdmin.QueuedTask> queuedTasks(
        Connection conn,
        int topicId,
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

    public int cancelPending(Connection conn, int topicId, String identifier) throws SQLException {
        return adminStore.cancelPending(conn, topicId, identifier);
    }

    public Optional<NewTask> replayOutcome(Connection conn, long taskId, Instant completedAt) throws SQLException {
        return adminStore.replayOutcome(conn, taskId, completedAt);
    }

    List<VardeAdmin.CompletedTask> recentOutcomes(Connection conn, int topicId, String topicName, int limit)
            throws SQLException {
        return adminQueries.recentOutcomes(conn, topicId, topicName, limit);
    }

    List<VardeAdmin.CompletedTask> outcomes(
        Connection conn,
        int topicId,
        String topicName,
        Instant from,
        Instant to,
        VardeAdmin.@Nullable Outcome outcome,
        VardeAdmin.@Nullable OutcomeCursor before,
        int limit
    ) throws SQLException {
        return adminQueries.outcomes(conn, topicId, topicName, from, to, outcome, before, limit);
    }

    List<VardeAdmin.OutcomeCounts> outcomeCounts(Connection conn, @Nullable Integer topicId, Instant from, Instant to)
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

    List<VardeAdmin.TaskSummary> query(
        Connection conn, AdminTarget target, AdminTarget.Kind kind, boolean descending
    ) throws SQLException {
        return adminQueries.query(conn, target, kind, descending);
    }

    Optional<Long> resolveTaskId(Connection conn, Instant timestamp, boolean preceding) throws SQLException {
        return adminQueries.resolveTaskId(conn, timestamp, preceding);
    }

    List<VardeAdmin.TaskSummary> lineage(Connection conn, long taskId, int limit) throws SQLException {
        return adminQueries.lineage(conn, taskId, limit);
    }

    VardeAdmin.RateLimitOverride setRateLimit(
        Connection conn, String topic, int permits, Duration per, int burst
    ) throws SQLException {
        return adminStore.setRateLimit(conn, topic, permits, per, burst);
    }

    VardeAdmin.RateLimitOverride setRateLimit(
        Connection conn,
        String topic,
        int permits,
        Duration per,
        int burst,
        @Nullable String updatedBy,
        @Nullable Long expectedRevision
    ) throws SQLException {
        return adminStore.setRateLimit(conn, topic, permits, per, burst, updatedBy, expectedRevision);
    }

    boolean clearRateLimit(Connection conn, String topic) throws SQLException {
        return adminStore.clearRateLimit(conn, topic);
    }

    boolean clearRateLimit(Connection conn, String topic, @Nullable Long expectedRevision) throws SQLException {
        return adminStore.clearRateLimit(conn, topic, expectedRevision);
    }

    List<VardeAdmin.RateLimitOverride> rateLimits(Connection conn) throws SQLException {
        return adminQueries.rateLimits(conn);
    }

    Optional<VardeAdmin.RateLimitOverride> rateLimit(Connection conn, String topic) throws SQLException {
        return adminQueries.rateLimit(conn, topic);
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
            rootId
        );
    }

    /** Reads a {@code bigint[]} column as a set; empty when the column is null. */
    static Set<Long> readIdSet(ResultSet rs, int column) throws SQLException {
        Set<Long> ids = new HashSet<>();
        for (Long id : TaskClaimer.readLongArray(rs, column)) {
            ids.add(id);
        }
        return ids;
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
        @Nullable String headersJson,
        @Nullable String systemMetaJson,
        Insertion insertion,
        short priority,
        @Nullable String dedupKey,
        @Nullable Instant runAt,
        @Nullable Instant expiresAt,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Long delayMicros,
        @Nullable Long ttlMicros,
        boolean suspended,
        @Nullable String suspendReason
    ) {
        public EncodedPush {
            java.util.Objects.requireNonNull(insertion, "insertion");
        }

        public EncodedPush(
            String identifier,
            String contentType,
            byte @Nullable [] payload,
            @Nullable String headersJson,
            @Nullable String systemMetaJson,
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
            this(identifier, contentType, payload, headersJson, systemMetaJson,
                insertion, priority, dedupKey, runAt, expiresAt, parentId, rootId, delayMicros, ttlMicros, false, null);
        }

        public EncodedPush(
            String identifier,
            String contentType,
            byte @Nullable [] payload,
            @Nullable String headersJson,
            @Nullable String systemMetaJson,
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
                priority, dedupKey, runAt, expiresAt, parentId, rootId, null, null, false, null);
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
        @Nullable Long rootId
    ) {
        /** This row without its encoded payload, for holding on to after the payload has been decoded. */
        ClaimedRow withoutPayload() {
            return payload == null ? this : new ClaimedRow(
                taskId, createdAt, identifier, claimToken, failures, contentType, null,
                headers, systemMeta, parentId, rootId);
        }
    }

    @SuppressWarnings("ArrayRecordComponent")
    public record TickResult(
        boolean alive,
        Instant serverNow,
        Set<Long> cancelRequestedIds,
        long[] activeTaskIds,
        int[] activeClaims
    ) {}

    /**
     * Outcome of one housekeeping pass. {@code requeued} counts the tasks of dead nodes returned to the queue;
     * {@code reclaimed} counts every task taken off a dead node, including the ones dead-lettered as a
     * suspected crash loop or cancelled, so a full batch of those also asks for another pass.
     */
    public record HousekeepResult(
        int promoted,
        int expiredTtl,
        int requeued,
        int reclaimed,
        @Nullable Instant nextWakeAt,
        Instant serverNow,
        Set<Integer> topicIds
    ) {}

    public record TopicEffect(int affected, Set<Integer> topicIds) {}

    public record NewTask(long taskId, int topicId) {}

    /** One replayed task: the original task id, the new task id, and its topic. */
    public record Replayed(long originalTaskId, long newTaskId, int topicId) {}

    /**
     * What became of one failed task: dead-lettered, cancelled (a cancel request was pending, so it is not
     * retried), or queued to run again at {@code nextRun}.
     */
    public record FailOutcome(long taskId, boolean dead, boolean cancelled, @Nullable Instant nextRun) {}

    record NextScheduled(Instant nextRunAt, Instant dbNow) {}
}

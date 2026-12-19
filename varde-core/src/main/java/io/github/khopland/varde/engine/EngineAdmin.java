package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.sql.DataSource;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeObserver;

import org.jspecify.annotations.Nullable;

// -----------------------------------------------------------------------
// Admin implementation
// -----------------------------------------------------------------------
final class EngineAdmin implements VardeAdmin {

    private final VardeEngine engine;
    private final DataSource dataSource;

    EngineAdmin(VardeEngine engine) {
        this(engine, engine.dataSource);
    }

    private EngineAdmin(VardeEngine engine, DataSource dataSource) {
        this.engine = engine;
        this.dataSource = dataSource;
    }

    @Override
    public VardeAdmin withQueryTimeout(Duration timeout) {
        return new EngineAdmin(engine, QueryTimeouts.wrap(engine.dataSource, timeout));
    }

    @Override
    public TopicStats stats(String topic) {
        return engine.tx.inAutoCommit(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return new TopicStats(0, 0, 0, 0);
            }
            return engine.protocol.topicStats(conn, tid);
        });
    }

    @Override
    public List<DeadLetterTask> deadLetters(String topic, int limit) {
        return engine.tx.inAutoCommit(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.deadLetters(conn, tid, topic, limit);
        });
    }

    @Override
    public List<DeadLetterTask> deadLetters(String topic, long afterTaskId, int limit) {
        Objects.requireNonNull(topic, "topic");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return engine.tx.inAutoCommit(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.deadLetters(conn, tid, topic, afterTaskId, limit);
        });
    }

    /** Runs a bulk mutation on the selector's topic (validated first); an unknown topic affects nothing. */
    PostgresProtocol.TopicEffect bulk(
        Selector selector, AdminTarget.Kind kind, TargetWork work
    ) {
        return bulk(selector, kind, false, work);
    }

    PostgresProtocol.TopicEffect bulk(
        Selector selector, AdminTarget.Kind kind, boolean allowSuspendReason, TargetWork work
    ) {
        Objects.requireNonNull(selector, "selector");
        AdminTarget.validate(selector, kind, allowSuspendReason);
        return engine.tx.inTransaction(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, selector.topic());
            if (tid == null) {
                return new PostgresProtocol.TopicEffect(0, Set.of());
            }
            return work.apply(conn, AdminTarget.selector(tid, selector));
        });
    }

    /** Runs an explicit-id mutation scoped to {@code topic}; an unknown topic or ids from other topics affect nothing. */
    PostgresProtocol.TopicEffect byTopicIds(String topic, long[] taskIds, TargetWork work) {
        Objects.requireNonNull(topic, "topic");
        if (topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        Objects.requireNonNull(taskIds, "taskIds");
        if (taskIds.length == 0) {
            return new PostgresProtocol.TopicEffect(0, Set.of());
        }
        return engine.tx.inTransaction(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return new PostgresProtocol.TopicEffect(0, Set.of());
            }
            return work.apply(conn, AdminTarget.idsForTopic(tid, taskIds));
        });
    }

    @Override
    public int reviveDeadLetters(String topic, long... taskIds) {
        PostgresProtocol.TopicEffect revived = byTopicIds(topic, taskIds, engine.protocol::reviveDeadLetters);
        engine.announceTopics(revived.topicIds());
        return revived.affected();
    }

    @Override
    public int reviveDeadLetters(Selector selector) {
        PostgresProtocol.TopicEffect revived = bulk(selector, AdminTarget.Kind.DEAD_LETTER, engine.protocol::reviveDeadLetters);
        engine.announceTopics(revived.topicIds());
        return revived.affected();
    }

    @Override
    public int discardDeadLetters(String topic, long... taskIds) {
        return discardDeadLetters(topic, null, null, taskIds);
    }

    @Override
    public int discardDeadLetters(
        String topic, @Nullable String reason, @Nullable String discardedBy, long... taskIds
    ) {
        PostgresProtocol.TopicEffect discarded = byTopicIds(topic, taskIds,
            (conn, target) -> engine.protocol.discardDeadLetters(conn, target, reason, discardedBy));
        engine.announceTopics(discarded.topicIds());
        return discarded.affected();
    }

    @Override
    public int discardDeadLetters(Selector selector) {
        return discardDeadLetters(selector, null, null);
    }

    @Override
    public int discardDeadLetters(Selector selector, @Nullable String reason, @Nullable String discardedBy) {
        PostgresProtocol.TopicEffect discarded = bulk(selector, AdminTarget.Kind.DEAD_LETTER,
            (conn, target) -> engine.protocol.discardDeadLetters(conn, target, reason, discardedBy));
        engine.announceTopics(discarded.topicIds());
        return discarded.affected();
    }

    @Override
    public int runNow(String topic, long... taskIds) {
        PostgresProtocol.TopicEffect promoted = byTopicIds(topic, taskIds, engine.protocol::runNow);
        engine.announceTopics(promoted.topicIds());
        return promoted.affected();
    }

    @Override
    public int runNow(Selector selector) {
        PostgresProtocol.TopicEffect promoted = bulk(selector, AdminTarget.Kind.QUEUE, engine.protocol::runNow);
        engine.announceTopics(promoted.topicIds());
        return promoted.affected();
    }

    @Override
    public int cancel(String topic, long... taskIds) {
        PostgresProtocol.TopicEffect cancelled = byTopicIds(topic, taskIds, engine.protocol::cancelTasks);
        engine.announceTopics(cancelled.topicIds());
        return cancelled.affected();
    }

    @Override
    public int cancel(Selector selector) {
        PostgresProtocol.TopicEffect cancelled = bulk(selector, AdminTarget.Kind.QUEUE, engine.protocol::cancelTasks);
        engine.announceTopics(cancelled.topicIds());
        return cancelled.affected();
    }

    @Override
    public int suspend(@Nullable String reason, long... taskIds) {
        if (taskIds.length == 0) {
            return 0;
        }
        PostgresProtocol.TopicEffect suspended = engine.tx.inTransaction(dataSource,
            conn -> engine.protocol.suspendTasks(conn, AdminTarget.ids(taskIds), reason));
        engine.announceTopics(suspended.topicIds());
        return suspended.affected();
    }

    @Override
    public int suspend(String topic, @Nullable String reason, long... taskIds) {
        PostgresProtocol.TopicEffect suspended = byTopicIds(topic, taskIds,
            (conn, target) -> engine.protocol.suspendTasks(conn, target, reason));
        engine.announceTopics(suspended.topicIds());
        return suspended.affected();
    }

    @Override
    public int suspend(Selector selector, @Nullable String reason) {
        PostgresProtocol.TopicEffect suspended = bulk(selector, AdminTarget.Kind.QUEUE,
            (conn, target) -> engine.protocol.suspendTasks(conn, target, reason));
        engine.announceTopics(suspended.topicIds());
        return suspended.affected();
    }

    @Override
    public int resumeSuspended(long... taskIds) {
        if (taskIds.length == 0) {
            return 0;
        }
        PostgresProtocol.TopicEffect resumed = engine.tx.inTransaction(dataSource,
            conn -> engine.protocol.resumeSuspended(conn, AdminTarget.ids(taskIds)));
        engine.announceTopics(resumed.topicIds());
        return resumed.affected();
    }

    @Override
    public int resumeSuspended(String topic, long... taskIds) {
        PostgresProtocol.TopicEffect resumed = byTopicIds(topic, taskIds, engine.protocol::resumeSuspended);
        engine.announceTopics(resumed.topicIds());
        return resumed.affected();
    }

    @Override
    public int resumeSuspended(Selector selector) {
        PostgresProtocol.TopicEffect resumed =
            bulk(selector, AdminTarget.Kind.QUEUE, true, engine.protocol::resumeSuspended);
        engine.announceTopics(resumed.topicIds());
        return resumed.affected();
    }

    @Override
    public List<Long> pushRaw(String topic, List<ManualTask> tasks) {
        Objects.requireNonNull(topic, "topic");
        if (topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        Objects.requireNonNull(tasks, "tasks");
        if (tasks.isEmpty()) {
            return List.of();
        }
        VardeObserver.PushScope pushScope = engine.safeOpenPushScope(topic);
        try {
            String systemMetaJson = HeadersJson.encode(pushScope.systemMeta());
            List<PostgresProtocol.EncodedPush> encoded = new ArrayList<>(tasks.size());
            boolean hasReady = false;
            Housekeeper.NextDue nextDue = null;
            for (ManualTask task : tasks) {
                Objects.requireNonNull(task, "task");
                EngineSupport.validateNoNul(task.identifier(), "identifier");
                byte[] payload = task.payload();
                if (engine.maxPayloadBytes > 0 && payload != null && payload.length > engine.maxPayloadBytes) {
                    throw new IllegalArgumentException(
                        "Encoded payload for topic '" + topic + "' is " + payload.length
                            + " bytes, exceeding maxPayloadBytes=" + engine.maxPayloadBytes);
                }
                boolean suspended = task.suspended();
                if (suspended && task.insertion() == Insertion.COALESCE) {
                    throw new IllegalArgumentException(
                        "A suspended task cannot be pushed with COALESCE (identifier '" + task.identifier() + "')");
                }
                if (!suspended) {
                    if (task.runAt() == null) {
                        hasReady = true;
                    } else {
                        nextDue = Housekeeper.NextDue.earliest(nextDue, Housekeeper.NextDue.at(task.runAt()));
                    }
                }
                encoded.add(new PostgresProtocol.EncodedPush(
                    task.identifier(),
                    task.contentType(),
                    payload,
                    HeadersJson.encode(task.headers()),
                    systemMetaJson,
                    task.insertion(),
                    (short) 0,
                    null,
                    task.runAt(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    suspended,
                    suspended && task.suspendReason() != null ? EngineSupport.formatReason(task.suspendReason()) : null
                ));
            }
            PushPath.EncodedPushResult pushed = engine.tx.inTransaction(dataSource,
                conn -> engine.pushes.pushEncoded(conn, topic, encoded, true));
            engine.topicIds.putIfAbsent(topic, pushed.topicId());
            if (hasReady) {
                engine.announceTopic(pushed.topicId());
            }
            if (nextDue != null) {
                engine.wakeHousekeeperFor(nextDue);
            }
            return pushed.results().stream().map(PushResult::taskId).toList();
        } catch (Throwable t) {
            engine.safeScopeError(pushScope, t);
            throw t;
        } finally {
            engine.safeCloseScope(pushScope);
        }
    }

    @Override
    public int reschedule(Instant runAt, long... taskIds) {
        Objects.requireNonNull(runAt, "runAt");
        if (taskIds.length == 0) {
            return 0;
        }
        return afterReschedule(engine.tx.inTransaction(dataSource,
            conn -> engine.protocol.reschedule(conn, AdminTarget.ids(taskIds), runAt)));
    }

    @Override
    public int reschedule(Selector selector, Instant runAt) {
        Objects.requireNonNull(runAt, "runAt");
        return afterReschedule(bulk(selector, AdminTarget.Kind.QUEUE,
            (conn, target) -> engine.protocol.reschedule(conn, target, runAt)));
    }

    int afterReschedule(PostgresProtocol.TopicEffect moved) {
        if (moved.affected() > 0) {
            // Tasks moved to now (or earlier) are ready: wake workers everywhere. Tasks moved to a time before
            // the housekeeper's next planned wake-up need it to recompute next_wake_at.
            engine.announceTopics(moved.topicIds());
            engine.wakeHousekeeper();
        }
        return moved.affected();
    }

    @Override
    public int reprioritize(int priority, long... taskIds) {
        short p = checkPriority(priority);
        if (taskIds.length == 0) {
            return 0;
        }
        return engine.tx.inTransaction(dataSource, conn -> engine.protocol.reprioritize(conn, AdminTarget.ids(taskIds), p))
            .affected();
    }

    @Override
    public int reprioritize(Selector selector, int priority) {
        short p = checkPriority(priority);
        Objects.requireNonNull(selector, "selector");
        AdminTarget.validate(selector, AdminTarget.Kind.QUEUE);
        Optional<Integer> changed = engine.tx.inTransaction(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, selector.topic());
            if (tid == null) {
                return Optional.of(0);
            }
            if (engine.protocol.topicOrdering(conn, tid).orElse((short) 0) == 1) {
                return Optional.<Integer>empty();
            }
            return Optional.of(engine.protocol.reprioritize(conn, AdminTarget.selector(tid, selector), p).affected());
        });
        return changed.orElseThrow(() -> new IllegalArgumentException(
            "reprioritize is not supported on SINGULAR topic '" + selector.topic()
                + "': per-key order is (priority, task id) and must not change once pushed"));
    }

    static short checkPriority(int priority) {
        if (priority < Short.MIN_VALUE || priority > Short.MAX_VALUE) {
            throw new IllegalArgumentException("priority out of smallint range: " + priority);
        }
        return (short) priority;
    }

    @Override
    public ReplayResult replay(Selector selector) {
        Objects.requireNonNull(selector, "selector");
        AdminTarget.validate(selector, AdminTarget.Kind.OUTCOME);
        List<PostgresProtocol.Replayed> replayed = engine.tx.inTransaction(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, selector.topic());
            if (tid == null) {
                return List.<PostgresProtocol.Replayed>of();
            }
            return engine.protocol.replayOutcomes(conn, AdminTarget.selector(tid, selector));
        });
        if (replayed.isEmpty()) {
            return new ReplayResult(0, selector.afterTaskId());
        }
        engine.announceTopic(replayed.getFirst().topicId());
        long lastTaskId = replayed.getLast().originalTaskId();
        return new ReplayResult(replayed.size(), lastTaskId);
    }

    @Override
    public int reviveDeadLetters(long... taskIds) {
        if (taskIds.length == 0) {
            return 0;
        }
        PostgresProtocol.TopicEffect revived = engine.tx.inTransaction(dataSource, conn -> engine.protocol.reviveDeadLetters(conn, taskIds));
        engine.announceTopics(revived.topicIds());
        return revived.affected();
    }

    @Override
    public <T> Optional<Long> reviveWithPayload(Class<? extends TopicSpec<T>> topic, long taskId, @Nullable T newPayload) {
        SpecResolver.TopicDescriptor<T> desc = SpecResolver.resolveTopic(topic);
        PayloadCodec<T> codec = engine.pushes.resolveCodec(desc.payloadType());
        byte[] encoded = newPayload != null ? codec.encode(newPayload) : null;
        if (engine.maxPayloadBytes > 0 && encoded != null && encoded.length > engine.maxPayloadBytes) {
            throw new IllegalArgumentException(
                "Encoded payload for topic '" + desc.name() + "' is " + encoded.length
                    + " bytes, exceeding maxPayloadBytes=" + engine.maxPayloadBytes);
        }
        if (encoded != null) {
            // Round-trip decode check before mutating Postgres
            codec.decode(encoded);
        }
        Optional<PostgresProtocol.NewTask> revived = engine.tx.inTransaction(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, desc.name());
            if (tid == null) {
                return Optional.empty();
            }
            return engine.protocol.reviveDeadLetterWithPayload(conn, tid, taskId, codec.contentType(), encoded)
                .map(newId -> new PostgresProtocol.NewTask(newId, tid));
        });
        revived.ifPresent(r -> engine.announceTopic(r.topicId()));
        return revived.map(PostgresProtocol.NewTask::taskId);
    }

    @Override
    public int discardDeadLetters(long... taskIds) {
        return discardDeadLetters(null, null, taskIds);
    }

    @Override
    public int discardDeadLetters(@Nullable String reason, @Nullable String discardedBy, long... taskIds) {
        if (taskIds.length == 0) {
            return 0;
        }
        PostgresProtocol.TopicEffect discarded = engine.tx.inTransaction(dataSource,
            conn -> engine.protocol.discardDeadLetters(conn, AdminTarget.ids(taskIds), reason, discardedBy));
        // A discarded dead letter can unblock queued SINGULAR tasks under LaneBlocking
        engine.announceTopics(discarded.topicIds());
        return discarded.affected();
    }

    @Override
    public int runNow(long... taskIds) {
        if (taskIds.length == 0) {
            return 0;
        }
        PostgresProtocol.TopicEffect promoted = engine.tx.inTransaction(dataSource, conn -> engine.protocol.runNow(conn, taskIds));
        engine.announceTopics(promoted.topicIds());
        return promoted.affected();
    }

    @Override
    public int cancel(long... taskIds) {
        if (taskIds.length == 0) {
            return 0;
        }
        PostgresProtocol.TopicEffect cancelled = engine.tx.inTransaction(dataSource, conn -> engine.protocol.cancelTasks(conn, taskIds));
        // A cancelled queued task can free its SINGULAR key for the next task on any node
        engine.announceTopics(cancelled.topicIds());
        return cancelled.affected();
    }

    @Override
    public boolean pause(String topic) {
        return pause(topic, null, null);
    }

    @Override
    public boolean pause(String topic, @Nullable String reason, @Nullable String pausedBy) {
        Objects.requireNonNull(topic, "topic");
        return engine.tx.inTransaction(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            return tid != null && engine.protocol.pauseTopic(conn, tid, reason, pausedBy);
        });
    }

    @Override
    public boolean resume(String topic) {
        Objects.requireNonNull(topic, "topic");
        Optional<Integer> resumed = engine.tx.inTransaction(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            return tid != null && engine.protocol.resumeTopic(conn, tid) ? Optional.of(tid) : Optional.<Integer>empty();
        });
        resumed.ifPresent(engine::announceTopic);
        return resumed.isPresent();
    }

    @Override
    public Optional<DeletedTopic> deleteTopic(String topic) {
        Objects.requireNonNull(topic, "topic");
        if (engine.registrations.containsKey(topic)) {
            throw new TopicInUseException("Topic '" + topic + "' is registered on this node;"
                + " remove it from every node's configuration before deleting it");
        }
        Optional<AdminStore.DroppedTopic> maybeDropped =
            engine.tx.inTransaction(dataSource, conn -> engine.protocol.dropTopic(conn, topic));
        if (maybeDropped.isEmpty()) {
            return Optional.empty();
        }
        AdminStore.DroppedTopic dropped = maybeDropped.get();
        // Forget the cached id so a later push to this name creates a fresh topic row
        engine.topicIds.remove(topic, dropped.topicId());
        long outcomes = 0;
        int batch;
        do {
            batch = engine.tx.inAutoCommit(dataSource,
                conn -> engine.protocol.purgeDroppedTopicAttemptErrors(conn, dropped.topicId(), VardeEngine.PURGE_BATCH));
        } while (batch == VardeEngine.PURGE_BATCH);
        do {
            batch = engine.tx.inTransaction(dataSource,
                conn -> engine.protocol.purgeDroppedTopicOutcomes(conn, dropped.topicId(), VardeEngine.PURGE_BATCH));
            outcomes += batch;
        } while (batch == VardeEngine.PURGE_BATCH);
        return Optional.of(new DeletedTopic(topic, dropped.deadLetters(), outcomes));
    }

    @Override
    public Optional<Long> replay(long taskId, Instant completedAt) {
        Objects.requireNonNull(completedAt, "completedAt");
        Optional<PostgresProtocol.NewTask> replayed =
            engine.tx.inTransaction(dataSource, conn -> engine.protocol.replayOutcome(conn, taskId, completedAt));
        replayed.ifPresent(r -> engine.announceTopic(r.topicId()));
        return replayed.map(PostgresProtocol.NewTask::taskId);
    }

    @Override
    public List<CompletedTask> recentOutcomes(String topic, int limit) {
        Objects.requireNonNull(topic, "topic");
        return engine.tx.inAutoCommit(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.recentOutcomes(conn, tid, topic, limit);
        });
    }

    @Override
    public List<CompletedTask> outcomes(
        String topic,
        Instant from,
        Instant to,
        @Nullable Outcome outcome,
        @Nullable OutcomeCursor before,
        int limit
    ) {
        Objects.requireNonNull(topic, "topic");
        checkWindow(from, to);
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return engine.tx.inAutoCommit(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.outcomes(conn, tid, topic, from, to, outcome, before, limit);
        });
    }

    @Override
    public OutcomeCounts outcomeCounts(String topic, Instant from, Instant to) {
        Objects.requireNonNull(topic, "topic");
        checkWindow(from, to);
        List<OutcomeCounts> counts = engine.tx.inAutoCommit(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.outcomeCounts(conn, tid, from, to);
        });
        return counts.isEmpty() ? new OutcomeCounts(topic, from, to, Map.of()) : counts.getFirst();
    }

    @Override
    public List<OutcomeCounts> outcomeCounts(Instant from, Instant to) {
        checkWindow(from, to);
        return engine.tx.inAutoCommit(dataSource, conn -> engine.protocol.outcomeCounts(conn, null, from, to));
    }

    static void checkWindow(Instant from, Instant to) {
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
        if (from.isAfter(to)) {
            throw new IllegalArgumentException("from must not be after to");
        }
    }

    @Override
    public Optional<TaskSummary> find(long taskId) {
        return engine.tx.inAutoCommit(dataSource, conn -> engine.protocol.findTask(conn, taskId));
    }

    @Override
    public List<AttemptError> attemptErrors(long taskId) {
        return engine.tx.inAutoCommit(dataSource, conn -> engine.protocol.attemptErrors(conn, taskId));
    }

    @Override
    public List<TaskSummary> searchByIdentifier(String identifier, int limit) {
        Objects.requireNonNull(identifier, "identifier");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return engine.tx.inAutoCommit(dataSource, conn -> engine.protocol.searchByIdentifier(conn, identifier, limit));
    }

    @Override
    public List<TopicInfo> topics() {
        return engine.tx.inAutoCommit(dataSource, conn -> engine.protocol.listTopics(conn, engine.enabledWorkerTopics));
    }

    @Override
    public List<NodeInfo> nodes() {
        return engine.tx.inAutoCommit(dataSource, engine.protocol::listNodes);
    }

    @Override
    public List<ActiveTaskInfo> activeTasks(String topic, int limit) {
        Objects.requireNonNull(topic, "topic");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return engine.tx.inAutoCommit(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.activeTasks(conn, tid, topic, limit);
        });
    }

    @Override
    public List<QueuedTask> queuedTasks(String topic, @Nullable QueueState state, long afterTaskId, int limit) {
        Objects.requireNonNull(topic, "topic");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return engine.tx.inAutoCommit(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.queuedTasks(conn, tid, topic, state, afterTaskId, limit);
        });
    }

    @Override
    public List<TopicQueueSnapshot> queueSnapshots() {
        return engine.tx.inAutoCommit(dataSource, engine.protocol::queueSnapshots);
    }

    @Override
    public List<IndexStats> indexStats() {
        return engine.tx.inAutoCommit(dataSource, IndexMaintenance::indexStats).stream()
            .map(i -> new IndexStats(i.name(), i.sizeBytes(), i.estimatedBloat(), i.valid()))
            .toList();
    }

    @Override
    public long count(SelectorScope scope, Selector selector) {
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(selector, "selector");
        AdminTarget.Kind kind = toKind(scope);
        AdminTarget.validate(selector, kind);
        return engine.tx.inTransaction(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, selector.topic());
            if (tid == null) {
                return 0L;
            }
            return engine.protocol.count(conn, AdminTarget.selector(tid, selector), kind);
        });
    }

    @Override
    public List<TaskSummary> preview(SelectorScope scope, Selector selector) {
        return query(scope, selector, false);
    }

    @Override
    public List<TaskSummary> query(SelectorScope scope, Selector selector, boolean descending) {
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(selector, "selector");
        AdminTarget.Kind kind = toKind(scope);
        AdminTarget.validate(selector, kind);
        return engine.tx.inTransaction(dataSource, conn -> {
            Integer tid = engine.protocol.findTopicId(conn, selector.topic());
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.query(conn, AdminTarget.selector(tid, selector), kind, descending);
        });
    }

    @Override
    public Optional<Long> resolveTaskId(Instant timestamp, boolean preceding) {
        Objects.requireNonNull(timestamp, "timestamp");
        return engine.tx.inAutoCommit(dataSource,
            conn -> engine.protocol.resolveTaskId(conn, timestamp, preceding));
    }

    @Override
    public List<TaskSummary> lineage(long taskId) {
        return lineage(taskId, 1_000);
    }

    @Override
    public List<TaskSummary> lineage(long taskId, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return engine.tx.inTransaction(dataSource, conn -> engine.protocol.lineage(conn, taskId, limit));
    }

    private static AdminTarget.Kind toKind(SelectorScope scope) {
        return switch (scope) {
            case QUEUE -> AdminTarget.Kind.QUEUE;
            case DEAD_LETTER -> AdminTarget.Kind.DEAD_LETTER;
            case OUTCOME -> AdminTarget.Kind.OUTCOME;
        };
    }

    @Override
    public RateLimitOverride setRateLimit(String topic, int permits, Duration per, int burst) {
        return setRateLimit(topic, permits, per, burst, null, null);
    }

    @Override
    public RateLimitOverride setRateLimit(
        String topic,
        int permits,
        Duration per,
        int burst,
        @Nullable String updatedBy,
        @Nullable Long expectedRevision
    ) {
        Objects.requireNonNull(topic, "topic");
        if (topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (permits < 1) {
            throw new IllegalArgumentException("permits must be >= 1");
        }
        Objects.requireNonNull(per, "per");
        if (per.toMillis() < 1) {
            throw new IllegalArgumentException("per must be >= 1ms");
        }
        if (burst < 1) {
            throw new IllegalArgumentException("burst must be >= 1");
        }
        if (expectedRevision != null && expectedRevision < 0) {
            throw new IllegalArgumentException("expectedRevision must be >= 0");
        }
        RateLimitOverride saved = engine.tx.inTransaction(dataSource,
            conn -> engine.protocol.setRateLimit(conn, topic, permits, per, burst, updatedBy, expectedRevision));
        announceRateLimitChange(topic);
        return saved;
    }

    @Override
    public boolean clearRateLimit(String topic) {
        return clearRateLimit(topic, null);
    }

    @Override
    public boolean clearRateLimit(String topic, @Nullable Long expectedRevision) {
        Objects.requireNonNull(topic, "topic");
        if (expectedRevision != null && expectedRevision < 0) {
            throw new IllegalArgumentException("expectedRevision must be >= 0");
        }
        boolean cleared = engine.tx.inTransaction(dataSource,
            conn -> engine.protocol.clearRateLimit(conn, topic, expectedRevision));
        if (cleared) {
            announceRateLimitChange(topic);
        }
        return cleared;
    }

    /**
     * Wakes the topic's workers on every node, not just this one, including workers a rate-limit gate deferred until
     * its next token: they would otherwise sleep under the old rate. Woken, they claim again and the gate reloads the
     * overrides when they are due. An override may name a topic no engine registered yet, or a shared limit's name;
     * there is nothing to wake then.
     */
    private void announceRateLimitChange(String topic) {
        Integer known = engine.topicIds.get(topic);
        Optional<Integer> tid = known != null
            ? Optional.of(known)
            : engine.tx.inTransaction(dataSource, conn -> Optional.ofNullable(engine.protocol.findTopicId(conn, topic)));
        tid.ifPresent(engine::announceGateWake);
    }

    @Override
    public List<RateLimitOverride> rateLimits() {
        return engine.tx.inTransaction(dataSource, engine.protocol::rateLimits);
    }

    @Override
    public Optional<RateLimitOverride> rateLimit(String topic) {
        Objects.requireNonNull(topic, "topic");
        return engine.tx.inAutoCommit(dataSource, conn -> engine.protocol.rateLimit(conn, topic));
    }

    @FunctionalInterface
    interface TargetWork {
        PostgresProtocol.TopicEffect apply(Connection conn, AdminTarget target) throws SQLException;
    }
}

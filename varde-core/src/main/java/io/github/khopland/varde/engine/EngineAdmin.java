package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdminObserver;
import io.github.khopland.varde.VardeAdminObserver.Action;

import org.jspecify.annotations.Nullable;

// -----------------------------------------------------------------------
// Admin implementation
// -----------------------------------------------------------------------
final class EngineAdmin implements VardeAdmin {

    private final VardeEngine engine;
    private final @Nullable String actor;

    EngineAdmin(VardeEngine engine) {
        this(engine, null);
    }

    private EngineAdmin(VardeEngine engine, @Nullable String actor) {
        this.engine = engine;
        this.actor = actor;
    }

    @Override
    public VardeAdmin withActor(@Nullable String actor) {
        if (Objects.equals(this.actor, actor)) {
            return this;
        }
        return new EngineAdmin(engine, actor);
    }

    @Override
    public TopicStats stats(TopicRef<?> topic) {
        return stats(topic.name());
    }

    @Override
    public TopicStats stats(String topic) {
        return engine.tx.inAutoCommit(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return new TopicStats(0, 0, 0, 0);
            }
            return engine.protocol.topicStats(conn, tid);
        });
    }

    @Override
    public List<DeadLetterTask> deadLetters(TopicRef<?> topic, int limit) {
        return deadLetters(topic.name(), limit);
    }

    @Override
    public List<DeadLetterTask> deadLetters(String topic, int limit) {
        return engine.tx.inAutoCommit(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.deadLetters(conn, tid, topic, limit);
        });
    }

    @Override
    public List<DeadLetterTask> deadLetters(TopicRef<?> topic, long afterTaskId, int limit) {
        return deadLetters(Objects.requireNonNull(topic, "topic").name(), afterTaskId, limit);
    }

    @Override
    public List<DeadLetterTask> deadLetters(String topic, long afterTaskId, int limit) {
        Objects.requireNonNull(topic, "topic");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return engine.tx.inAutoCommit(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic);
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
        Objects.requireNonNull(selector, "selector");
        AdminTarget.validate(selector, kind);
        return engine.tx.inTransaction(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, selector.topic());
            if (tid == null) {
                return new PostgresProtocol.TopicEffect(0, Set.of());
            }
            return work.apply(conn, AdminTarget.selector(tid, selector));
        });
    }

    @Override
    public int reviveDeadLetters(Selector selector) {
        PostgresProtocol.TopicEffect revived = bulk(selector, AdminTarget.Kind.DEAD_LETTER, engine.protocol::reviveDeadLetters);
        engine.announceTopics(revived.topicIds());
        auditSelector(Action.REVIVE_DEAD_LETTERS, selector, revived.affected(), Map.of());
        return revived.affected();
    }

    @Override
    public int discardDeadLetters(Selector selector) {
        PostgresProtocol.TopicEffect discarded =
            bulk(selector, AdminTarget.Kind.DEAD_LETTER, engine.protocol::discardDeadLetters);
        engine.announceTopics(discarded.topicIds());
        auditSelector(Action.DISCARD_DEAD_LETTERS, selector, discarded.affected(), Map.of());
        return discarded.affected();
    }

    @Override
    public int runNow(Selector selector) {
        PostgresProtocol.TopicEffect promoted = bulk(selector, AdminTarget.Kind.QUEUE, engine.protocol::runNow);
        engine.announceTopics(promoted.topicIds());
        auditSelector(Action.RUN_NOW, selector, promoted.affected(), Map.of());
        return promoted.affected();
    }

    @Override
    public int cancel(Selector selector) {
        PostgresProtocol.TopicEffect cancelled = bulk(selector, AdminTarget.Kind.QUEUE, engine.protocol::cancelTasks);
        engine.announceTopics(cancelled.topicIds());
        auditSelector(Action.CANCEL, selector, cancelled.affected(), Map.of());
        return cancelled.affected();
    }

    @Override
    public int reschedule(Instant runAt, long... taskIds) {
        Objects.requireNonNull(runAt, "runAt");
        if (taskIds.length == 0) {
            return 0;
        }
        int affected = afterReschedule(engine.tx.inTransaction(engine.dataSource,
            conn -> engine.protocol.reschedule(conn, AdminTarget.ids(taskIds), runAt)));
        auditIds(Action.RESCHEDULE, taskIds, affected, Map.of("runAt", runAt.toString()));
        return affected;
    }

    @Override
    public int reschedule(Selector selector, Instant runAt) {
        Objects.requireNonNull(runAt, "runAt");
        int affected = afterReschedule(bulk(selector, AdminTarget.Kind.QUEUE,
            (conn, target) -> engine.protocol.reschedule(conn, target, runAt)));
        auditSelector(Action.RESCHEDULE, selector, affected, Map.of("runAt", runAt.toString()));
        return affected;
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
        int affected = engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.reprioritize(conn, AdminTarget.ids(taskIds), p))
            .affected();
        auditIds(Action.REPRIORITIZE, taskIds, affected, Map.of("priority", Short.toString(p)));
        return affected;
    }

    @Override
    public int reprioritize(Selector selector, int priority) {
        short p = checkPriority(priority);
        Objects.requireNonNull(selector, "selector");
        AdminTarget.validate(selector, AdminTarget.Kind.QUEUE);
        Optional<Integer> changed = engine.tx.inTransaction(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, selector.topic());
            if (tid == null) {
                return Optional.of(0);
            }
            if (engine.protocol.topicOrdering(conn, tid).orElse((short) 0) == 1) {
                return Optional.<Integer>empty();
            }
            return Optional.of(engine.protocol.reprioritize(conn, AdminTarget.selector(tid, selector), p).affected());
        });
        int affected = changed.orElseThrow(() -> new IllegalArgumentException(
            "reprioritize is not supported on SINGULAR topic '" + selector.topic()
                + "': per-key order is (priority, task id) and must not change once pushed"));
        auditSelector(Action.REPRIORITIZE, selector, affected, Map.of("priority", Short.toString(p)));
        return affected;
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
        List<PostgresProtocol.Replayed> replayed = engine.tx.inTransaction(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, selector.topic());
            if (tid == null) {
                return List.<PostgresProtocol.Replayed>of();
            }
            return engine.protocol.replayOutcomes(conn, AdminTarget.selector(tid, selector));
        });
        if (replayed.isEmpty()) {
            auditSelector(Action.REPLAY, selector, 0, Map.of());
            return new ReplayResult(0, selector.afterTaskId());
        }
        engine.announceTopic(replayed.getFirst().topicId());
        long lastTaskId = replayed.getLast().originalTaskId();
        auditSelector(Action.REPLAY, selector, replayed.size(), Map.of("lastTaskId", Long.toString(lastTaskId)));
        return new ReplayResult(replayed.size(), lastTaskId);
    }

    @Override
    public int reviveDeadLetters(long... taskIds) {
        if (taskIds.length == 0) {
            return 0;
        }
        PostgresProtocol.TopicEffect revived = engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.reviveDeadLetters(conn, taskIds));
        engine.announceTopics(revived.topicIds());
        auditIds(Action.REVIVE_DEAD_LETTERS, taskIds, revived.affected(), Map.of());
        return revived.affected();
    }

    @Override
    public <T> Optional<Long> reviveWithPayload(TopicRef<T> topic, long taskId, @Nullable T newPayload) {
        Objects.requireNonNull(topic, "topic");
        PayloadCodec<T> codec = engine.pushes.resolveCodec(topic.payloadType());
        byte[] encoded = newPayload != null ? codec.encode(newPayload) : null;
        if (engine.maxPayloadBytes > 0 && encoded != null && encoded.length > engine.maxPayloadBytes) {
            throw new IllegalArgumentException(
                "Encoded payload for topic '" + topic.name() + "' is " + encoded.length
                    + " bytes, exceeding maxPayloadBytes=" + engine.maxPayloadBytes);
        }
        if (encoded != null) {
            // Round-trip decode check before mutating Postgres
            codec.decode(encoded);
        }
        Optional<PostgresProtocol.NewTask> revived = engine.tx.inTransaction(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic.name());
            if (tid == null) {
                return Optional.empty();
            }
            return engine.protocol.reviveDeadLetterWithPayload(conn, tid, taskId, codec.contentType(), encoded)
                .map(newId -> new PostgresProtocol.NewTask(newId, tid));
        });
        revived.ifPresent(r -> engine.announceTopic(r.topicId()));
        audit(
            Action.REVIVE_WITH_PAYLOAD,
            topic.name(),
            null,
            List.of(taskId),
            revived.isPresent() ? 1 : 0,
            revived.map(r -> Map.of("newTaskId", Long.toString(r.taskId()))).orElse(Map.of())
        );
        return revived.map(PostgresProtocol.NewTask::taskId);
    }

    @Override
    public int discardDeadLetters(long... taskIds) {
        if (taskIds.length == 0) {
            return 0;
        }
        PostgresProtocol.TopicEffect discarded = engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.discardDeadLetters(conn, taskIds));
        // Discarding a dead letter may unblock a SINGULAR lane with blockLaneOnDeadLetter=true on any node
        engine.announceTopics(discarded.topicIds());
        auditIds(Action.DISCARD_DEAD_LETTERS, taskIds, discarded.affected(), Map.of());
        return discarded.affected();
    }

    @Override
    public int runNow(long... taskIds) {
        if (taskIds.length == 0) {
            return 0;
        }
        PostgresProtocol.TopicEffect promoted = engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.runNow(conn, taskIds));
        engine.announceTopics(promoted.topicIds());
        auditIds(Action.RUN_NOW, taskIds, promoted.affected(), Map.of());
        return promoted.affected();
    }

    @Override
    public int cancel(long... taskIds) {
        if (taskIds.length == 0) {
            return 0;
        }
        PostgresProtocol.TopicEffect cancelled = engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.cancelTasks(conn, taskIds));
        // A cancelled queued task can free its SINGULAR key for the next task on any node
        engine.announceTopics(cancelled.topicIds());
        auditIds(Action.CANCEL, taskIds, cancelled.affected(), Map.of());
        return cancelled.affected();
    }

    @Override
    public boolean pause(TopicRef<?> topic) {
        return pause(Objects.requireNonNull(topic, "topic").name());
    }

    @Override
    public boolean pause(String topic) {
        Objects.requireNonNull(topic, "topic");
        boolean paused = engine.tx.inTransaction(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic);
            return tid != null && engine.protocol.pauseTopic(conn, tid);
        });
        audit(Action.PAUSE, topic, null, List.of(), paused ? 1 : 0, Map.of());
        return paused;
    }

    @Override
    public boolean resume(TopicRef<?> topic) {
        return resume(Objects.requireNonNull(topic, "topic").name());
    }

    @Override
    public boolean resume(String topic) {
        Objects.requireNonNull(topic, "topic");
        Optional<Short> resumed = engine.tx.inTransaction(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic);
            return tid != null && engine.protocol.resumeTopic(conn, tid) ? Optional.of(tid) : Optional.<Short>empty();
        });
        resumed.ifPresent(engine::announceTopic);
        audit(Action.RESUME, topic, null, List.of(), resumed.isPresent() ? 1 : 0, Map.of());
        return resumed.isPresent();
    }

    @Override
    public Optional<DeletedTopic> deleteTopic(TopicRef<?> topic) {
        return deleteTopic(Objects.requireNonNull(topic, "topic").name());
    }

    @Override
    public Optional<DeletedTopic> deleteTopic(String topic) {
        Objects.requireNonNull(topic, "topic");
        for (Varde.TopicRegistration<?> reg : engine.registrations) {
            if (reg.ref().name().equals(topic)) {
                throw new TopicInUseException("Topic '" + topic + "' is registered on this node;"
                    + " remove it from every node's configuration before deleting it");
            }
        }
        Optional<AdminStore.DroppedTopic> maybeDropped =
            engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.dropTopic(conn, topic));
        if (maybeDropped.isEmpty()) {
            audit(Action.DELETE_TOPIC, topic, null, List.of(), 0, Map.of());
            return Optional.empty();
        }
        AdminStore.DroppedTopic dropped = maybeDropped.get();
        // Forget the cached id so a later push to this name creates a fresh topic row
        engine.topicIds.remove(topic, dropped.topicId());
        long outcomes = 0;
        int batch;
        do {
            batch = engine.tx.inAutoCommit(engine.dataSource,
                conn -> engine.protocol.purgeDroppedTopicAttemptErrors(conn, dropped.topicId(), VardeEngine.PURGE_BATCH));
        } while (batch == VardeEngine.PURGE_BATCH);
        do {
            batch = engine.tx.inTransaction(engine.dataSource,
                conn -> engine.protocol.purgeDroppedTopicOutcomes(conn, dropped.topicId(), VardeEngine.PURGE_BATCH));
            outcomes += batch;
        } while (batch == VardeEngine.PURGE_BATCH);
        audit(
            Action.DELETE_TOPIC,
            topic,
            null,
            List.of(),
            1L + dropped.deadLetters() + outcomes,
            Map.of(
                "deadLetters", Long.toString(dropped.deadLetters()),
                "outcomes", Long.toString(outcomes)
            )
        );
        return Optional.of(new DeletedTopic(topic, dropped.deadLetters(), outcomes));
    }

    @Override
    public Optional<Long> replay(long taskId, Instant completedAt) {
        Objects.requireNonNull(completedAt, "completedAt");
        Optional<PostgresProtocol.NewTask> replayed =
            engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.replayOutcome(conn, taskId, completedAt));
        replayed.ifPresent(r -> engine.announceTopic(r.topicId()));
        Map<String, String> details = replayed.isPresent()
            ? Map.of("completedAt", completedAt.toString(), "newTaskId", Long.toString(replayed.get().taskId()))
            : Map.of("completedAt", completedAt.toString());
        audit(Action.REPLAY, null, null, List.of(taskId), replayed.isPresent() ? 1 : 0, details);
        return replayed.map(PostgresProtocol.NewTask::taskId);
    }

    @Override
    public List<CompletedTask> recentOutcomes(TopicRef<?> topic, int limit) {
        return recentOutcomes(Objects.requireNonNull(topic, "topic").name(), limit);
    }

    @Override
    public List<CompletedTask> recentOutcomes(String topic, int limit) {
        Objects.requireNonNull(topic, "topic");
        return engine.tx.inAutoCommit(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.recentOutcomes(conn, tid, topic, limit);
        });
    }

    @Override
    public List<CompletedTask> outcomes(
        TopicRef<?> topic,
        Instant from,
        Instant to,
        @Nullable Outcome outcome,
        @Nullable OutcomeCursor before,
        int limit
    ) {
        return outcomes(Objects.requireNonNull(topic, "topic").name(), from, to, outcome, before, limit);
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
        return engine.tx.inAutoCommit(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.outcomes(conn, tid, topic, from, to, outcome, before, limit);
        });
    }

    @Override
    public OutcomeCounts outcomeCounts(TopicRef<?> topic, Instant from, Instant to) {
        return outcomeCounts(Objects.requireNonNull(topic, "topic").name(), from, to);
    }

    @Override
    public OutcomeCounts outcomeCounts(String topic, Instant from, Instant to) {
        Objects.requireNonNull(topic, "topic");
        checkWindow(from, to);
        List<OutcomeCounts> counts = engine.tx.inAutoCommit(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic);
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
        return engine.tx.inAutoCommit(engine.dataSource, conn -> engine.protocol.outcomeCounts(conn, null, from, to));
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
        return engine.tx.inAutoCommit(engine.dataSource, conn -> engine.protocol.findTask(conn, taskId));
    }

    @Override
    public Optional<BatchInfo> batch(long batchId) {
        return engine.tx.inAutoCommit(engine.dataSource, conn -> engine.batchStore.find(conn, batchId));
    }

    @Override
    public List<AttemptError> attemptErrors(long taskId) {
        return engine.tx.inAutoCommit(engine.dataSource, conn -> engine.protocol.attemptErrors(conn, taskId));
    }

    @Override
    public List<TaskSummary> searchByIdentifier(String identifier, int limit) {
        Objects.requireNonNull(identifier, "identifier");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return engine.tx.inAutoCommit(engine.dataSource, conn -> engine.protocol.searchByIdentifier(conn, identifier, limit));
    }

    @Override
    public List<TopicInfo> topics() {
        return engine.tx.inAutoCommit(engine.dataSource, conn -> engine.protocol.listTopics(conn, engine.enabledWorkerTopics));
    }

    @Override
    public List<NodeInfo> nodes() {
        return engine.tx.inAutoCommit(engine.dataSource, engine.protocol::listNodes);
    }

    @Override
    public List<ActiveTaskInfo> activeTasks(TopicRef<?> topic, int limit) {
        return activeTasks(Objects.requireNonNull(topic, "topic").name(), limit);
    }

    @Override
    public List<ActiveTaskInfo> activeTasks(String topic, int limit) {
        Objects.requireNonNull(topic, "topic");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return engine.tx.inAutoCommit(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.activeTasks(conn, tid, topic, limit);
        });
    }

    @Override
    public List<QueuedTask> queuedTasks(TopicRef<?> topic, @Nullable QueueState state, long afterTaskId, int limit) {
        return queuedTasks(Objects.requireNonNull(topic, "topic").name(), state, afterTaskId, limit);
    }

    @Override
    public List<QueuedTask> queuedTasks(String topic, @Nullable QueueState state, long afterTaskId, int limit) {
        Objects.requireNonNull(topic, "topic");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1");
        }
        return engine.tx.inAutoCommit(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, topic);
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.queuedTasks(conn, tid, topic, state, afterTaskId, limit);
        });
    }

    @Override
    public List<TopicQueueSnapshot> queueSnapshots() {
        return engine.tx.inAutoCommit(engine.dataSource, engine.protocol::queueSnapshots);
    }

    @Override
    public List<IndexStats> indexStats() {
        return engine.housekeeper.indexStats().stream()
            .map(i -> new IndexStats(i.name(), i.sizeBytes(), i.estimatedBloat(), i.valid()))
            .toList();
    }

    @Override
    public long count(SelectorScope scope, Selector selector) {
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(selector, "selector");
        AdminTarget.Kind kind = toKind(scope);
        AdminTarget.validate(selector, kind);
        return engine.tx.inTransaction(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, selector.topic());
            if (tid == null) {
                return 0L;
            }
            return engine.protocol.count(conn, AdminTarget.selector(tid, selector), kind);
        });
    }

    @Override
    public List<TaskSummary> preview(SelectorScope scope, Selector selector) {
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(selector, "selector");
        AdminTarget.Kind kind = toKind(scope);
        AdminTarget.validate(selector, kind);
        return engine.tx.inTransaction(engine.dataSource, conn -> {
            Short tid = engine.protocol.findTopicId(conn, selector.topic());
            if (tid == null) {
                return List.of();
            }
            return engine.protocol.preview(conn, AdminTarget.selector(tid, selector), kind);
        });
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
        return engine.tx.inTransaction(engine.dataSource, conn -> engine.protocol.lineage(conn, taskId, limit));
    }

    private static AdminTarget.Kind toKind(SelectorScope scope) {
        return switch (scope) {
            case QUEUE -> AdminTarget.Kind.QUEUE;
            case DEAD_LETTER -> AdminTarget.Kind.DEAD_LETTER;
            case OUTCOME -> AdminTarget.Kind.OUTCOME;
        };
    }

    @Override
    public RateLimitOverride setRateLimit(String topic, int permits, java.time.Duration per, int burst) {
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
        RateLimitOverride saved = engine.tx.inTransaction(engine.dataSource,
            conn -> engine.protocol.setRateLimit(conn, topic, permits, per, burst));
        Short tid = engine.topicIds.get(topic);
        if (tid != null) {
            engine.wakeTopic(tid);
        }
        audit(
            Action.SET_RATE_LIMIT,
            topic,
            null,
            List.of(),
            1,
            Map.of(
                "permits", Integer.toString(permits),
                "per", per.toString(),
                "burst", Integer.toString(burst)
            )
        );
        return saved;
    }

    @Override
    public boolean clearRateLimit(String topic) {
        Objects.requireNonNull(topic, "topic");
        boolean cleared = engine.tx.inTransaction(engine.dataSource,
            conn -> engine.protocol.clearRateLimit(conn, topic));
        if (cleared) {
            Short tid = engine.topicIds.get(topic);
            if (tid != null) {
                engine.wakeTopic(tid);
            }
        }
        audit(Action.CLEAR_RATE_LIMIT, topic, null, List.of(), cleared ? 1 : 0, Map.of());
        return cleared;
    }

    @Override
    public List<RateLimitOverride> rateLimits() {
        return engine.tx.inTransaction(engine.dataSource, engine.protocol::rateLimits);
    }

    private void auditSelector(Action action, Selector selector, long affected, Map<String, String> details) {
        if (!engine.adminAuditEnabled) {
            return;
        }
        audit(action, selector.topic(), selector, List.of(), affected, details);
    }

    private void auditIds(Action action, long[] taskIds, long affected, Map<String, String> details) {
        if (!engine.adminAuditEnabled) {
            return;
        }
        List<Long> ids = new ArrayList<>(taskIds.length);
        for (long id : taskIds) {
            ids.add(id);
        }
        audit(action, null, null, ids, affected, details);
    }

    private void audit(
        Action action,
        @Nullable String topic,
        @Nullable Selector selector,
        List<Long> taskIds,
        long affected,
        Map<String, String> details
    ) {
        if (!engine.adminAuditEnabled) {
            return;
        }
        engine.emitAdmin(new VardeAdminObserver.Event(
            resolveActor(),
            action,
            topic,
            selector,
            taskIds,
            affected,
            Instant.now(),
            details
        ));
    }

    private @Nullable String resolveActor() {
        if (actor != null) {
            return actor;
        }
        try {
            return engine.adminActorResolver.get();
        } catch (Throwable t) {
            if (EngineSupport.isFatalError(t)) {
                throw (Error) t;
            }
            VardeEngine.log.warn("Admin actor resolver failed: {}", t.getMessage());
            return null;
        }
    }

    @FunctionalInterface
    interface TargetWork {
        PostgresProtocol.TopicEffect apply(Connection conn, AdminTarget target) throws SQLException;
    }
}

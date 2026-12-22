package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;

/** Push encoding, push interceptors, handler-staged pushes, and the post-commit wake-up. */
final class PushPath {

    private final VardeEngine engine;

    PushPath(VardeEngine engine) {
        this.engine = engine;
    }

    PostgresProtocol.TopicEffect cancelPendingOnConnection(Connection conn, String topicName, String identifier) {
        try {
            Integer cached = engine.topicIds.get(topicName);
            if (cached != null) {
                PostgresProtocol.TopicEffect effect = engine.protocol.cancelPendingWithWoken(conn, cached, identifier);
                if (effect.affected() > 0) {
                    return effect;
                }
            }
            // Read-only lookup: a topic that was never pushed to has nothing to cancel
            Integer topicId = engine.protocol.findTopicId(conn, topicName);
            if (cached != null && !cached.equals(topicId)) {
                // Another node deleted the topic (and perhaps recreated it) since the id was cached
                engine.topicIds.remove(topicName, cached);
            }
            if (topicId == null || topicId.equals(cached)) {
                return new PostgresProtocol.TopicEffect(0, Set.of());
            }
            return engine.protocol.cancelPendingWithWoken(conn, topicId, identifier);
        } catch (SQLException e) {
            throw new VardeException("Failed to cancel pending tasks on topic " + topicName, e);
        }
    }

    List<PushInterceptor> pushInterceptors(String topic) {
        if (engine.extensions.isEmpty()) {
            return List.of();
        }
        return engine.pushInterceptorsByTopic.computeIfAbsent(topic, t -> {
            TopicOptions options = engine.registeredTopicOptions(t);
            List<PushInterceptor> chain = new ArrayList<>();
            for (TopicExtension ext : engine.extensions) {
                PushInterceptor interceptor = ext.pushInterceptor(t, options);
                if (interceptor != null) {
                    chain.add(interceptor);
                }
            }
            return List.copyOf(chain);
        });
    }

    /**
     * Runs each draft through its topic's {@link PushInterceptor}s. Returns {@code drafts} itself when no
     * interceptor applies, so pushes without interceptors allocate nothing extra.
     */
    <T> List<TaskDraft<T>> interceptPush(List<TaskDraft<T>> drafts, PushInterceptor.PushContext context) {
        if (engine.extensions.isEmpty()) {
            return drafts;
        }
        List<TaskDraft<T>> out = null;
        for (int i = 0; i < drafts.size(); i++) {
            TaskDraft<T> draft = Objects.requireNonNull(drafts.get(i), "draft");
            List<PushInterceptor> chain = pushInterceptors(draft.topicName());
            if (chain.isEmpty()) {
                if (out != null) {
                    out.add(draft);
                }
                continue;
            }
            if (out == null) {
                out = new ArrayList<>(drafts.size());
                out.addAll(drafts.subList(0, i));
            }
            TaskDraft<T> current = draft;
            for (PushInterceptor interceptor : chain) {
                TaskDraft<?> next = Objects.requireNonNull(
                    interceptor.beforePush(current, context), "PushInterceptor returned null");
                if (!next.sameTopic(current)) {
                    throw new IllegalStateException("PushInterceptor must not change a draft's topic ("
                        + current.topicName() + " -> " + next.topicName() + ")");
                }
                @SuppressWarnings("unchecked") // same topicName & payloadType
                TaskDraft<T> typed = (TaskDraft<T>) next;
                current = typed;
            }
            out.add(current);
        }
        return out != null ? out : drafts;
    }

    /** Caches the topic id and wakes workers. Call only once the push has committed. */
    void announceCommitted(PushOutcome outcome) {
        engine.topicIds.putIfAbsent(outcome.topicName(), outcome.topicId());
        notifyAfterPush(outcome);
    }

    static boolean isAutoCommit(Connection connection) {
        try {
            return connection.getAutoCommit();
        } catch (SQLException e) {
            // Unknown: assume an open transaction, so the caller's afterCommit() (or the next poll) wakes workers
            return false;
        }
    }

    // -----------------------------------------------------------------------
    // Push encoding & post-commit wake-up
    // -----------------------------------------------------------------------
    <T> PushOutcome pushOnConnection(Connection conn, List<TaskDraft<T>> drafts) {
        return executePush(conn, preparePush(drafts, null, null, null));
    }

    <T> PushOutcome pushOnConnection(
        Connection conn,
        List<TaskDraft<T>> drafts,
        @Nullable Map<String, String> preCapturedSystemMeta
    ) {
        return executePush(conn, preparePush(drafts, null, null, preCapturedSystemMeta));
    }

    /**
     * Validates and encodes every draft before any SQL runs, so a bad draft fails the whole call without
     * leaving earlier chunks in a caller transaction that might still commit. The observer's system
     * metadata is captured and JSON-encoded once per call (all drafts share one topic), not per draft.
     */
    <T> PreparedPush<T> preparePush(
        List<TaskDraft<T>> drafts,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Map<String, String> preCapturedSystemMeta
    ) {
        String topicName = drafts.getFirst().topicName();
        TypeRef<T> payloadType = drafts.getFirst().payloadType();
        for (int i = 1; i < drafts.size(); i++) {
            if (!drafts.get(i).topicName().equals(topicName)) {
                throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
            }
        }
        PayloadCodec<T> codec = resolveCodec(topicName, payloadType);
        @Nullable String systemMetaJson = HeadersJson.encodeNullable(
            preCapturedSystemMeta != null ? preCapturedSystemMeta : engine.safeCaptureSystemMeta(topicName)
        );
        boolean hasReady = false;
        Housekeeper.NextDue nextDue = null;
        List<PostgresProtocol.EncodedPush> encoded = new ArrayList<>(drafts.size());
        for (TaskDraft<T> draft : drafts) {
            EncodedDraft ed = encodeDraft(topicName, codec, draft, parentId, rootId, systemMetaJson);
            hasReady |= ed.ready();
            nextDue = Housekeeper.NextDue.earliest(nextDue, ed.due());
            encoded.add(ed.encoded());
        }
        return new PreparedPush<>(topicName, drafts, encoded, hasReady, nextDue);
    }

    /**
     * True when the prepared push runs as exactly one SQL statement: one chunk of a single push kind, to a
     * topic whose id is already cached (so no create-if-missing statement precedes it).
     */
    boolean isSingleStatementPush(PreparedPush<?> prepared) {
        return prepared.encoded().size() <= VardeEngine.PUSH_CHUNK_SIZE
            && engine.topicIds.containsKey(prepared.topicName())
            && TaskPusher.isSingleStatement(prepared.encoded());
    }

    <T> PushOutcome executePush(Connection conn, PreparedPush<T> prepared) {
        return executePush(conn, prepared, true);
    }

    /**
     * Runs the push's statements on {@code conn}. Never caches the topic id: the surrounding transaction may
     * still roll back, and with it a topic row this push created. {@link #announceCommitted} caches it.
     */
    <T> PushOutcome executePush(Connection conn, PreparedPush<T> prepared, boolean synchronousCommit) {
        String topicName = prepared.topicName();
        List<PostgresProtocol.EncodedPush> encoded = prepared.encoded();
        try {
            EncodedPushResult pushed = pushEncoded(conn, topicName, encoded, synchronousCommit);
            emitPushed(topicName, encoded, pushed.results());
            return new PushOutcome(
                topicName, pushed.topicId(), List.copyOf(prepared.drafts()), pushed.results(),
                prepared.hasReady(), prepared.nextDue(), pushed.extraWokenTopics()
            );
        } catch (SQLException e) {
            throw new VardeException("Failed to push tasks to topic " + topicName, e);
        }
    }

    /**
     * Resolves the topic (creating it if needed) and pushes {@code encoded} in chunks. When the first statement
     * finds that the topic id no longer exists, because the topic was deleted since the id was cached (possibly
     * by another node), the cached id is dropped, the name resolved again and the push repeated once. Nothing
     * has been written at that point, so the repeat is safe in any transaction, and in none.
     */
    EncodedPushResult pushEncoded(
        Connection conn, String topicName, List<PostgresProtocol.EncodedPush> encoded, boolean synchronousCommit
    ) throws SQLException {
        Integer cached = engine.topicIds.get(topicName);
        // M1: Non-destructive create-if-missing; never overwrites a registered JVM's topic settings
        int topicId = cached != null ? cached : engine.protocol.getOrCreateTopic(conn, topicName);
        try {
            return pushChunks(conn, topicId, encoded, synchronousCommit);
        } catch (TaskPusher.MissingTopicException e) {
            engine.topicIds.remove(topicName, topicId);
            VardeEngine.log.debug("Topic {} no longer has id {}; resolving it again", topicName, topicId);
            int current = engine.protocol.getOrCreateTopic(conn, topicName);
            return pushChunks(conn, current, encoded, synchronousCommit);
        }
    }

    private EncodedPushResult pushChunks(
        Connection conn, int topicId, List<PostgresProtocol.EncodedPush> encoded, boolean synchronousCommit
    ) throws SQLException {
        List<PushResult> results = new ArrayList<>(encoded.size());
        Set<Integer> wokenTopics = new HashSet<>();
        for (int from = 0; from < encoded.size(); from += VardeEngine.PUSH_CHUNK_SIZE) {
            int to = Math.min(from + VardeEngine.PUSH_CHUNK_SIZE, encoded.size());
            try {
                results.addAll(engine.protocol.pushBatch(
                    conn, topicId, encoded.subList(from, to), synchronousCommit, wokenTopics));
            } catch (TaskPusher.MissingTopicException e) {
                if (from > 0) {
                    // Earlier chunks already wrote to the topic: only a rollback can undo them
                    throw new SQLException("Topic " + topicId + " was deleted while pushing to it", e);
                }
                throw e;
            }
        }
        return new EncodedPushResult(topicId, results, wokenTopics.isEmpty() ? Set.of() : Set.copyOf(wokenTopics));
    }

    <T> EncodedDraft encodeDraft(
        String topicName,
        PayloadCodec<T> codec,
        TaskDraft<T> draft,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable String systemMetaJson
    ) {
        return encodeDraft(topicName, codec, draft, parentId, rootId, systemMetaJson, null);
    }

    /**
     * Encodes {@code draft}. {@code parentBatchId} is the batch of the task pushing it from its handler, or null: a
     * follow-up joining that same batch may do so after the batch was sealed.
     */
    <T> EncodedDraft encodeDraft(
        String topicName,
        PayloadCodec<T> codec,
        TaskDraft<T> draft,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable String systemMetaJson,
        @Nullable Long parentBatchId
    ) {
        EngineSupport.validateNoNul(draft.identifier(), "identifier");
        if (draft.insertion() == Insertion.REPLACE || draft.insertion() == Insertion.REPLACE_WAITING) {
            // Only a topic this node owns has known options; a producer-only registration falls back to a scan
            TopicOptions options = engine.registeredTopicOptions(topicName);
            if (options != null && !options.replaceable()) {
                throw new IllegalArgumentException("Topic '" + topicName + "' takes " + draft.insertion()
                    + " pushes only when declared with TopicOptions.builder().replaceable(true) (varde.topics."
                    + topicName + ".replaceable=true)");
            }
        }
        if (draft.dedupKey() != null) {
            EngineSupport.validateNoNul(draft.dedupKey(), "dedupKey");
        }
        Instant runAt = draft.runAt();
        Long delayMicros = null;
        if (draft.delay() != null && !draft.delay().isZero()) {
            delayMicros = durationToMicros(EngineSupport.clampDelay(draft.delay()));
        }
        Long dedupWindowMicros = null;
        if (draft.dedupWindow() != null) {
            dedupWindowMicros = durationToMicros(EngineSupport.clampDelay(draft.dedupWindow()));
        }
        Long ttlMicros = null;
        if (draft.ttl() != null) {
            ttlMicros = durationToMicros(EngineSupport.clampDelay(draft.ttl()));
        }
        boolean suspended = draft.suspended();
        boolean ready = !suspended && runAt == null && delayMicros == null;
        Housekeeper.NextDue due = suspended || ready
            ? null
            : runAt != null ? Housekeeper.NextDue.at(runAt) : Housekeeper.NextDue.after(Objects.requireNonNull(delayMicros));
        byte[] bytes = draft.payload() != null ? codec.encode(draft.payload()) : null;
        if (engine.maxPayloadBytes > 0 && bytes != null && bytes.length > engine.maxPayloadBytes) {
            throw new IllegalArgumentException(
                "Encoded payload for topic '" + topicName + "' is " + bytes.length
                    + " bytes, exceeding maxPayloadBytes=" + engine.maxPayloadBytes);
        }
        String suspendReason = suspended && draft.suspendReason() != null
            ? EngineSupport.formatReason(draft.suspendReason())
            : null;
        String fairnessKey = draft.fairnessKey();
        @Nullable String meta = systemMetaJson;
        if (fairnessKey != null && !fairnessKey.equals(draft.identifier())) {
            // Only a key that is not the identifier needs storing. Every statement that queues a FAIR task reads it
            // from here, so it survives revives and replays.
            EngineSupport.validateNoNul(fairnessKey, "fairnessKey");
            meta = HeadersJson.with(systemMetaJson, PostgresProtocol.ClaimedRow.FAIRNESS_KEY, fairnessKey);
        }
        PostgresProtocol.EncodedPush encoded = new PostgresProtocol.EncodedPush(
            draft.identifier(),
            codec.contentType(),
            bytes,
            HeadersJson.encodeNullable(draft.headers()),
            meta,
            draft.insertion(),
            draft.priority(),
            draft.dedupKey(),
            runAt,
            null,
            parentId,
            rootId,
            delayMicros,
            ttlMicros,
            suspended,
            suspendReason,
            dedupWindowMicros,
            draft.batchId(),
            draft.batchId() != null && draft.batchId().equals(parentBatchId)
        );
        return new EncodedDraft(encoded, ready, due);
    }

    static long durationToMicros(Duration d) {
        long micros = d.getSeconds() * 1_000_000L + (d.getNano() / 1_000L);
        return (micros == 0L && d.isPositive()) ? 1L : micros;
    }

    <C> PushOutcome pushStaged(Connection conn, StagedPush<C> staged) {
        if (staged.parentBatchId() == null) {
            return executePush(conn, preparePush(staged.drafts(), staged.parentId(), staged.rootId(), staged.systemMeta()));
        }
        List<StagedPush<?>> group = List.of(staged);
        List<PushOutcome> out = new ArrayList<>(1);
        pushStagedGroup(conn, staged.drafts().getFirst().topicName(), group, out);
        return out.getFirst();
    }

    /**
     * Groups staged child pushes across all succeeded tasks in a batch by target topic name so N tasks
     * pushing to the same downstream topic execute 1 batch push CTE (per {@code PUSH_CHUNK_SIZE}) instead
     * of N separate round trips, while preserving each draft's exact lineage and system metadata.
     */
    void pushStagedBatched(
        Connection conn,
        List<? extends ActiveTaskHandle<?>> succeededHandles,
        List<PushOutcome> committedPushes
    ) {
        Map<String, List<StagedPush<?>>> byTopic = null;
        for (ActiveTaskHandle<?> h : succeededHandles) {
            List<StagedPush<?>> stagedList = h.stagedPushes();
            if (stagedList.isEmpty()) {
                continue;
            }
            if (byTopic == null) {
                byTopic = new LinkedHashMap<>();
            }
            for (StagedPush<?> staged : stagedList) {
                String targetTopic = staged.drafts().getFirst().topicName();
                byTopic.computeIfAbsent(targetTopic, _ -> new ArrayList<>()).add(staged);
            }
        }
        if (byTopic == null) {
            return;
        }
        for (Map.Entry<String, List<StagedPush<?>>> entry : byTopic.entrySet()) {
            List<StagedPush<?>> group = entry.getValue();
            if (group.size() == 1) {
                committedPushes.add(pushStaged(conn, group.getFirst()));
            } else {
                pushStagedGroup(conn, entry.getKey(), group, committedPushes);
            }
        }
    }

    void pushStagedGroup(
        Connection conn,
        String topicName,
        List<StagedPush<?>> group,
        List<PushOutcome> committedPushes
    ) {
        try {
            int totalDrafts = 0;
            for (StagedPush<?> staged : group) {
                totalDrafts += staged.drafts().size();
            }

            List<PostgresProtocol.EncodedPush> encoded = new ArrayList<>(totalDrafts);
            List<TaskDraft<?>> allDrafts = new ArrayList<>(totalDrafts);
            boolean hasReady = false;
            Housekeeper.NextDue nextDue = null;

            for (StagedPush<?> staged : group) {
                StagedWork work = encodeStagedEntry(topicName, staged, encoded);
                hasReady |= work.ready();
                nextDue = Housekeeper.NextDue.earliest(nextDue, work.nextDue());
                allDrafts.addAll(staged.drafts());
            }

            EncodedPushResult pushed = pushEncoded(conn, topicName, encoded, true);
            emitPushed(topicName, encoded, pushed.results());
            committedPushes.add(new PushOutcome(
                topicName, pushed.topicId(), List.copyOf(allDrafts), pushed.results(), hasReady, nextDue,
                pushed.extraWokenTopics()
            ));
        } catch (SQLException e) {
            throw new VardeException("Failed to push tasks to topic " + topicName, e);
        }
    }

    <C> StagedWork encodeStagedEntry(
        String topicName,
        StagedPush<C> staged,
        List<PostgresProtocol.EncodedPush> out
    ) {
        TypeRef<C> payloadType = staged.drafts().getFirst().payloadType();
        PayloadCodec<C> codec = resolveCodec(topicName, payloadType);
        boolean hasReady = false;
        Housekeeper.NextDue nextDue = null;
        @Nullable String systemMetaJson = HeadersJson.encodeNullable(staged.systemMeta());
        for (TaskDraft<C> draft : staged.drafts()) {
            EncodedDraft ed = encodeDraft(
                topicName, codec, draft, staged.parentId(), staged.rootId(), systemMetaJson, staged.parentBatchId()
            );
            hasReady |= ed.ready();
            nextDue = Housekeeper.NextDue.earliest(nextDue, ed.due());
            out.add(ed.encoded());
        }
        return new StagedWork(hasReady, nextDue);
    }

    /** Reports one {@link TaskEvent.Pushed} per result; {@code encoded} and {@code results} are index-aligned. */
    void emitPushed(String topicName, List<PostgresProtocol.EncodedPush> encoded, List<PushResult> results) {
        if (!engine.eventsEnabled) {
            return;
        }
        for (int i = 0; i < results.size(); i++) {
            PostgresProtocol.EncodedPush e = encoded.get(i);
            PushResult r = results.get(i);
            engine.emit(new TaskEvent.Pushed(topicName, r.taskId(), e.identifier(), r.status(), e.parentId(), e.rootId()));
        }
    }

    void notifyAfterPush(PushOutcome outcome) {
        if (!engine.pushCaptureListeners.isEmpty()) {
            for (VardeEngine.PushCaptureListener listener : engine.pushCaptureListeners) {
                listener.onCommittedPush(outcome.topicName(), outcome.drafts(), outcome.results());
            }
        }
        if (outcome.hasReady() && engine.wakeUpBus != null) {
            engine.wakeUpBus.announceReady(outcome.topicId());
        } else if (outcome.hasReady()) {
            engine.wakeTopic(outcome.topicId());
        }
        if (!outcome.extraWokenTopics().isEmpty()) {
            engine.announceTopics(outcome.extraWokenTopics());
        }
        if (outcome.nextDue() != null) {
            engine.wakeHousekeeperFor(outcome.nextDue());
        }
    }

    @SuppressWarnings("unchecked")
    <T> PayloadCodec<T> resolveCodec(String topicName, TypeRef<T> typeRef) {
        PayloadCodec<?> codec = engine.codecs.codecFor(topicName, typeRef);
        if (codec == null) {
            throw new VardeException("No PayloadCodec registered for " + typeRef + " on topic '" + topicName + "'");
        }
        return (PayloadCodec<T>) codec;
    }

    record PreparedPush<T>(
        String topicName,
        List<TaskDraft<T>> drafts,
        List<PostgresProtocol.EncodedPush> encoded,
        boolean hasReady,
        Housekeeper.@Nullable NextDue nextDue
    ) {}

    /** One encoded draft: ready at once, due later ({@code due}), or neither (suspended). */
    record EncodedDraft(PostgresProtocol.EncodedPush encoded, boolean ready, Housekeeper.@Nullable NextDue due) {}

    record StagedWork(boolean ready, Housekeeper.@Nullable NextDue nextDue) {}

    /** The topic id the tasks were written under, which may differ from the cached one, and their results. */
    record EncodedPushResult(int topicId, List<PushResult> results, Set<Integer> extraWokenTopics) {}

    record PushOutcome(
        String topicName,
        int topicId,
        List<? extends TaskDraft<?>> drafts,
        List<PushResult> results,
        boolean hasReady,
        Housekeeper.@Nullable NextDue nextDue,
        Set<Integer> extraWokenTopics
    ) {}

    static final class StagedPush<C> {
        private final List<TaskDraft<C>> drafts;
        private final long parentId;
        private final long rootId;
        private final @Nullable Long parentBatchId;
        private final Map<String, String> systemMeta;
        private final VardeObserver.PushScope pushScope;
        private final java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean();

        StagedPush(
            List<TaskDraft<C>> drafts,
            long parentId,
            long rootId,
            @Nullable Long parentBatchId,
            Map<String, String> systemMeta,
            VardeObserver.PushScope pushScope
        ) {
            this.drafts = drafts;
            this.parentId = parentId;
            this.rootId = rootId;
            this.parentBatchId = parentBatchId;
            this.systemMeta = systemMeta;
            this.pushScope = pushScope;
        }

        List<TaskDraft<C>> drafts() {
            return drafts;
        }

        long parentId() {
            return parentId;
        }

        long rootId() {
            return rootId;
        }

        /** The batch of the task that staged this push, or null: its follow-ups may join that batch once sealed. */
        @Nullable Long parentBatchId() {
            return parentBatchId;
        }

        Map<String, String> systemMeta() {
            return systemMeta;
        }

        void finish(VardeEngine engine, @Nullable Throwable error) {
            if (closed.compareAndSet(false, true)) {
                if (error != null) {
                    engine.safeScopeError(pushScope, error);
                }
                engine.safeCloseScope(pushScope);
            }
        }
    }
}

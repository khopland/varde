package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.BatchResult;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;

/** Push encoding, push interceptors, fan-in batches, handler-staged pushes, and the post-commit wake-up. */
final class PushPath {

    private final VardeEngine engine;

    PushPath(VardeEngine engine) {
        this.engine = engine;
    }

    int cancelPendingOnConnection(Connection conn, String topicName, String identifier) {
        try {
            // Read-only lookup: a topic that was never pushed to has nothing to cancel
            Short topicId = engine.topicIds.get(topicName);
            if (topicId == null) {
                topicId = engine.protocol.findTopicId(conn, topicName);
                if (topicId == null) {
                    return 0;
                }
            }
            // No wake-up needed: removing never-claimed tasks never makes other work claimable
            return engine.protocol.cancelPending(conn, topicId, identifier);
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
            List<PushInterceptor> chain = pushInterceptors(draft.topic().name());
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
                if (!next.topic().equals(current.topic())) {
                    throw new IllegalStateException("PushInterceptor must not change a draft's topic ("
                        + current.topic().name() + " -> " + next.topic().name() + ")");
                }
                @SuppressWarnings("unchecked") // same TopicRef, so same payload type
                TaskDraft<T> typed = (TaskDraft<T>) next;
                current = typed;
            }
            out.add(current);
        }
        return out != null ? out : drafts;
    }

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
    <T> PushOutcome pushOnConnection(Connection conn, List<TaskDraft<T>> drafts, boolean allowCacheTopicId) {
        return executePush(conn, preparePush(drafts, null, null, null), allowCacheTopicId);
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
        TopicRef<T> topic = drafts.getFirst().topic();
        for (int i = 1; i < drafts.size(); i++) {
            if (!drafts.get(i).topic().name().equals(topic.name())) {
                throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
            }
        }
        PayloadCodec<T> codec = resolveCodec(topic.payloadType());
        String systemMetaJson = HeadersJson.encode(
            preCapturedSystemMeta != null ? preCapturedSystemMeta : engine.safeCaptureSystemMeta(topic.name())
        );
        boolean hasReady = false;
        boolean hasScheduled = false;
        List<PostgresProtocol.EncodedPush> encoded = new ArrayList<>(drafts.size());
        for (TaskDraft<T> draft : drafts) {
            EncodedDraft ed = encodeDraft(topic.name(), codec, draft, parentId, rootId, systemMetaJson);
            hasReady |= ed.ready();
            hasScheduled |= ed.scheduled();
            encoded.add(ed.encoded());
        }
        return new PreparedPush<>(topic, drafts, encoded, hasReady, hasScheduled);
    }

    /**
     * True when the prepared push runs as exactly one SQL statement: one chunk of a single push kind, to a
     * topic whose id is already cached (so no create-if-missing statement precedes it).
     */
    boolean isSingleStatementPush(PreparedPush<?> prepared) {
        return prepared.encoded().size() <= VardeEngine.PUSH_CHUNK_SIZE
            && engine.topicIds.containsKey(prepared.topic().name())
            && TaskPusher.isSingleStatement(prepared.encoded());
    }

    <T> PushOutcome executePush(Connection conn, PreparedPush<T> prepared, boolean allowCacheTopicId) {
        TopicRef<T> topic = prepared.topic();
        List<PostgresProtocol.EncodedPush> encoded = prepared.encoded();
        try {
            short topicId = resolveOrCreateTopicId(conn, topic.name(), allowCacheTopicId);
            List<PushResult> results = new ArrayList<>(encoded.size());
            for (int from = 0; from < encoded.size(); from += VardeEngine.PUSH_CHUNK_SIZE) {
                int to = Math.min(from + VardeEngine.PUSH_CHUNK_SIZE, encoded.size());
                results.addAll(engine.protocol.pushBatch(conn, topicId, encoded.subList(from, to)));
            }

            emitPushed(topic.name(), encoded, results);
            return new PushOutcome(
                topic, topicId, List.copyOf(prepared.drafts()), results, prepared.hasReady(), prepared.hasScheduled()
            );
        } catch (SQLException e) {
            throw new VardeException("Failed to push tasks to topic " + topic.name(), e);
        }
    }

    <T> EncodedDraft encodeDraft(
        String topicName,
        PayloadCodec<T> codec,
        TaskDraft<T> draft,
        @Nullable Long parentId,
        @Nullable Long rootId,
        String systemMetaJson
    ) {
        EngineSupport.validateNoNul(draft.identifier(), "identifier");
        Instant runAt = draft.runAt();
        Long delayMicros = null;
        if (draft.delay() != null && !draft.delay().isZero()) {
            delayMicros = durationToMicros(EngineSupport.clampDelay(draft.delay()));
        }
        Long ttlMicros = null;
        if (draft.ttl() != null) {
            ttlMicros = durationToMicros(EngineSupport.clampDelay(draft.ttl()));
        }
        boolean ready = runAt == null && delayMicros == null;
        boolean scheduled = !ready;
        byte[] bytes = draft.payload() != null ? codec.encode(draft.payload()) : null;
        if (engine.maxPayloadBytes > 0 && bytes != null && bytes.length > engine.maxPayloadBytes) {
            throw new IllegalArgumentException(
                "Encoded payload for topic '" + topicName + "' is " + bytes.length
                    + " bytes, exceeding maxPayloadBytes=" + engine.maxPayloadBytes);
        }
        PostgresProtocol.EncodedPush encoded = new PostgresProtocol.EncodedPush(
            draft.identifier(),
            codec.contentType(),
            bytes,
            HeadersJson.encode(draft.headers()),
            systemMetaJson,
            draft.insertion() == Insertion.COALESCE,
            draft.priority(),
            draft.dedupKey(),
            runAt,
            null,
            parentId,
            rootId,
            delayMicros,
            ttlMicros
        );
        return new EncodedDraft(encoded, ready, scheduled);
    }

    static long durationToMicros(Duration d) {
        long micros = d.getSeconds() * 1_000_000L + (d.getNano() / 1_000L);
        return (micros == 0L && d.isPositive()) ? 1L : micros;
    }

    /**
     * Runs every child and distinct callback in {@code batch} through its topic's {@link PushInterceptor}s,
     * preserving callback instance identity (so a shared {@code onFinished} callback is only intercepted
     * and inserted once) and re-validating batch invariants via {@link BatchDraft.Builder}.
     */
    BatchDraft interceptBatch(BatchDraft batch, PushInterceptor.PushContext context) {
        if (engine.extensions.isEmpty()) {
            return batch;
        }
        BatchDraft.Builder rebuilt = BatchDraft.builder();
        for (TaskDraft<?> child : batch.children()) {
            rebuilt.add(interceptSingle(child, context));
        }
        IdentityHashMap<TaskDraft<?>, TaskDraft<?>> interceptedCallbacks = new IdentityHashMap<>();
        TaskDraft<?> onCompleted = interceptCallback(batch.callback(BatchDraft.Result.COMPLETED), context, interceptedCallbacks);
        TaskDraft<?> onExhausted = interceptCallback(batch.callback(BatchDraft.Result.EXHAUSTED), context, interceptedCallbacks);
        TaskDraft<?> onDiscarded = interceptCallback(batch.callback(BatchDraft.Result.DISCARDED), context, interceptedCallbacks);
        TaskDraft<?> onCancelled = interceptCallback(batch.callback(BatchDraft.Result.CANCELLED), context, interceptedCallbacks);
        if (onCompleted != null) {
            rebuilt.onCompleted(onCompleted);
        }
        if (onExhausted != null) {
            rebuilt.onExhausted(onExhausted);
        }
        if (onDiscarded != null) {
            rebuilt.onDiscarded(onDiscarded);
        }
        if (onCancelled != null) {
            rebuilt.onCancelled(onCancelled);
        }
        return rebuilt.build();
    }

    private <T> TaskDraft<T> interceptSingle(TaskDraft<T> draft, PushInterceptor.PushContext context) {
        return interceptPush(List.of(draft), context).getFirst();
    }

    private @Nullable TaskDraft<?> interceptCallback(
        @Nullable TaskDraft<?> callback,
        PushInterceptor.PushContext context,
        IdentityHashMap<TaskDraft<?>, TaskDraft<?>> cache
    ) {
        if (callback == null) {
            return null;
        }
        TaskDraft<?> existing = cache.get(callback);
        if (existing != null) {
            return existing;
        }
        TaskDraft<?> intercepted = interceptSingle(callback, context);
        cache.put(callback, intercepted);
        return intercepted;
    }

    /**
     * Pushes a batch's children (grouped by topic, in one statement per topic and chunk) and its
     * callbacks, then links and holds them in {@code varde.batch}. Must run inside a transaction:
     * children would otherwise be claimable before they count. Children's push outcomes are added to
     * {@code outcomes} for the post-commit wake-up; held callbacks are not, as they are not ready.
     */
    BatchResult pushBatchOnConnection(
        Connection conn,
        BatchDraft batch,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Map<String, Map<String, String>> metaByTopic,
        List<PushOutcome> outcomes
    ) {
        try {
            long batchId = engine.batchStore.nextId(conn);
            List<TaskDraft<?>> children = batch.children();
            PushResult[] results = new PushResult[children.size()];
            Map<String, List<Integer>> byTopic = new LinkedHashMap<>();
            for (int i = 0; i < children.size(); i++) {
                byTopic.computeIfAbsent(children.get(i).topic().name(), _ -> new ArrayList<>()).add(i);
            }
            for (Map.Entry<String, List<Integer>> group : byTopic.entrySet()) {
                List<TaskDraft<Object>> drafts = new ArrayList<>(group.getValue().size());
                for (int idx : group.getValue()) {
                    drafts.add(erase(children.get(idx)));
                }
                Map<String, String> meta = metaByTopic != null ? metaByTopic.get(group.getKey()) : null;
                PushOutcome out = executePush(conn, preparePush(drafts, parentId, rootId, meta), false);
                outcomes.add(out);
                for (int k = 0; k < drafts.size(); k++) {
                    results[group.getValue().get(k)] = out.results().get(k);
                }
            }
            long[] childIds = new long[children.size()];
            for (int i = 0; i < results.length; i++) {
                if (results[i].status() != PushResult.Status.ENQUEUED) {
                    throw new VardeException("Batch child " + children.get(i).identifier() + " was not enqueued: "
                        + results[i].status());
                }
                childIds[i] = results[i].taskId();
            }

            if (children.isEmpty()) {
                // Nothing to wait for: finished at once, and the completed callback is pushed ready
                TaskDraft<?> cb = batch.callback(BatchDraft.Result.COMPLETED);
                Long cbId = null;
                if (cb != null) {
                    PushOutcome out = pushBatchCallback(conn, cb, batchId, parentId, rootId, metaByTopic);
                    outcomes.add(out);
                    cbId = out.results().getFirst().taskId();
                }
                engine.batchStore.createEmpty(conn, batchId, cbId);
                return new BatchResult(batchId, List.of());
            }

            IdentityHashMap<TaskDraft<?>, Long> idByDraft = new IdentityHashMap<>();
            @Nullable Long[] slots = new @Nullable Long[VardeEngine.BATCH_SLOTS.length];
            List<Long> held = new ArrayList<>();
            for (int s = 0; s < VardeEngine.BATCH_SLOTS.length; s++) {
                TaskDraft<?> cb = batch.callback(VardeEngine.BATCH_SLOTS[s]);
                if (cb == null) {
                    continue;
                }
                Long id = idByDraft.get(cb);
                if (id == null) {
                    id = pushBatchCallback(conn, cb, batchId, parentId, rootId, metaByTopic).results().getFirst().taskId();
                    idByDraft.put(cb, id);
                    held.add(id);
                }
                slots[s] = id;
            }
            long[] heldIds = new long[held.size()];
            for (int i = 0; i < heldIds.length; i++) {
                heldIds[i] = held.get(i);
            }
            engine.batchStore.create(conn, batchId, childIds, slots, heldIds);
            return new BatchResult(batchId, Arrays.asList(results));
        } catch (SQLException e) {
            throw new VardeException("Failed to push batch", e);
        }
    }

    PushOutcome pushBatchCallback(
        Connection conn,
        TaskDraft<?> callback,
        long batchId,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Map<String, Map<String, String>> metaByTopic
    ) {
        TaskDraft<Object> base = erase(callback);
        TaskDraft<Object> stamped = TaskDraft.builder(base.topic(), base.identifier())
            .payload(base.payload())
            .priority(base.priority())
            .headers(base.headers())
            .header(BatchDraft.BATCH_ID_HEADER, Long.toString(batchId))
            .build();
        Map<String, String> meta = metaByTopic != null ? metaByTopic.get(base.topic().name()) : null;
        return executePush(conn, preparePush(List.of(stamped), parentId, rootId, meta), false);
    }

    @SuppressWarnings("unchecked")
    static TaskDraft<Object> erase(TaskDraft<?> draft) {
        return (TaskDraft<Object>) draft;
    }

    void pushStagedBatches(
        Connection conn,
        List<? extends ActiveTaskHandle<?>> succeededHandles,
        List<PushOutcome> committedPushes
    ) {
        for (ActiveTaskHandle<?> h : succeededHandles) {
            for (StagedBatch staged : h.stagedBatches()) {
                pushBatchOnConnection(
                    conn, staged.batch(), staged.parentId(), staged.rootId(), staged.metaByTopic(), committedPushes
                );
            }
        }
    }

    <C> PushOutcome pushStaged(Connection conn, StagedPush<C> staged) {
        return executePush(
            conn, preparePush(staged.drafts(), staged.parentId(), staged.rootId(), staged.systemMeta()), false
        );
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
                String targetTopic = staged.drafts().getFirst().topic().name();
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
            short topicId = resolveOrCreateTopicId(conn, topicName, false);
            int totalDrafts = 0;
            TopicRef<?> firstRef = group.getFirst().drafts().getFirst().topic();
            boolean sameTopicRef = true;
            for (StagedPush<?> staged : group) {
                totalDrafts += staged.drafts().size();
                if (!firstRef.equals(staged.drafts().getFirst().topic())) {
                    sameTopicRef = false;
                }
            }

            List<PostgresProtocol.EncodedPush> encoded = new ArrayList<>(totalDrafts);
            List<TaskDraft<?>> allDrafts = sameTopicRef ? new ArrayList<>(totalDrafts) : List.of();
            boolean hasReady = false;
            boolean hasScheduled = false;

            for (StagedPush<?> staged : group) {
                boolean[] flags = encodeStagedEntry(topicName, staged, encoded);
                hasReady |= flags[0];
                hasScheduled |= flags[1];
                if (sameTopicRef) {
                    allDrafts.addAll(staged.drafts());
                }
            }

            List<PushResult> results = new ArrayList<>(encoded.size());
            for (int from = 0; from < encoded.size(); from += VardeEngine.PUSH_CHUNK_SIZE) {
                int to = Math.min(from + VardeEngine.PUSH_CHUNK_SIZE, encoded.size());
                results.addAll(engine.protocol.pushBatch(conn, topicId, encoded.subList(from, to)));
            }

            emitPushed(topicName, encoded, results);

            if (sameTopicRef) {
                committedPushes.add(new PushOutcome(
                    firstRef, topicId, List.copyOf(allDrafts), results, hasReady, hasScheduled
                ));
            } else {
                int offset = 0;
                for (int i = 0; i < group.size(); i++) {
                    StagedPush<?> staged = group.get(i);
                    int count = staged.drafts().size();
                    TopicRef<?> ref = staged.drafts().getFirst().topic();
                    committedPushes.add(new PushOutcome(
                        ref,
                        topicId,
                        staged.drafts(),
                        List.copyOf(results.subList(offset, offset + count)),
                        i == 0 && hasReady,
                        i == 0 && hasScheduled
                    ));
                    offset += count;
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to push tasks to topic " + topicName, e);
        }
    }

    <C> boolean[] encodeStagedEntry(
        String topicName,
        StagedPush<C> staged,
        List<PostgresProtocol.EncodedPush> out
    ) {
        TopicRef<C> ref = staged.drafts().getFirst().topic();
        PayloadCodec<C> codec = resolveCodec(ref.payloadType());
        boolean hasReady = false;
        boolean hasScheduled = false;
        String systemMetaJson = HeadersJson.encode(staged.systemMeta());
        for (TaskDraft<C> draft : staged.drafts()) {
            EncodedDraft ed = encodeDraft(
                topicName, codec, draft, staged.parentId(), staged.rootId(), systemMetaJson
            );
            hasReady |= ed.ready();
            hasScheduled |= ed.scheduled();
            out.add(ed.encoded());
        }
        return new boolean[] { hasReady, hasScheduled };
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
                listener.onCommittedPush(outcome.topicRef(), outcome.drafts(), outcome.results());
            }
        }
        if (outcome.hasReady() && engine.wakeUpBus != null) {
            engine.wakeUpBus.announceReady(outcome.topicId());
        } else if (outcome.hasReady()) {
            engine.wakeTopic(outcome.topicId());
        }
        if (outcome.hasScheduled()) {
            engine.wakeHousekeeper();
        }
    }

    short resolveOrCreateTopicId(Connection conn, String topicName, boolean allowCache) throws SQLException {
        Short cached = engine.topicIds.get(topicName);
        if (cached != null) {
            return cached;
        }
        // M1: Non-destructive create-if-missing; never overwrites a registered JVM's topic settings
        short id = engine.protocol.getOrCreateTopic(conn, topicName);
        if (allowCache) {
            engine.topicIds.put(topicName, id);
        }
        return id;
    }

    @SuppressWarnings("unchecked")
    <T> PayloadCodec<T> resolveCodec(TypeRef<T> typeRef) {
        PayloadCodec<?> codec = engine.codecs.codecFor(typeRef);
        if (codec == null) {
            throw new VardeException("No PayloadCodec registered for " + typeRef);
        }
        return (PayloadCodec<T>) codec;
    }

    record PreparedPush<T>(
        TopicRef<T> topic,
        List<TaskDraft<T>> drafts,
        List<PostgresProtocol.EncodedPush> encoded,
        boolean hasReady,
        boolean hasScheduled
    ) {}

    record EncodedDraft(PostgresProtocol.EncodedPush encoded, boolean ready, boolean scheduled) {}

    record PushOutcome(
        TopicRef<?> topicRef,
        short topicId,
        List<? extends TaskDraft<?>> drafts,
        List<PushResult> results,
        boolean hasReady,
        boolean hasScheduled
    ) {
        String topicName() {
            return topicRef.name();
        }
    }

    record StagedPush<C>(List<TaskDraft<C>> drafts, long parentId, long rootId, Map<String, String> systemMeta) {}

    record StagedBatch(BatchDraft batch, long parentId, long rootId, Map<String, Map<String, String>> metaByTopic) {}

    /** How much a handle had staged at a point in time, to roll back what a failed attempt staged. */
    record StagedMark(int pushes, int batches) {}
}

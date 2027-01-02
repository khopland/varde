package io.github.khopland.varde.engine;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.PushInterceptor.PushContext;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BinaryOperator;
import org.jspecify.annotations.Nullable;

/** Turns drafts into queued tasks, and tells workers about them. */
final class PushPath {

    static final int CHUNK = 1000;

    private final VardeEngine engine;
    private final Map<String, List<PushInterceptor>> interceptors = new ConcurrentHashMap<>();

    PushPath(VardeEngine engine) {
        this.engine = engine;
    }

    /** Drafts for one topic, encoded. */
    record Prepared(String topic, List<TaskDraft<?>> drafts, List<EncodedPush> items) {
        Prepared and(Prepared other) {
            List<TaskDraft<?>> allDrafts = new ArrayList<>(drafts);
            allDrafts.addAll(other.drafts);
            List<EncodedPush> allItems = new ArrayList<>(items);
            allItems.addAll(other.items);
            return new Prepared(topic, allDrafts, allItems);
        }
    }

    /** What {@link #write} did. {@code woken} are topics that got an onComplete task. */
    record Pushed(Prepared prepared, int topicId, List<PushResult> results, Set<Integer> woken, TaskStore.PushWake wake) {
        Pushed waking(Set<Integer> topics) {
            return new Pushed(prepared, topicId, results, topics, wake);
        }
    }

    <T> List<PushResult> push(CallerTx caller, List<TaskDraft<T>> drafts) {
        if (Objects.requireNonNull(drafts, "drafts").isEmpty()) {
            return List.of();
        }
        List<TaskDraft<T>> intercepted = intercept(drafts, PushContext.producer());
        String topic = intercepted.getFirst().topicName();
        VardeObserver.PushScope scope = openScope(topic);
        Optional<TransactionBinding.ActiveTransaction> bound = caller.bound();
        try {
            Prepared prepared = prepare(intercepted, PushContext.producer(), null, scope.systemMeta());
            boolean pipelined = prepared.items.size() <= CHUNK && engine.topicIds.containsKey(topic)
                && TaskStore.isSingleStatement(prepared.items);
            boolean synchronous = caller.isOpen() || engine.synchronousCommit(topic);
            List<PushResult> results = caller.run(pipelined, (conn, afterCommit) -> {
                Pushed pushed = write(conn, prepared, synchronous);
                afterCommit.accept(() -> announce(pushed));
                return pushed.results;
            });
            if (bound.isPresent()) {
                scope.detachScope();
                bound.get().afterCompletion(committed ->
                    close(scope, committed ? null : new VardeException("Push transaction rolled back")));
            } else {
                close(scope, null);
            }
            return results;
        } catch (Throwable t) {
            close(scope, t);
            throw t;
        }
    }

    VardeObserver.PushScope openScope(String topic) {
        return engine.observed(VardeObserver.PushScope.NOOP, () -> engine.config.observer().openPushScope(topic));
    }

    void close(VardeObserver.Scope scope, @Nullable Throwable error) {
        if (error != null) {
            engine.observe(() -> scope.onError(error));
        }
        engine.observe(scope::close);
    }

    /** For a push on this thread: adds the headers that it inherits, and calls the interceptors. */
    <T> List<TaskDraft<T>> intercept(List<TaskDraft<T>> drafts, PushContext context) {
        return interceptAll(PropagatedHeaders.addTo(drafts, engine.config.headers().here()), context);
    }

    /** The same, for a push of the task that has the headers {@code parent}. */
    <T> List<TaskDraft<T>> intercept(List<TaskDraft<T>> drafts, PushContext context, Map<String, String> parent) {
        return interceptAll(PropagatedHeaders.addTo(drafts, engine.config.headers().from(parent)), context);
    }

    /** The options that the interceptors were made for have changed. A push before the start knows none. */
    void forgetInterceptors() {
        interceptors.clear();
    }

    private <T> List<TaskDraft<T>> interceptAll(List<TaskDraft<T>> drafts, PushContext context) {
        return engine.config.extensions().isEmpty() ? drafts : drafts.stream().map(d -> intercept(d, context)).toList();
    }

    private <T> TaskDraft<T> intercept(TaskDraft<T> draft, PushContext context) {
        TaskDraft<T> current = Objects.requireNonNull(draft, "draft");
        for (PushInterceptor interceptor : interceptors.computeIfAbsent(draft.topicName(), topic ->
                engine.config.extensions().stream().map(e -> e.pushInterceptor(topic, engine.registeredTopicOptions(topic)))
                    .filter(Objects::nonNull).toList())) {
            TaskDraft<?> next = Objects.requireNonNull(interceptor.beforePush(current, context), "PushInterceptor returned null");
            if (!next.sameTopic(current)) {
                throw new IllegalStateException("PushInterceptor must not change a draft's topic ("
                    + current.topicName() + " -> " + next.topicName() + ")");
            }
            @SuppressWarnings("unchecked") // same topic and payload type
            TaskDraft<T> typed = (TaskDraft<T>) next;
            current = typed;
        }
        return current;
    }

    /** {@code parentBatch} is the batch of the task that pushes, whose follow-ups may still join it. */
    <T> Prepared prepare(
        List<TaskDraft<T>> drafts, PushContext origin, @Nullable Long parentBatch, Map<String, String> systemMeta
    ) {
        String topic = drafts.getFirst().topicName();
        InternalTopic<?> registered = engine.topics.get(topic);
        TypeRef<T> payloadType = drafts.getFirst().payloadType();
        PayloadCodec<T> codec = codec(topic, payloadType);
        String metaJson = HeadersJson.encodeNullable(systemMeta);
        List<EncodedPush> items = new ArrayList<>(drafts.size());
        for (TaskDraft<T> draft : drafts) {
            if (!draft.topicName().equals(topic)) {
                throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
            }
            if (registered != null) {
                validatePayloadType(topic, registered.payloadType(), draft);
            }
            if (!draft.payloadType().equals(payloadType)) { // a batch may have drafts with and without a payload
                payloadType = draft.payloadType();
                codec = codec(topic, payloadType);
            }
            items.add(encode(topic, codec, draft, origin, parentBatch, metaJson));
        }
        return new Prepared(topic, List.copyOf(drafts), items);
    }

    private static void validatePayloadType(String topic, TypeRef<?> expected, TaskDraft<?> draft) {
        TypeRef<?> draftType = draft.payloadType();
        if (expected.equals(draftType)) {
            return;
        }
        if (expected.type() instanceof Class<?> regClass
                && draftType.type() instanceof Class<?> draftClass
                && regClass.isAssignableFrom(draftClass)) {
            return;
        }
        if (draftType.type().equals(Void.class) && draft.payload() == null) {
            return;
        }
        throw new IllegalArgumentException(
            "Payload type mismatch for topic '" + topic + "': registered handler expects "
                + expected + " but push used " + draftType);
    }

    private <T> EncodedPush encode(
        String topic, PayloadCodec<T> codec, TaskDraft<T> draft, PushContext origin, @Nullable Long parentBatch,
        @Nullable String metaJson
    ) {
        EngineSupport.validateNoNul(draft.identifier(), "identifier");
        TopicOptions options = engine.registeredTopicOptions(topic);
        if ((draft.insertion() == Insertion.REPLACE || draft.insertion() == Insertion.REPLACE_WAITING)
                && options != null && !options.replaceable()) {
            throw new IllegalArgumentException(
                EngineDiagnostics.nonReplaceableTopic(topic, draft.insertion().name() + " pushes", options).renderPlain());
        }
        if (draft.dedupKey() != null) {
            EngineSupport.validateNoNul(draft.dedupKey(), "dedupKey");
        }
        byte[] payload = draft.payload() != null ? codec.encode(draft.payload()) : null;
        checkSize(topic, payload);
        String meta = metaJson;
        String fairnessKey = draft.fairnessKey();
        if (fairnessKey != null && !fairnessKey.equals(draft.identifier())) {
            EngineSupport.validateNoNul(fairnessKey, "fairnessKey");
            meta = HeadersJson.with(metaJson, ClaimedRow.FAIRNESS_KEY, fairnessKey);
        }
        Duration delay = draft.debounceQuietPeriod() != null ? draft.debounceQuietPeriod() : draft.delay();
        BinaryOperator<@Nullable T> coalesceMerge = draft.coalesceMerge();
        EncodedPush.PayloadMerger merger = coalesceMerge == null ? null : (existingBytes, existingContentType) -> {
            T existing = existingBytes != null ? codec.decode(existingBytes, existingContentType) : null;
            T merged = coalesceMerge.apply(existing, draft.payload());
            byte[] encoded = merged != null ? codec.encode(merged) : null;
            checkSize(topic, encoded);
            return encoded;
        };
        return new EncodedPush(draft.identifier(), codec.contentType(), payload, HeadersJson.encodeNullable(draft.headers()),
            meta, draft.insertion(), draft.priority(), draft.dedupKey(), micros(draft.dedupWindow()), draft.runAt(),
            delay == null || delay.isZero() ? null : micros(delay), micros(draft.debounceMaxWait()), micros(draft.ttl()),
            origin.parentId(), origin.rootId(), draft.suspended(),
            draft.suspended() && draft.suspendReason() != null ? EngineSupport.formatText(draft.suspendReason()) : null,
            draft.batchId(), draft.batchId() != null && draft.batchId().equals(parentBatch), merger);
    }

    void checkSize(String topic, byte @Nullable [] payload) {
        int maxBytes = engine.config.maxPayloadBytes();
        if (maxBytes > 0 && payload != null && payload.length > maxBytes) {
            throw new IllegalArgumentException(
                EngineDiagnostics.payloadTooLarge(topic, payload.length, maxBytes).renderPlain());
        }
    }

    private static @Nullable Long micros(@Nullable Duration duration) {
        return duration != null ? EngineSupport.micros(duration) : null;
    }

    @SuppressWarnings("unchecked")
    <T> PayloadCodec<T> codec(String topic, TypeRef<T> type) {
        PayloadCodec<?> codec = engine.config.codecs().codecFor(topic, type);
        if (codec == null) {
            throw new VardeException(EngineDiagnostics.missingCodec(topic, type.toString()).renderPlain());
        }
        return (PayloadCodec<T>) codec;
    }

    Pushed write(Connection conn, Prepared prepared, boolean synchronousCommit) throws SQLException {
        List<Long> readyBatches = new ArrayList<>();
        Pushed pushed = write(conn, prepared, synchronousCommit, readyBatches);
        return readyBatches.isEmpty() ? pushed : pushed.waking(engine.batchStore.complete(conn, readyBatches).topics());
    }

    /** Leaves {@code readyBatches} to the caller, to complete once all pushes are written: one of them may still join such a batch. */
    Pushed write(Connection conn, Prepared prepared, boolean synchronousCommit, List<Long> readyBatches) throws SQLException {
        String topic = prepared.topic;
        Integer cached = engine.topicIds.get(topic);
        int topicId = cached != null ? cached : engine.topicStore.idOf(conn, topic, engine.registeredTopicOptions(topic));
        TaskStore.PushWake wake = new TaskStore.PushWake();
        List<PushResult> results;
        try {
            results = writeChunks(conn, topicId, prepared.items, synchronousCommit, readyBatches, wake);
        } catch (TaskStore.MissingTopicException e) {
            VardeEngine.log.debug("Topic {} no longer has id {}; looking it up again", topic, topicId);
            engine.topicIds.remove(topic, topicId);
            topicId = engine.topicStore.idOf(conn, topic, engine.registeredTopicOptions(topic));
            results = writeChunks(conn, topicId, prepared.items, synchronousCommit, readyBatches, wake);
        }
        return new Pushed(prepared, topicId, results, Set.of(), wake);
    }

    private void emit(Prepared prepared, List<PushResult> results) {
        if (engine.eventsEnabled) {
            for (int i = 0; i < results.size(); i++) {
                EncodedPush item = prepared.items.get(i);
                PushResult result = results.get(i);
                engine.emit(new TaskEvent.Pushed(
                    prepared.topic, result.taskId(), item.identifier(), result.status(), item.parentId(), item.rootId()));
            }
        }
    }

    private List<PushResult> writeChunks(
        Connection conn, int topicId, List<EncodedPush> items, boolean synchronousCommit, List<Long> readyBatches,
        TaskStore.PushWake wake
    ) throws SQLException {
        List<PushResult> results = new ArrayList<>(items.size());
        for (int from = 0; from < items.size(); from += CHUNK) {
            try {
                results.addAll(engine.tasks.push(conn, topicId, items.subList(from, Math.min(from + CHUNK, items.size())),
                    synchronousCommit, readyBatches, wake));
            } catch (TaskStore.MissingTopicException e) {
                throw from == 0 ? e : new SQLException("Topic " + topicId + " was deleted while pushing to it", e);
            }
        }
        return results;
    }

    /** Call this once the push has committed. */
    void announce(Pushed pushed) {
        Prepared prepared = pushed.prepared;
        emit(prepared, pushed.results);
        engine.topicIds.putIfAbsent(prepared.topic, pushed.topicId);
        if (!prepared.drafts.isEmpty()) { // an admin's raw tasks have none
            engine.testHooks.pushed(prepared.topic, prepared.drafts, pushed.results);
        }
        int ready = pushed.wake.ready ? 1 : 0;
        Instant runAt = pushed.wake.dueAt;
        Long delay = null;
        for (EncodedPush item : prepared.items) {
            if (item.suspended() || item.isDebounce() || item.hasMerger()) {
                continue;
            }
            if (item.runAt() == null && item.delayMicros() == null) {
                ready++;
            }
            if (item.runAt() != null && (runAt == null || item.runAt().isBefore(runAt))) {
                runAt = item.runAt();
            }
            if (item.delayMicros() != null && (delay == null || item.delayMicros() < delay)) {
                delay = item.delayMicros();
            }
        }
        if (runAt != null) {
            engine.dueAt(runAt);
            ready = runAt.isAfter(engine.now()) ? ready : Math.max(ready, prepared.items.size()); // at most
        }
        if (delay != null) {
            engine.dueAt(engine.now().plusNanos(delay * 1_000L));
        }
        if (ready > 0) {
            boolean urgent = prepared.items.stream().anyMatch(item -> item.priority() > 0);
            engine.wakeUps.pushed(pushed.topicId, ready, urgent, engine.registeredTopicOptions(prepared.topic));
        }
        engine.announce(pushed.woken);
    }

    int cancelPending(CallerTx caller, String topic, String identifier) {
        Objects.requireNonNull(topic, "topicName");
        Objects.requireNonNull(identifier, "identifier");
        return caller.run(false, (conn, afterCommit) -> {
            TopicStore.Stored stored = engine.topicStore.find(conn, topic);
            if (stored == null) {
                return 0;
            }
            TaskStore.Effect effect = engine.completing(conn, engine.tasks.cancelPending(conn, stored, identifier));
            afterCommit.accept(() -> engine.announce(effect.topics()));
            return effect.tasks();
        });
    }

    <S> int signal(CallerTx caller, SignalRef<S> signal, String identifier, @Nullable S value) {
        String topic = Objects.requireNonNull(signal, "signal").topic().name();
        EngineSupport.validateNoNul(Objects.requireNonNull(identifier, "identifier"), "identifier");
        String stored = Signals.encode(signal, value != null ? codec(topic, signal.valueType()) : null, value);
        return caller.run(false, (conn, afterCommit) -> {
            TopicStore.Stored found = engine.topicStore.find(conn, topic);
            if (found == null) {
                return 0;
            }
            if (!found.replaceable()) {
                throw new IllegalArgumentException(
                    EngineDiagnostics.nonReplaceableTopic(topic, "signals", engine.registeredTopicOptions(topic)).renderPlain());
            }
            TaskStore.Effect effect = engine.tasks.signal(conn, found.id(), identifier, signal.name(), stored);
            afterCommit.accept(() -> engine.announce(effect.topics()));
            return effect.tasks();
        });
    }
}

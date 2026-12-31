package io.github.khopland.varde.junit;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * A {@link Task} made in a test, for calling a handler directly with no database.
 *
 * <pre>{@code
 * var task = TestTask.of("order-1", order1).withContext(BillingConsumer.class, billing);
 * assertThat(task.run(handler)).isEqualTo(Decision.success());
 * }</pre>
 *
 * <p>Use {@link #run(TaskHandler)} or {@link #run(TopicHandler)} to invoke a handler with this task
 * bound in {@link TopicScope}, so {@link Decision#next} and {@link TopicScope#current()} work as
 * they do in the engine.
 *
 * <p>Each task gets an id of its own unless {@link #withId} sets one. The {@code with...}
 * methods return a copy. The task records what a handler does to it: the hooks it registered with
 * {@link #onCommit}, which {@link #runCommitHooks} runs on a connection of the test's choosing,
 * the downstream tasks staged with {@link #push}, and deadline extensions.
 *
 * @param <T> payload type
 */
public final class TestTask<T> implements Task<T> {

    private static final AtomicLong IDS = new AtomicLong();
    /** Of a task that was made without one. */
    private static final String DEFAULT_TOPIC = "test";
    /** Of a task that was made without any. */
    private static final PayloadCodecs DEFAULT_CODECS = PayloadCodecs.builtIn();

    /** What the task comes from, and how far it has come. */
    private record Origin(
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Long revivedFrom,
        @Nullable Long batchId,
        @Nullable BatchSummary batchSummary,
        @Nullable Instant scheduledFor,
        @Nullable String idempotencyKey,
        @Nullable String cursor,
        Map<String, Optional<Object>> onceResults,
        Map<String, TaskExport.OnceResult> exportedOnce,
        Map<String, Signal<?>> signals,
        Map<String, TaskExport.ExportedSignal> exportedSignals
    ) {
        static final Origin NONE = new Origin(null, null, null, null, null, null, null, null,
            Map.of(), Map.of(), Map.of(), Map.of());
    }

    private final long id;
    private final String topic;
    private final String identifier;
    private final @Nullable T payload;
    private final Map<String, String> headers;
    private final int failures;
    private final int claimToken;
    private final Instant createdAt;
    private final Origin origin;
    private final InstantSource clock;
    private final Map<Class<?>, Object> contexts;
    private final PayloadCodecs codecs;

    private final List<CommitHook> commitHooks = new CopyOnWriteArrayList<>();
    private final List<TaskDraft<?>> stagedPushes = new CopyOnWriteArrayList<>();
    private final AtomicReference<Instant> deadline;
    private final AtomicReference<@Nullable TaskProgress> progress = new AtomicReference<>();
    private final Map<String, Optional<Object>> onceResults;
    private final Map<String, TaskExport.OnceResult> pendingExportedOnce;
    private final Set<String> runningSteps = ConcurrentHashMap.newKeySet();
    private volatile boolean cancelRequested;
    private volatile boolean shuttingDown;
    private volatile boolean committing;
    private volatile boolean completed;
    private volatile @Nullable String savedCursor;
    private volatile @Nullable String outcomeStep;

    private TestTask(
        long id,
        String topic,
        String identifier,
        @Nullable T payload,
        Map<String, String> headers,
        int failures,
        int claimToken,
        Instant createdAt,
        Origin origin,
        Instant deadline,
        InstantSource clock,
        Map<Class<?>, Object> contexts,
        PayloadCodecs codecs
    ) {
        this.id = id;
        this.topic = topic;
        this.identifier = identifier;
        this.payload = payload;
        this.headers = Map.copyOf(headers);
        this.failures = failures;
        this.claimToken = claimToken;
        this.createdAt = createdAt;
        this.origin = origin;
        this.onceResults = new ConcurrentHashMap<>(origin.onceResults);
        this.pendingExportedOnce = new ConcurrentHashMap<>(origin.exportedOnce);
        this.deadline = new AtomicReference<>(deadline);
        this.clock = clock;
        this.contexts = Map.copyOf(contexts);
        this.codecs = codecs;
    }

    /** A task on topic {@code "test"}. */
    public static <T> TestTask<T> of(String identifier, @Nullable T payload) {
        Instant now = InstantSource.system().instant();
        return new TestTask<>(
            IDS.incrementAndGet(), DEFAULT_TOPIC, Objects.requireNonNull(identifier, "identifier"), payload,
            Map.of(), 0, 1, now, Origin.NONE, now.plus(TopicOptions.DEFAULT_BATCH_DEADLINE),
            InstantSource.system(), Map.of(), DEFAULT_CODECS);
    }

    /** A task on this topic. */
    public static <T> TestTask<T> of(TopicRef<T> topic, String identifier, @Nullable T payload) {
        return of(identifier, payload).withTopic(Objects.requireNonNull(topic, "topic").name());
    }

    /**
     * Like {@link #of(String, Object)}, but encodes {@code payload} with {@code codec} and decodes it back first.
     * Catches serialization bugs (missing Jackson annotations, polymorphic types, precision loss) without a database.
     */
    public static <T> TestTask<T> encoded(PayloadCodec<T> codec, String identifier, @Nullable T payload) {
        Objects.requireNonNull(codec, "codec");
        T roundTripped = payload != null ? codec.decode(codec.encode(payload), codec.contentType()) : null;
        return of(identifier, roundTripped);
    }

    /** Like {@link #encoded(PayloadCodec, String, Object)}, on this topic. */
    public static <T> TestTask<T> encoded(
        TopicRef<T> topic,
        PayloadCodec<T> codec,
        String identifier,
        @Nullable T payload
    ) {
        Objects.requireNonNull(topic, "topic");
        return encoded(codec, identifier, payload).withTopic(topic.name());
    }

    /**
     * Like {@link #of(TopicRef, String, Object)}, but resolves a {@link PayloadCodec} for the topic's payload type
     * from {@code codecs} (falling back to {@link PayloadCodecs#builtIn()}, as the engine does) and round-trips
     * {@code payload} through it.
     */
    public static <T> TestTask<T> encoded(
        TopicRef<T> topic,
        PayloadCodecs codecs,
        String identifier,
        @Nullable T payload
    ) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(codecs, "codecs");
        return encoded(topic, resolveCodec(codecs, topic.name(), topic.payloadType()), identifier, payload).withCodecs(codecs);
    }

    /**
     * Hydrates a {@link TestTask} from a {@link TaskExport} bundle exported via {@code VardeAdmin.exportTask(...)},
     * restoring payload, headers, {@code cursor}, saved {@code once} results, {@code signals}, {@code scheduledFor},
     * {@code batchId}/{@code batchSummary}, {@code idempotencyKey}, and attempt/failure counts.
     *
     * <p>Saved {@link #once} results and {@link #signal} values are lazily decoded with {@code codecs} (falling back
     * to {@link PayloadCodecs#builtIn()}) when the handler calls {@code task.once(...)} or {@code task.signal(...)},
     * so steps that already completed in production are not re-executed.
     */
    public static <T> TestTask<T> fromExport(TaskExport export, PayloadCodecs codecs, TopicRef<T> topic) {
        Objects.requireNonNull(export, "export");
        Objects.requireNonNull(codecs, "codecs");
        Objects.requireNonNull(topic, "topic");
        if (!export.topic().equals(topic.name())) {
            throw new IllegalArgumentException(
                "TaskExport is for topic '" + export.topic() + "', not '" + topic.name() + "'");
        }
        PayloadCodec<T> payloadCodec = resolveCodec(codecs, topic.name(), topic.payloadType());
        return fromExportInternal(export, payloadCodec, codecs);
    }

    /** Hydrates a {@link TestTask} from exported JSON; see {@link #fromExport(TaskExport, PayloadCodecs, TopicRef)}. */
    public static <T> TestTask<T> fromExport(String json, PayloadCodecs codecs, TopicRef<T> topic) {
        return fromExport(TaskExport.fromJson(json), codecs, topic);
    }

    /** Hydrates a {@link TestTask} from an exported JSON file; see {@link #fromExport(TaskExport, PayloadCodecs, TopicRef)}. */
    public static <T> TestTask<T> fromExport(Path file, PayloadCodecs codecs, TopicRef<T> topic) throws IOException {
        return fromExport(TaskExport.fromFile(file), codecs, topic);
    }

    /** {@link #fromExport(TaskExport, PayloadCodecs, TopicRef)} using {@link PayloadCodecs#builtIn()}. */
    public static <T> TestTask<T> fromExport(TaskExport export, TopicRef<T> topic) {
        return fromExport(export, DEFAULT_CODECS, topic);
    }

    /** {@link #fromExport(String, PayloadCodecs, TopicRef)} using {@link PayloadCodecs#builtIn()}. */
    public static <T> TestTask<T> fromExport(String json, TopicRef<T> topic) {
        return fromExport(TaskExport.fromJson(json), DEFAULT_CODECS, topic);
    }

    /** {@link #fromExport(Path, PayloadCodecs, TopicRef)} using {@link PayloadCodecs#builtIn()}. */
    public static <T> TestTask<T> fromExport(Path file, TopicRef<T> topic) throws IOException {
        return fromExport(TaskExport.fromFile(file), DEFAULT_CODECS, topic);
    }

    /**
     * Hydrates a {@link TestTask} from {@code export} using an explicit {@link PayloadCodec} for the task payload
     * and {@link PayloadCodecs#builtIn()} for saved {@code once} and {@code signal} values.
     */
    public static <T> TestTask<T> fromExport(TaskExport export, PayloadCodec<T> codec) {
        Objects.requireNonNull(export, "export");
        Objects.requireNonNull(codec, "codec");
        return fromExportInternal(export, codec, DEFAULT_CODECS);
    }

    private static <T> TestTask<T> fromExportInternal(
        TaskExport export, PayloadCodec<T> payloadCodec, PayloadCodecs codecs
    ) {
        TaskExport.EncodedValue rawPayload = export.payload();
        @Nullable T decoded = rawPayload != null
            ? payloadCodec.decode(rawPayload.decodeBytes(), rawPayload.contentType())
            : null;
        Instant now = InstantSource.system().instant();
        Origin origin = new Origin(
            export.parentId(),
            export.rootId(),
            export.revivedFrom(),
            export.batchId(),
            export.batchSummary(),
            export.scheduledFor(),
            export.idempotencyKey(),
            export.cursor(),
            Map.of(),
            export.once(),
            Map.of(),
            export.signals()
        );
        return new TestTask<>(
            export.taskId(),
            export.topic(),
            export.identifier(),
            decoded,
            export.headers(),
            export.failures(),
            Math.max(1, export.claims()),
            export.createdAt(),
            origin,
            now.plus(TopicOptions.DEFAULT_BATCH_DEADLINE),
            InstantSource.system(),
            Map.of(),
            codecs
        );
    }

    @SuppressWarnings("unchecked")
    private static <R> @Nullable PayloadCodec<R> findCodec(PayloadCodecs codecs, String topic, TypeRef<R> type) {
        PayloadCodec<?> codec = codecs.codecFor(topic, type);
        return (PayloadCodec<R>) (codec != null ? codec : PayloadCodecs.builtIn().codecFor(topic, type));
    }

    private static <R> PayloadCodec<R> resolveCodec(PayloadCodecs codecs, String topic, TypeRef<R> type) {
        PayloadCodec<R> codec = findCodec(codecs, topic, type);
        if (codec == null) {
            throw new IllegalStateException("No PayloadCodec registered for " + type + " on topic '" + topic + "'");
        }
        return codec;
    }

    public TestTask<T> withId(long id) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, origin, deadline.get(), clock, contexts, codecs);
    }

    public TestTask<T> withTopic(String topic) {
        return new TestTask<>(id, Objects.requireNonNull(topic, "topic"), identifier, payload, headers,
            failures, claimToken, createdAt, origin, deadline.get(), clock, contexts, codecs);
    }

    /** Returns a copy with a different payload (handy when overriding a redacted or exported payload). */
    public TestTask<T> withPayload(@Nullable T payload) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, origin, deadline.get(), clock, contexts, codecs);
    }

    public TestTask<T> withHeaders(Map<String, String> headers) {
        return new TestTask<>(id, topic, identifier, payload, Objects.requireNonNull(headers, "headers"),
            failures, claimToken, createdAt, origin, deadline.get(), clock, contexts, codecs);
    }

    public TestTask<T> withHeader(String name, String value) {
        Map<String, String> next = new HashMap<>(headers);
        next.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(value, "value"));
        return withHeaders(next);
    }

    public <V> TestTask<T> withHeader(HeaderKey<V> key, V value) {
        return withHeader(key.name(), key.encode(value));
    }

    /** Returns a copy without the named header. */
    public TestTask<T> withoutHeader(String name) {
        Objects.requireNonNull(name, "name");
        if (!headers.containsKey(name)) {
            return this;
        }
        Map<String, String> next = new HashMap<>(headers);
        next.remove(name);
        return withHeaders(next);
    }

    /** As if the task had failed this many times before; the claim token follows. */
    public TestTask<T> withFailures(int failures) {
        if (failures < 0) {
            throw new IllegalArgumentException("failures must be >= 0");
        }
        return new TestTask<>(id, topic, identifier, payload, headers, failures, failures + 1,
            createdAt, origin, deadline.get(), clock, contexts, codecs);
    }

    /** Sets the claim token explicitly without altering {@link #failures()}. */
    public TestTask<T> withClaimToken(int claimToken) {
        if (claimToken < 1) {
            throw new IllegalArgumentException("claimToken must be >= 1");
        }
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, origin, deadline.get(), clock, contexts, codecs);
    }

    public TestTask<T> withCreatedAt(Instant createdAt) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            Objects.requireNonNull(createdAt, "createdAt"), origin, deadline.get(), clock, contexts, codecs);
    }

    public TestTask<T> withLineage(@Nullable Long parentId, @Nullable Long rootId) {
        return withOrigin(new Origin(parentId, rootId, origin.revivedFrom, origin.batchId, origin.batchSummary,
            origin.scheduledFor, origin.idempotencyKey, origin.cursor, origin.onceResults, origin.exportedOnce,
            origin.signals, origin.exportedSignals));
    }

    /** As if the task had been revived from the dead letter with this id. */
    public TestTask<T> withRevivedFrom(@Nullable Long revivedFrom) {
        return withOrigin(new Origin(origin.parentId, origin.rootId, revivedFrom, origin.batchId, origin.batchSummary,
            origin.scheduledFor, origin.idempotencyKey, origin.cursor, origin.onceResults, origin.exportedOnce,
            origin.signals, origin.exportedSignals));
    }

    /** As if the task were a member of this batch. */
    public TestTask<T> withBatchId(@Nullable Long batchId) {
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, batchId, origin.batchSummary,
            origin.scheduledFor, origin.idempotencyKey, origin.cursor, origin.onceResults, origin.exportedOnce,
            origin.signals, origin.exportedSignals));
    }

    /** As if the task were the {@code onComplete} task of a batch that ended like this. */
    public TestTask<T> withBatchSummary(@Nullable BatchSummary batchSummary) {
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, origin.batchId, batchSummary,
            origin.scheduledFor, origin.idempotencyKey, origin.cursor, origin.onceResults, origin.exportedOnce,
            origin.signals, origin.exportedSignals));
    }

    /** As if a schedule had pushed the task for this time. */
    public TestTask<T> withScheduledFor(@Nullable Instant scheduledFor) {
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, origin.batchId, origin.batchSummary,
            scheduledFor, origin.idempotencyKey, origin.cursor, origin.onceResults, origin.exportedOnce,
            origin.signals, origin.exportedSignals));
    }

    /** Sets an explicit {@link #idempotencyKey()}, or {@code null} to compute the default from topic, id and createdAt. */
    public TestTask<T> withIdempotencyKey(@Nullable String idempotencyKey) {
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, origin.batchId, origin.batchSummary,
            origin.scheduledFor, idempotencyKey, origin.cursor, origin.onceResults, origin.exportedOnce,
            origin.signals, origin.exportedSignals));
    }

    /** As if an earlier attempt had saved this cursor. */
    public TestTask<T> withCursor(@Nullable String cursor) {
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, origin.batchId, origin.batchSummary,
            origin.scheduledFor, origin.idempotencyKey, cursor, origin.onceResults, origin.exportedOnce,
            origin.signals, origin.exportedSignals));
    }

    /** As if an earlier attempt had run this step of {@link #once} and got {@code result}. */
    public TestTask<T> withOnce(String step, @Nullable Object result) {
        Objects.requireNonNull(step, "step");
        Map<String, Optional<Object>> next = new LinkedHashMap<>(origin.onceResults);
        next.put(step, Optional.ofNullable(result));
        Map<String, TaskExport.OnceResult> nextExported = new LinkedHashMap<>(origin.exportedOnce);
        nextExported.remove(step);
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, origin.batchId, origin.batchSummary,
            origin.scheduledFor, origin.idempotencyKey, origin.cursor, next, nextExported,
            origin.signals, origin.exportedSignals));
    }

    /** Clears a saved {@link #once} step so the next run re-executes it. */
    public TestTask<T> withoutOnce(String step) {
        Objects.requireNonNull(step, "step");
        Map<String, Optional<Object>> next = new LinkedHashMap<>(origin.onceResults);
        next.remove(step);
        Map<String, TaskExport.OnceResult> nextExported = new LinkedHashMap<>(origin.exportedOnce);
        nextExported.remove(step);
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, origin.batchId, origin.batchSummary,
            origin.scheduledFor, origin.idempotencyKey, origin.cursor, next, nextExported,
            origin.signals, origin.exportedSignals));
    }

    /** Clears all saved {@link #once} steps so every step executes fresh. */
    public TestTask<T> withoutAllOnce() {
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, origin.batchId, origin.batchSummary,
            origin.scheduledFor, origin.idempotencyKey, origin.cursor, Map.of(), Map.of(),
            origin.signals, origin.exportedSignals));
    }

    /** As if this signal had come. */
    public <S> TestTask<T> withSignal(SignalRef<S> signal, @Nullable S value) {
        return withSignal(signal, new Signal.Received<>(value));
    }

    /** As if the task had waited for this signal until the timeout. */
    public TestTask<T> withTimedOut(SignalRef<?> signal) {
        return withSignal(signal, new Signal.TimedOut<>());
    }

    /** Clears a received or timed-out signal so {@link #signal(SignalRef)} returns {@link Signal.NotYet}. */
    public TestTask<T> withoutSignal(SignalRef<?> signal) {
        return withoutSignal(Objects.requireNonNull(signal, "signal").name());
    }

    /** Clears the named signal so {@link #signal(SignalRef)} returns {@link Signal.NotYet}. */
    public TestTask<T> withoutSignal(String signalName) {
        Objects.requireNonNull(signalName, "signalName");
        Map<String, Signal<?>> next = new HashMap<>(origin.signals);
        next.remove(signalName);
        Map<String, TaskExport.ExportedSignal> nextExported = new LinkedHashMap<>(origin.exportedSignals);
        nextExported.remove(signalName);
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, origin.batchId, origin.batchSummary,
            origin.scheduledFor, origin.idempotencyKey, origin.cursor, origin.onceResults, origin.exportedOnce,
            next, nextExported));
    }

    /** Clears all signals so every signal returns {@link Signal.NotYet}. */
    public TestTask<T> withoutAllSignals() {
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, origin.batchId, origin.batchSummary,
            origin.scheduledFor, origin.idempotencyKey, origin.cursor, origin.onceResults, origin.exportedOnce,
            Map.of(), Map.of()));
    }

    private TestTask<T> withSignal(SignalRef<?> signal, Signal<?> state) {
        String name = Objects.requireNonNull(signal, "signal").name();
        Map<String, Signal<?>> next = new HashMap<>(origin.signals);
        next.put(name, state);
        Map<String, TaskExport.ExportedSignal> nextExported = new LinkedHashMap<>(origin.exportedSignals);
        nextExported.remove(name);
        return withOrigin(new Origin(origin.parentId, origin.rootId, origin.revivedFrom, origin.batchId, origin.batchSummary,
            origin.scheduledFor, origin.idempotencyKey, origin.cursor, origin.onceResults, origin.exportedOnce,
            next, nextExported));
    }

    private TestTask<T> withOrigin(Origin origin) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, origin, deadline.get(), clock, contexts, codecs);
    }

    public TestTask<T> withDeadline(Instant deadline) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, origin, Objects.requireNonNull(deadline, "deadline"), clock, contexts, codecs);
    }

    /**
     * The clock {@link #extendDeadline} measures from (the system clock by default). Pass a fixed or
     * movable clock to make deadline-extension assertions independent of real time.
     */
    public TestTask<T> withClock(InstantSource clock) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, origin, deadline.get(), Objects.requireNonNull(clock, "clock"), contexts, codecs);
    }

    /**
     * Sets the {@link PayloadCodecs} of the application, which read exported {@link #once} and {@link #signal} values, and
     * write and read back what a step of {@link #once} gives.
     */
    public TestTask<T> withCodecs(PayloadCodecs codecs) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, origin, deadline.get(), clock, contexts, Objects.requireNonNull(codecs, "codecs"));
    }

    /** Binds a batch context instance retrievable via {@link #context(Class)} and {@link #findContext(Class)}. */
    public <C> TestTask<T> withContext(Class<? super C> type, C context) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(context, "context");
        Map<Class<?>, Object> next = new HashMap<>(contexts);
        next.put(type, context);
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, origin, deadline.get(), clock, next, codecs);
    }

    /** Makes {@link #isCancelRequested()} true, as an operator's cancel would. */
    public void requestCancel() {
        cancelRequested = true;
    }

    /** Makes {@link #isShuttingDown()} true, as if the node had begun to shut down. */
    public void requestShutdown() {
        shuttingDown = true;
    }

    /** What the handler last gave to {@link #saveCursor}, or null. */
    public @Nullable String savedCursor() {
        return savedCursor;
    }

    /** Whether the handler called {@link #complete}. */
    public boolean isCompleted() {
        return completed;
    }

    /**
     * Runs {@code handler} with this task bound in {@link TopicScope}, so {@link Decision#next},
     * {@link TopicScope#current()}, and {@link TopicScope#requireCurrent()} work as they do in the engine.
     */
    public Decision run(TaskHandler<T> handler) throws Exception {
        Objects.requireNonNull(handler, "handler");
        return TopicScope.call(this, () -> handler.handle(this));
    }

    /**
     * Runs {@code handler} with this task bound in {@link TopicScope}, so {@link Decision#next},
     * {@link TopicScope#current()}, and {@link TopicScope#requireCurrent()} work as they do in the engine.
     */
    public Decision run(TopicHandler<T> handler) throws Exception {
        Objects.requireNonNull(handler, "handler");
        return run(handler::handle);
    }

    /** The hooks registered with {@link #onCommit}, in order. */
    public List<CommitHook> commitHooks() {
        return List.copyOf(commitHooks);
    }

    /**
     * Runs the registered hooks on this connection, in order, with this task bound in {@link TopicScope}
     * and {@link TopicScope#afterCompletion} callbacks invoked with {@code true} on normal return or
     * {@code false} if a hook throws.
     */
    public void runCommitHooks(Connection connection) throws SQLException {
        Objects.requireNonNull(connection, "connection");
        List<Consumer<Boolean>> completions = new ArrayList<>();
        Throwable failure = null;
        committing = true;
        try {
            TopicScope.<@Nullable Void, SQLException>callWithCompletions(completions, () -> {
                TopicScope.run(this, () -> TopicScope.callWithoutStaging("while a commit hook runs", () -> {
                    for (CommitHook hook : commitHooks) {
                        hook.onCommit(connection);
                    }
                    return null;
                }));
                return null;
            });
        } catch (Throwable t) {
            failure = t;
            throw t;
        } finally {
            committing = false;
            if (failure != null) {
                runCompletions(completions, false, failure);
            }
        }
        runCompletions(completions, true, null);
    }

    private static void runCompletions(
        List<Consumer<Boolean>> completions, boolean committed, @Nullable Throwable failure
    ) {
        Throwable completionFailure = failure;
        for (Consumer<Boolean> completion : completions) {
            try {
                completion.accept(committed);
            } catch (Throwable t) {
                if (completionFailure != null) {
                    completionFailure.addSuppressed(t);
                } else {
                    completionFailure = t;
                }
            }
        }
        if (failure == null && completionFailure != null) {
            if (completionFailure instanceof Error e) {
                throw e;
            }
            throw (RuntimeException) completionFailure;
        }
    }

    /** All downstream task drafts staged via {@link #push} / {@link #pushAll}, in order. */
    public List<TaskDraft<?>> stagedPushes() {
        return List.copyOf(stagedPushes);
    }

    /** Downstream task drafts staged for the given topic, in order. */
    @SuppressWarnings("unchecked")
    public <C> List<TaskDraft<C>> stagedPushes(TopicRef<C> targetTopic) {
        String topicName = Objects.requireNonNull(targetTopic, "targetTopic").name();
        List<TaskDraft<C>> matching = new ArrayList<>();
        for (TaskDraft<?> draft : stagedPushes) {
            if (draft.topicName().equals(topicName)) {
                matching.add((TaskDraft<C>) draft);
            }
        }
        return List.copyOf(matching);
    }

    /** Downstream task drafts staged for the named topic, in order. */
    public List<TaskDraft<?>> stagedPushes(String targetTopicName) {
        Objects.requireNonNull(targetTopicName, "targetTopicName");
        List<TaskDraft<?>> matching = new ArrayList<>();
        for (TaskDraft<?> draft : stagedPushes) {
            if (draft.topicName().equals(targetTopicName)) {
                matching.add(draft);
            }
        }
        return List.copyOf(matching);
    }

    @Override
    public long id() {
        return id;
    }

    @Override
    public String topic() {
        return topic;
    }

    @Override
    public String identifier() {
        return identifier;
    }

    @Override
    public String idempotencyKey() {
        return origin.idempotencyKey != null ? origin.idempotencyKey : Task.super.idempotencyKey();
    }

    @Override
    public @Nullable Long parentId() {
        return origin.parentId;
    }

    @Override
    public @Nullable Long rootId() {
        return origin.rootId;
    }

    @Override
    public @Nullable Long revivedFrom() {
        return origin.revivedFrom;
    }

    @Override
    public @Nullable Long batchId() {
        return origin.batchId;
    }

    @Override
    public @Nullable BatchSummary batchSummary() {
        return origin.batchSummary;
    }

    @Override
    public @Nullable Instant scheduledFor() {
        return origin.scheduledFor;
    }

    @Override
    public int claimToken() {
        return claimToken;
    }

    @Override
    public int failures() {
        return failures;
    }

    @Override
    public @Nullable T payload() {
        return payload;
    }

    @Override
    public Map<String, String> headers() {
        return headers;
    }

    @Override
    public Instant createdAt() {
        return createdAt;
    }

    @Override
    public boolean isCancelRequested() {
        return cancelRequested;
    }

    @Override
    public boolean isShuttingDown() {
        return shuttingDown;
    }

    @Override
    public @Nullable String cursor() {
        return origin.cursor;
    }

    /** Keeps the cursor for {@link #savedCursor()}. Hooks and staged pushes stay, for the test to look at. */
    @Override
    public void saveCursor(String cursor) {
        if (Objects.requireNonNull(cursor, "cursor").indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Postgres can't store the character 0 in a cursor");
        }
        checkMaySave("saveCursor");
        savedCursor = cursor;
    }

    /**
     * Only remembers it for {@link #isCompleted()}, and needs no transaction. Hooks and staged pushes stay, for the test to look at.
     * As in the engine, nothing can be staged or saved after it.
     */
    @Override
    public void complete() {
        checkMaySave("complete");
        completed = true;
    }

    private void checkMaySave(String method) {
        String refusal = TopicScope.stagingRefusal();
        if (refusal != null) {
            throw new IllegalStateException("task." + method + " can't be called " + refusal);
        }
        checkNotCompleted(method);
    }

    private void checkNotCompleted(String method) {
        if (completed) {
            throw new IllegalStateException("task." + method + " can't be called after task.complete(), which has to come last");
        }
    }

    /**
     * {@link Signal.NotYet}, unless {@link #withSignal}, {@link #withTimedOut}, or {@link #fromExport} says
     * otherwise. Exported signals are decoded with {@code codecs} on first read. As in the engine, a signal of another topic
     * is refused, unless this task is on topic {@code "test"}, as one made without a topic is.
     */
    @Override
    @SuppressWarnings("unchecked") // put there with a ref of this name
    public <S> Signal<S> signal(SignalRef<S> signal) {
        Objects.requireNonNull(signal, "signal");
        if (!topic.equals(DEFAULT_TOPIC) && !signal.topic().name().equals(topic)) {
            throw new IllegalArgumentException("The signal '" + signal.name() + "' is one of topic '" + signal.topic().name()
                + "', so a task of topic '" + topic + "' never gets it");
        }
        Signal<?> state = origin.signals.get(signal.name());
        if (state != null) {
            return (Signal<S>) state;
        }
        TaskExport.ExportedSignal exported = origin.exportedSignals.get(signal.name());
        if (exported == null) {
            return new Signal.NotYet<>();
        }
        if (exported.status() == TaskExport.SignalStatus.TIMED_OUT) {
            return new Signal.TimedOut<>();
        }
        TaskExport.EncodedValue value = exported.value();
        if (value == null) {
            return new Signal.Received<>(null);
        }
        PayloadCodec<S> codec = resolveCodec(codecs, topic, signal.valueType());
        try {
            return new Signal.Received<>(codec.decode(value.decodeBytes(), value.contentType()));
        } catch (RuntimeException e) {
            throw new VardeException("The exported task has signal '" + signal.name()
                + "', but its value can't be read as " + signal.valueType(), e);
        }
    }

    /**
     * Runs the action and keeps its result for {@link #onceResults}, unless {@link #withOnce}, {@link #fromExport},
     * or an earlier call has one. Exported step results are lazily decoded with {@code codecs} on first access.
     *
     * <p>As in the engine, the result is written with the codec of {@code type}, and a later call gets what the codec reads back.
     * So a result that can't be stored fails the test, and a type that none of the codecs of {@link #withCodecs} knows is refused.
     * Without {@code withCodecs}, a result of such a type is kept as it is.
     */
    @Override
    @SuppressWarnings({"unchecked", "NullAway", "ReferenceEquality"}) // the test says what the step gave, which may be null
    public <R extends @Nullable Object, X extends Throwable> R once(
        String step, TypeRef<R> type, ScopedValue.CallableOp<? extends R, X> action
    ) throws X {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(action, "action");
        if (Objects.requireNonNull(step, "step").isBlank() || step.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("The name of a step must not be blank or have the character 0");
        }
        checkMaySave("once");
        Optional<Object> earlier = onceResults.get(step);
        if (earlier != null) {
            return (R) earlier.orElse(null);
        }
        TaskExport.OnceResult exported = pendingExportedOnce.get(step);
        if (exported != null) {
            R decoded = decodeExportedOnce(step, type, exported);
            onceResults.put(step, Optional.ofNullable(decoded));
            pendingExportedOnce.remove(step);
            return decoded;
        }
        PayloadCodec<R> codec = codecs == DEFAULT_CODECS ? findCodec(codecs, topic, type) : resolveCodec(codecs, topic, type);
        if (!runningSteps.add(step)) {
            throw new IllegalStateException("The step '" + step + "' runs already, on another thread or around this one");
        }
        try {
            R result = action.call();
            checkMaySave("once");
            onceResults.put(step, Optional.ofNullable(codec == null || result == null ? result : readBack(step, type, codec, result)));
            return result;
        } finally {
            runningSteps.remove(step);
        }
    }

    private static <R> @Nullable R readBack(String step, TypeRef<R> type, PayloadCodec<R> codec, R result) {
        byte[] stored = codec.encode(result);
        try {
            return codec.decode(stored, codec.contentType());
        } catch (RuntimeException e) {
            throw new VardeException("The step '" + step + "' ran, but its result can't be read back as " + type
                + ", which fails the next attempt", e);
        }
    }

    @SuppressWarnings("NullAway")
    private <R extends @Nullable Object> R decodeExportedOnce(
        String step, TypeRef<R> type, TaskExport.OnceResult exported
    ) {
        TaskExport.EncodedValue value = exported.value();
        if (value == null) {
            return null;
        }
        PayloadCodec<R> codec = resolveCodec(codecs, topic, type);
        try {
            return codec.decode(value.decodeBytes(), value.contentType());
        } catch (RuntimeException e) {
            throw new VardeException("The exported step '" + step + "' ran in production, but its result can't be read as "
                + type + ". Call withoutOnce(\"" + step + "\") to re-run it", e);
        }
    }

    /** The steps of {@link #once} that have a result, with the ones from {@link #withOnce}. An empty one was null. */
    public Map<String, Optional<Object>> onceResults() {
        return Map.copyOf(onceResults);
    }

    @Override
    public <C> Optional<C> findContext(Class<C> type) {
        Objects.requireNonNull(type, "type");
        Object ctx = contexts.get(type);
        return ctx != null ? Optional.of(type.cast(ctx)) : Optional.empty();
    }

    @Override
    public Instant deadline() {
        return deadline.get();
    }

    @Override
    public Instant extendDeadline(Duration atLeast) {
        Objects.requireNonNull(atLeast, "atLeast");
        if (atLeast.isNegative()) {
            throw new IllegalArgumentException("atLeast must be >= 0");
        }
        Instant wanted = clock.instant().plus(atLeast);
        return deadline.updateAndGet(cur -> wanted.isAfter(cur) ? wanted : cur);
    }

    /** Keeps the progress for {@link #progress()}, timed by {@link #withClock(InstantSource) the clock}. */
    @Override
    public void reportProgress(int percent, @Nullable String detail) {
        progress.set(new TaskProgress(percent, detail, clock.instant()));
    }

    @Override
    public @Nullable TaskProgress progress() {
        return progress.get();
    }

    @Override
    public void onCommit(CommitHook hook) {
        if (committing) { // also on a thread that the hook started, which knows nothing of the scope
            throw new IllegalStateException("task.onCommit can't be called while a commit hook runs");
        }
        checkMaySave("onCommit");
        Objects.requireNonNull(hook, "hook");
        TopicScope.Context context = TopicScope.capture(); // as the engine does: the hook has the headers and MDC from here
        commitHooks.add(connection -> context.<@Nullable Void, SQLException>call(() -> {
            hook.onCommit(connection);
            return null;
        }));
    }

    @Override
    public <C> void push(TaskDraft<C> draft) {
        Objects.requireNonNull(draft, "draft");
        checkMayPush();
        stagedPushes.add(draft);
    }

    @Override
    public <C> void pushAll(List<TaskDraft<C>> drafts) {
        Objects.requireNonNull(drafts, "drafts");
        if (drafts.isEmpty()) {
            return;
        }
        List<TaskDraft<C>> copy = List.copyOf(drafts);
        String firstTopic = copy.getFirst().topicName();
        for (int i = 1; i < copy.size(); i++) {
            if (!copy.get(i).topicName().equals(firstTopic)) {
                throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
            }
        }
        checkMayPush();
        stagedPushes.addAll(copy);
    }

    private void checkMayPush() {
        if (!committing) { // the test may run the hooks at any time
            checkNotCompleted("push");
        }
    }

    @Override
    public void recordOutcomeStep(String stepName) {
        this.outcomeStep = Objects.requireNonNull(stepName, "stepName");
    }

    /** The pipeline step name recorded for a non-success outcome, or {@code null} if none was recorded. */
    public @Nullable String outcomeStep() {
        return outcomeStep;
    }

    @Override
    public String toString() {
        return "TestTask[id=" + id + ", topic=" + topic + ", identifier=" + identifier + "]";
    }
}

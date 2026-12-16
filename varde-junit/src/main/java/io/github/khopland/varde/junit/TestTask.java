package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

import org.jspecify.annotations.Nullable;

/**
 * A {@link Task} made in a test, for calling a handler directly with no database.
 *
 * <pre>{@code
 * var task = TestTask.of("order-1", order1).withContext(BillingConsumer.class, billing);
 * assertThat(handler.handle(task)).isEqualTo(Decision.success());
 * }</pre>
 *
 * <p>Each task gets an id of its own unless {@link #withId} sets one. The {@code with...}
 * methods return a copy. The task records what a handler does to it: the hooks it registered with
 * {@link #onCommit}, which {@link #runCommitHooks} runs on a connection of the test's choosing,
 * the downstream tasks staged with {@link #push}, deadline extensions, and the last progress it
 * reported.
 *
 * @param <T> payload type
 */
public final class TestTask<T> implements Task<T> {

    private static final AtomicLong IDS = new AtomicLong();

    private final long id;
    private final String topic;
    private final String identifier;
    private final @Nullable T payload;
    private final Map<String, String> headers;
    private final int failures;
    private final int claimToken;
    private final Instant createdAt;
    private final @Nullable Long parentId;
    private final @Nullable Long rootId;
    private final InstantSource clock;
    private final Map<Class<?>, Object> contexts;

    private final List<CommitHook> commitHooks = new CopyOnWriteArrayList<>();
    private final List<TaskDraft<?>> stagedPushes = new CopyOnWriteArrayList<>();
    private final List<BatchDraft> stagedBatches = new CopyOnWriteArrayList<>();
    private final AtomicReference<Instant> deadline;
    private volatile boolean cancelRequested;
    private volatile @Nullable Integer progress;
    private volatile @Nullable String progressMessage;

    private TestTask(
        long id,
        String topic,
        String identifier,
        @Nullable T payload,
        Map<String, String> headers,
        int failures,
        int claimToken,
        Instant createdAt,
        @Nullable Long parentId,
        @Nullable Long rootId,
        Instant deadline,
        InstantSource clock,
        Map<Class<?>, Object> contexts
    ) {
        this.id = id;
        this.topic = topic;
        this.identifier = identifier;
        this.payload = payload;
        this.headers = Map.copyOf(headers);
        this.failures = failures;
        this.claimToken = claimToken;
        this.createdAt = createdAt;
        this.parentId = parentId;
        this.rootId = rootId;
        this.deadline = new AtomicReference<>(deadline);
        this.clock = clock;
        this.contexts = Map.copyOf(contexts);
    }

    /** A task on topic {@code "test"}. */
    public static <T> TestTask<T> of(String identifier, @Nullable T payload) {
        Instant now = InstantSource.system().instant();
        return new TestTask<>(
            IDS.incrementAndGet(), "test", Objects.requireNonNull(identifier, "identifier"), payload,
            Map.of(), 0, 1, now, null, null, now.plus(TopicOptions.DEFAULT_BATCH_DEADLINE),
            InstantSource.system(), Map.of());
    }

    /** A task on this topic. */
    public static <T> TestTask<T> of(TopicRef<T> topic, String identifier, @Nullable T payload) {
        return of(identifier, payload).withTopic(Objects.requireNonNull(topic, "topic").name());
    }

    public TestTask<T> withId(long id) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, parentId, rootId, deadline.get(), clock, contexts);
    }

    public TestTask<T> withTopic(String topic) {
        return new TestTask<>(id, Objects.requireNonNull(topic, "topic"), identifier, payload, headers,
            failures, claimToken, createdAt, parentId, rootId, deadline.get(), clock, contexts);
    }

    public TestTask<T> withHeaders(Map<String, String> headers) {
        return new TestTask<>(id, topic, identifier, payload, Objects.requireNonNull(headers, "headers"),
            failures, claimToken, createdAt, parentId, rootId, deadline.get(), clock, contexts);
    }

    /** As if the task had failed this many times before; the claim token follows. */
    public TestTask<T> withFailures(int failures) {
        if (failures < 0) {
            throw new IllegalArgumentException("failures must be >= 0");
        }
        return new TestTask<>(id, topic, identifier, payload, headers, failures, failures + 1,
            createdAt, parentId, rootId, deadline.get(), clock, contexts);
    }

    public TestTask<T> withCreatedAt(Instant createdAt) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            Objects.requireNonNull(createdAt, "createdAt"), parentId, rootId, deadline.get(), clock, contexts);
    }

    public TestTask<T> withLineage(@Nullable Long parentId, @Nullable Long rootId) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, parentId, rootId, deadline.get(), clock, contexts);
    }

    public TestTask<T> withDeadline(Instant deadline) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, parentId, rootId, Objects.requireNonNull(deadline, "deadline"), clock, contexts);
    }

    /**
     * The clock {@link #extendDeadline} measures from (the system clock by default). Pass a fixed or
     * movable clock to make deadline-extension assertions independent of real time.
     */
    public TestTask<T> withClock(InstantSource clock) {
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, parentId, rootId, deadline.get(), Objects.requireNonNull(clock, "clock"), contexts);
    }

    /** Binds a batch context instance retrievable via {@link #context(Class)} and {@link #findContext(Class)}. */
    public <C> TestTask<T> withContext(Class<? super C> type, C context) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(context, "context");
        Map<Class<?>, Object> next = new HashMap<>(contexts);
        next.put(type, context);
        return new TestTask<>(id, topic, identifier, payload, headers, failures, claimToken,
            createdAt, parentId, rootId, deadline.get(), clock, next);
    }

    /** Makes {@link #isCancelRequested()} true, as an operator's cancel would. */
    public void requestCancel() {
        cancelRequested = true;
    }

    /** The hooks registered with {@link #onCommit}, in order. */
    public List<CommitHook> commitHooks() {
        return List.copyOf(commitHooks);
    }

    /** Runs the registered hooks on this connection, in order, as completion would. */
    public void runCommitHooks(Connection connection) throws SQLException {
        Objects.requireNonNull(connection, "connection");
        for (CommitHook hook : commitHooks) {
            hook.onCommit(connection);
        }
    }

    /** All downstream task drafts staged via {@link #push} / {@link #pushAll}, in order. */
    public List<TaskDraft<?>> stagedPushes() {
        return List.copyOf(stagedPushes);
    }

    /** Fan-in batches staged via {@link #pushBatch}, in order. */
    public List<BatchDraft> stagedBatches() {
        return List.copyOf(stagedBatches);
    }

    /** Downstream task drafts staged for the given topic, in order. */
    @SuppressWarnings("unchecked")
    public <C> List<TaskDraft<C>> stagedPushes(TopicRef<C> targetTopic) {
        Objects.requireNonNull(targetTopic, "targetTopic");
        List<TaskDraft<C>> matching = new ArrayList<>();
        for (TaskDraft<?> draft : stagedPushes) {
            if (draft.topic().name().equals(targetTopic.name())) {
                matching.add((TaskDraft<C>) draft);
            }
        }
        return List.copyOf(matching);
    }

    /** The last progress reported, or null if none was. */
    public @Nullable Integer progress() {
        return progress;
    }

    /** The message of the last progress reported, or null. */
    public @Nullable String progressMessage() {
        return progressMessage;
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
    public @Nullable Long parentId() {
        return parentId;
    }

    @Override
    public @Nullable Long rootId() {
        return rootId;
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
    public <C> Optional<C> findContext(Class<C> type) {
        Objects.requireNonNull(type, "type");
        Object ctx = contexts.get(type);
        return ctx != null ? Optional.of(type.cast(ctx)) : Optional.empty();
    }

    @Override
    public void reportProgress(int percent, @Nullable String message) {
        if (percent < 0 || percent > 100) {
            throw new IllegalArgumentException("percent must be within 0..100");
        }
        progress = percent;
        progressMessage = message;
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

    @Override
    public void onCommit(CommitHook hook) {
        commitHooks.add(Objects.requireNonNull(hook, "hook"));
    }

    @Override
    public void pushBatch(BatchDraft batch) {
        stagedBatches.add(Objects.requireNonNull(batch, "batch"));
    }

    @Override
    public <C> void push(TaskDraft<C> draft) {
        stagedPushes.add(Objects.requireNonNull(draft, "draft"));
    }

    @Override
    public <C> void pushAll(List<TaskDraft<C>> drafts) {
        Objects.requireNonNull(drafts, "drafts");
        if (drafts.isEmpty()) {
            return;
        }
        List<TaskDraft<C>> copy = List.copyOf(drafts);
        String firstTopic = copy.getFirst().topic().name();
        for (int i = 1; i < copy.size(); i++) {
            if (!copy.get(i).topic().name().equals(firstTopic)) {
                throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
            }
        }
        stagedPushes.addAll(copy);
    }

    @Override
    public String toString() {
        return "TestTask[id=" + id + ", topic=" + topic + ", identifier=" + identifier + "]";
    }
}

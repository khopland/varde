package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicRef;

import org.jspecify.annotations.Nullable;

/**
 * A {@link Task} made in a test, for calling a handler, a
 * {@link io.github.khopland.varde.steps.Pipeline} or one of its steps with no database.
 *
 * <pre>{@code
 * var tasks = List.of(TestTask.of("order-1", order1), TestTask.of("order-2", order2));
 * var result = pipeline.run(tasks);
 * assertThat(result.decision(tasks.get(1))).isEqualTo(Decision.filtered("no customer"));
 * }</pre>
 *
 * <p>Each task gets an id of its own unless {@link #withId} sets one. The {@code with...}
 * methods return a copy. The task records what a handler does to it: the hooks it registered with
 * {@link #onCommit}, which {@link #runCommitHooks} runs on a connection of the test's choosing,
 * and the last progress it reported.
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
    private final @Nullable String groupKey;
    private final int failures;
    private final int claimToken;
    private final Instant createdAt;

    private final List<CommitHook> commitHooks = new CopyOnWriteArrayList<>();
    private volatile boolean cancelRequested;
    private volatile @Nullable Integer progress;
    private volatile @Nullable String progressMessage;

    private TestTask(
        long id,
        String topic,
        String identifier,
        @Nullable T payload,
        Map<String, String> headers,
        @Nullable String groupKey,
        int failures,
        int claimToken,
        Instant createdAt
    ) {
        this.id = id;
        this.topic = topic;
        this.identifier = identifier;
        this.payload = payload;
        this.headers = Map.copyOf(headers);
        this.groupKey = groupKey;
        this.failures = failures;
        this.claimToken = claimToken;
        this.createdAt = createdAt;
    }

    /** A task on topic {@code "test"}. */
    public static <T> TestTask<T> of(String identifier, @Nullable T payload) {
        return new TestTask<>(
            IDS.incrementAndGet(), "test", Objects.requireNonNull(identifier, "identifier"), payload,
            Map.of(), null, 0, 1, Instant.now());
    }

    /** A task on this topic. */
    public static <T> TestTask<T> of(TopicRef<T> topic, String identifier, @Nullable T payload) {
        return of(identifier, payload).withTopic(Objects.requireNonNull(topic, "topic").name());
    }

    public TestTask<T> withId(long id) {
        return new TestTask<>(id, topic, identifier, payload, headers, groupKey, failures, claimToken, createdAt);
    }

    public TestTask<T> withTopic(String topic) {
        return new TestTask<>(id, Objects.requireNonNull(topic, "topic"), identifier, payload, headers, groupKey,
            failures, claimToken, createdAt);
    }

    public TestTask<T> withHeaders(Map<String, String> headers) {
        return new TestTask<>(id, topic, identifier, payload, Objects.requireNonNull(headers, "headers"), groupKey,
            failures, claimToken, createdAt);
    }

    public TestTask<T> withGroupKey(@Nullable String groupKey) {
        return new TestTask<>(id, topic, identifier, payload, headers, groupKey, failures, claimToken, createdAt);
    }

    /** As if the task had failed this many times before; the claim token follows. */
    public TestTask<T> withFailures(int failures) {
        if (failures < 0) {
            throw new IllegalArgumentException("failures must be >= 0");
        }
        return new TestTask<>(id, topic, identifier, payload, headers, groupKey, failures, failures + 1, createdAt);
    }

    public TestTask<T> withCreatedAt(Instant createdAt) {
        return new TestTask<>(id, topic, identifier, payload, headers, groupKey, failures, claimToken,
            Objects.requireNonNull(createdAt, "createdAt"));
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
    public int claimToken() {
        return claimToken;
    }

    @Override
    public int failures() {
        return failures;
    }

    @Override
    public @Nullable String groupKey() {
        return groupKey;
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
    public void reportProgress(int percent, @Nullable String message) {
        if (percent < 0 || percent > 100) {
            throw new IllegalArgumentException("percent must be within 0..100");
        }
        progress = percent;
        progressMessage = message;
    }

    @Override
    public void onCommit(CommitHook hook) {
        commitHooks.add(Objects.requireNonNull(hook, "hook"));
    }

    @Override
    public String toString() {
        return "TestTask[id=" + id + ", topic=" + topic + ", identifier=" + identifier + "]";
    }
}

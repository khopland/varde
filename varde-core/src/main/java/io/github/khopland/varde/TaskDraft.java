package io.github.khopland.varde;

import io.github.khopland.varde.extension.SpecResolver;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * A task to enqueue, built via {@link Builder}.
 *
 * <p>Some options contradict each other: {@code dedupKey} with {@code COALESCE}, {@code REPLACE}, or
 * {@code REPLACE_WAITING} (each is its own answer to "what if such a task is already waiting?"), {@code suspended} with
 * {@code COALESCE} (later pushes could not merge into a suspended task), and a {@code batch} with {@code dedupKey} or
 * any insertion other than {@code APPEND}.
 *
 * @param <T> payload type
 * @param dedupWindow how long {@code dedupKey} stays taken after this task's push, whether or not the task has finished
 *     by then; {@code null} when the key only deduplicates against queued and running tasks. See
 *     {@link Builder#dedupKey(String, Duration)}
 * @param suspended true when the task is inserted directly into {@link VardeAdmin.QueueState#SUSPENDED}
 * @param suspendReason optional reason recorded when {@code suspended} is true
 * @param batchId the batch this task joins, or {@code null}. See {@link Builder#batch(long)}
 * @param fairnessKey the key an {@link Ordering#FAIR} topic shares its workers by, if it is not the identifier;
 *     {@code null} otherwise. See {@link Builder#fairnessKey(String)}
 */
public record TaskDraft<T>(
    String topicName,
    TypeRef<T> payloadType,
    String identifier,
    @Nullable T payload,
    Insertion insertion,
    short priority,
    @Nullable String dedupKey,
    @Nullable Duration dedupWindow,
    @Nullable Duration delay,
    @Nullable Instant runAt,
    @Nullable Duration ttl,
    Map<String, String> headers,
    boolean suspended,
    @Nullable String suspendReason,
    @Nullable Long batchId,
    @Nullable String fairnessKey
) {

    public TaskDraft {
        Checks.notBlank(topicName, "topicName");
        Objects.requireNonNull(payloadType, "payloadType");
        Checks.notBlank(identifier, "identifier");
        String conflict = null;
        if (dedupKey != null && insertion != Insertion.APPEND) {
            conflict = "dedupKey cannot be combined with " + insertion;
        } else if (suspended && insertion == Insertion.COALESCE) {
            conflict = "A suspended task cannot be pushed with COALESCE";
        } else if (batchId != null && (dedupKey != null || insertion != Insertion.APPEND)) {
            conflict = "A batch member must be a plain append, without dedupKey, COALESCE, REPLACE or REPLACE_WAITING";
        }
        if (conflict != null) {
            throw new IllegalArgumentException(conflict + " (topic '" + topicName + "', identifier '" + identifier + "')");
        }
        headers = headers.isEmpty() ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    public static <T> TaskDraft<T> of(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        return builder(topic, identifier).payload(payload).build();
    }

    public static TaskDraft<Void> of(Class<? extends KeyTopicSpec> topic, String identifier) {
        return builder(topic, identifier).build();
    }

    public static <T> Builder<T> builder(Class<? extends TopicSpec<T>> topic, String identifier) {
        SpecResolver.TopicDescriptor<T> desc = SpecResolver.resolveTopic(topic);
        return new Builder<>(desc.name(), desc.payloadType(), identifier);
    }

    public static <T> TaskDraft<T> of(TopicRef<T> topic, String identifier, @Nullable T payload) {
        return builder(topic, identifier).payload(payload).build();
    }

    public static TaskDraft<Void> of(TopicRef<Void> topic, String identifier) {
        return builder(topic, identifier).build();
    }

    public static <T> Builder<T> builder(TopicRef<T> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        return new Builder<>(topic.name(), topic.payloadType(), identifier);
    }

    /** Internal/SPI factory for companion modules ({@code varde-feed}, {@code varde-workflow}). */
    public static <T> TaskDraft<T> ofInternal(
        String topicName,
        TypeRef<T> payloadType,
        String identifier,
        @Nullable T payload
    ) {
        return builderInternal(topicName, payloadType, identifier).payload(payload).build();
    }

    /** Internal/SPI builder factory for companion modules ({@code varde-feed}, {@code varde-workflow}). */
    public static <T> Builder<T> builderInternal(String topicName, TypeRef<T> payloadType, String identifier) {
        return new Builder<>(topicName, payloadType, identifier);
    }

    public boolean sameTopic(TaskDraft<?> other) {
        return topicName.equals(other.topicName) && payloadType.equals(other.payloadType);
    }

    /**
     * A builder pre-filled with this draft's values, for producing a modified copy (for example in a
     * {@link io.github.khopland.varde.extension.PushInterceptor}).
     */
    public Builder<T> toBuilder() {
        Builder<T> b = new Builder<>(topicName, payloadType, identifier);
        b.payload = payload;
        b.insertion = insertion;
        b.priority = priority;
        b.dedupKey = dedupKey;
        b.dedupWindow = dedupWindow;
        b.delay = delay;
        b.runAt = runAt;
        b.ttl = ttl;
        b.headers.putAll(headers);
        b.suspended = suspended;
        b.suspendReason = suspendReason;
        b.batchId = batchId;
        b.fairnessKey = fairnessKey;
        return b;
    }

    /** Leaves out the payload and the headers, which may hold secrets. */
    @Override
    public String toString() {
        return "TaskDraft[topic=" + topicName + ", identifier=" + identifier + ", insertion=" + insertion + "]";
    }

    public static final class Builder<T> extends DraftOptions<T, Builder<T>> {
        private Builder(String topicName, TypeRef<T> payloadType, String identifier) {
            super(topicName, payloadType, identifier);
        }

        /** Replaces the task's identifier (for example in a {@link io.github.khopland.varde.extension.PushInterceptor}). */
        public Builder<T> identifier(String identifier) {
            this.identifier = identifier;
            return this;
        }

        public Builder<T> coalesce() {
            return insertion(Insertion.COALESCE);
        }

        public Builder<T> replace() {
            return insertion(Insertion.REPLACE);
        }
    }
}

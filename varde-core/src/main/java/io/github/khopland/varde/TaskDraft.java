package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Immutable specification of a task to enqueue, built via {@link Builder}.
 *
 * @param <T> payload type
 */
public final class TaskDraft<T> {

    private final String topicName;
    private final TypeRef<T> payloadType;
    private final String identifier;
    private final @Nullable T payload;
    private final Insertion insertion;
    private final short priority;
    private final @Nullable String dedupKey;
    private final @Nullable Duration dedupWindow;
    private final @Nullable Duration delay;
    private final @Nullable Instant runAt;
    private final @Nullable Duration ttl;
    private final Map<String, String> headers;
    private final boolean suspended;
    private final @Nullable String suspendReason;
    private final @Nullable Long batchId;
    private final @Nullable String fairnessKey;

    private TaskDraft(Builder<T> b) {
        this.topicName = b.topicName;
        this.payloadType = b.payloadType;
        this.identifier = b.identifier;
        this.payload = b.payload;
        this.insertion = b.insertion;
        this.priority = b.priority;
        this.dedupKey = b.dedupKey;
        this.dedupWindow = b.dedupWindow;
        this.delay = b.delay;
        this.runAt = b.runAt;
        this.ttl = b.ttl;
        this.headers = b.headers.isEmpty() ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(b.headers));
        this.suspended = b.suspended;
        this.suspendReason = b.suspendReason;
        this.batchId = b.batchId;
        this.fairnessKey = b.fairnessKey;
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

    public String topicName() {
        return topicName;
    }

    public TypeRef<T> payloadType() {
        return payloadType;
    }

    public boolean sameTopic(TaskDraft<?> other) {
        Objects.requireNonNull(other, "other");
        return topicName.equals(other.topicName) && payloadType.equals(other.payloadType);
    }

    public String identifier() {
        return identifier;
    }

    public @Nullable T payload() {
        return payload;
    }

    public Insertion insertion() {
        return insertion;
    }

    public short priority() {
        return priority;
    }

    public @Nullable String dedupKey() {
        return dedupKey;
    }

    /**
     * How long {@link #dedupKey()} stays taken after this task's push, whether or not the task has finished by then;
     * {@code null} when the key only deduplicates against queued and running tasks. See
     * {@link Builder#dedupKey(String, Duration)}.
     */
    public @Nullable Duration dedupWindow() {
        return dedupWindow;
    }

    public @Nullable Duration delay() {
        return delay;
    }

    public @Nullable Instant runAt() {
        return runAt;
    }

    public @Nullable Duration ttl() {
        return ttl;
    }

    public Map<String, String> headers() {
        return headers;
    }

    /** True when the task should be inserted directly into {@link VardeAdmin.QueueState#SUSPENDED}. */
    public boolean suspended() {
        return suspended;
    }

    /** Optional reason recorded when {@link #suspended()} is {@code true}. */
    public @Nullable String suspendReason() {
        return suspendReason;
    }

    /** The batch this task joins, or {@code null}. See {@link Builder#batch(long)}. */
    public @Nullable Long batchId() {
        return batchId;
    }

    /**
     * The key an {@link Ordering#FAIR} topic shares its workers by, if it is not the identifier; {@code null}
     * otherwise. See {@link Builder#fairnessKey(String)}.
     */
    public @Nullable String fairnessKey() {
        return fairnessKey;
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

    public static final class Builder<T> {
        private final String topicName;
        private final TypeRef<T> payloadType;
        private String identifier;
        private @Nullable T payload;
        private Insertion insertion = Insertion.APPEND;
        private short priority = 0;
        private @Nullable String dedupKey;
        private @Nullable Duration dedupWindow;
        private @Nullable Duration delay;
        private @Nullable Instant runAt;
        private @Nullable Duration ttl;
        private final Map<String, String> headers = new LinkedHashMap<>();
        private boolean suspended;
        private @Nullable String suspendReason;
        private @Nullable Long batchId;
        private @Nullable String fairnessKey;

        private Builder(String topicName, TypeRef<T> payloadType, String identifier) {
            Objects.requireNonNull(topicName, "topicName");
            if (topicName.isBlank()) {
                throw new IllegalArgumentException("topicName must not be blank");
            }
            this.topicName = topicName;
            this.payloadType = Objects.requireNonNull(payloadType, "payloadType");
            this.identifier = validateIdentifier(identifier);
        }

        private static String validateIdentifier(String identifier) {
            Objects.requireNonNull(identifier, "identifier");
            if (identifier.isBlank()) {
                throw new IllegalArgumentException("identifier must not be blank");
            }
            return identifier;
        }

        /** Replaces the task's identifier (for example in a {@link io.github.khopland.varde.extension.PushInterceptor}). */
        public Builder<T> identifier(String identifier) {
            this.identifier = validateIdentifier(identifier);
            return this;
        }

        public Builder<T> payload(@Nullable T payload) {
            this.payload = payload;
            return this;
        }

        /** What to do about tasks of the same identifier that are already waiting (default {@link Insertion#APPEND}). */
        public Builder<T> insertion(Insertion insertion) {
            this.insertion = Objects.requireNonNull(insertion, "insertion");
            return this;
        }

        public Builder<T> coalesce() {
            this.insertion = Insertion.COALESCE;
            return this;
        }

        public Builder<T> replace() {
            this.insertion = Insertion.REPLACE;
            return this;
        }

        public Builder<T> priority(int priority) {
            if (priority < Short.MIN_VALUE || priority > Short.MAX_VALUE) {
                throw new IllegalArgumentException("priority out of smallint range: " + priority);
            }
            this.priority = (short) priority;
            return this;
        }

        /**
         * Drops this push while a task with the same key is queued or running on the topic: the push then returns
         * {@link PushResult.Status#DEDUPLICATED} with that task's id. Once the task has finished, the key is free
         * again. {@code null} clears the key (and any {@link #dedupKey(String, Duration) window}).
         */
        public Builder<T> dedupKey(@Nullable String dedupKey) {
            this.dedupKey = dedupKey;
            this.dedupWindow = null;
            return this;
        }

        /**
         * Drops every windowed push of the same key on the topic for {@code window} after this one, even once its task
         * has finished: at most one task per key and window is enqueued. A deduplicated push returns
         * {@link PushResult.Status#DEDUPLICATED} with the id of the task that took the window. While that task is
         * still queued or running, it also deduplicates pushes (windowed or plain {@link #dedupKey(String)}) after its
         * window has ended.
         *
         * <p>The window is claimed in the push's transaction: a push that rolls back leaves the key free. Windows
         * follow Varde's database clock, and housekeeping deletes ended ones.
         *
         * @throws IllegalArgumentException if {@code key} is blank or {@code window} is not positive
         */
        public Builder<T> dedupKey(String key, Duration window) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(window, "window");
            if (key.isBlank()) {
                throw new IllegalArgumentException("dedupKey must not be blank");
            }
            if (window.isZero() || window.isNegative()) {
                throw new IllegalArgumentException("dedupKey window must be > 0");
            }
            this.dedupKey = key;
            this.dedupWindow = window;
            return this;
        }

        public Builder<T> delay(Duration delay) {
            Objects.requireNonNull(delay, "delay");
            if (delay.isNegative()) {
                throw new IllegalArgumentException("delay must be >= 0");
            }
            this.delay = delay;
            this.runAt = null;
            return this;
        }

        public Builder<T> runAt(Instant runAt) {
            this.runAt = Objects.requireNonNull(runAt, "runAt");
            this.delay = null;
            return this;
        }

        public Builder<T> ttl(Duration ttl) {
            Objects.requireNonNull(ttl, "ttl");
            if (ttl.isZero() || ttl.isNegative()) {
                throw new IllegalArgumentException("ttl must be > 0");
            }
            this.ttl = ttl;
            return this;
        }

        public Builder<T> header(String key, String value) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(value, "value");
            this.headers.put(key, value);
            return this;
        }

        public Builder<T> headers(Map<String, String> headers) {
            Objects.requireNonNull(headers, "headers");
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                Objects.requireNonNull(entry.getKey(), "header key");
                Objects.requireNonNull(entry.getValue(), "header value");
            }
            this.headers.putAll(headers);
            return this;
        }

        /** Inserts this task directly in {@link VardeAdmin.QueueState#SUSPENDED} state. */
        public Builder<T> suspended() {
            this.suspended = true;
            this.suspendReason = null;
            return this;
        }

        /** Inserts this task directly in {@link VardeAdmin.QueueState#SUSPENDED} state with a reason. */
        public Builder<T> suspended(@Nullable String reason) {
            this.suspended = true;
            this.suspendReason = reason;
            return this;
        }

        /** Controls whether this task is inserted in {@link VardeAdmin.QueueState#SUSPENDED} state. */
        public Builder<T> suspended(boolean suspended, @Nullable String reason) {
            this.suspended = suspended;
            this.suspendReason = suspended ? reason : null;
            return this;
        }

        /**
         * Adds this task to the batch {@code batchId} (see {@link Varde#batches()}): the batch completes, and pushes
         * its {@code onComplete} task, once it is sealed and every member has finished. The push fails unless the
         * batch is open. A handler may also add follow-ups to its own task's batch ({@link Task#batchId()}) after the
         * batch was sealed: the batch then waits for them as well.
         *
         * <p>Batch members are plain appends: a draft with a batch cannot use {@code dedupKey}, {@code COALESCE},
         * {@code REPLACE} or {@code REPLACE_WAITING}.
         */
        public Builder<T> batch(long batchId) {
            if (batchId <= 0) {
                throw new IllegalArgumentException("batchId must be > 0");
            }
            this.batchId = batchId;
            return this;
        }

        /**
         * The key an {@link Ordering#FAIR} topic shares its workers by, such as a tenant id (default: the
         * identifier). Keys with fewer running tasks get a turn first, and
         * {@link TopicOptions.Builder#maxConcurrencyPerKey(Integer)} limits each key. Topics with another ordering
         * ignore it. {@code null} goes back to the identifier.
         */
        public Builder<T> fairnessKey(@Nullable String fairnessKey) {
            if (fairnessKey != null && fairnessKey.isBlank()) {
                throw new IllegalArgumentException("fairnessKey must not be blank");
            }
            this.fairnessKey = fairnessKey;
            return this;
        }

        /** Takes this task out of any batch set with {@link #batch(long)}. */
        public Builder<T> noBatch() {
            this.batchId = null;
            return this;
        }

        /**
         * Builds the draft.
         *
         * @throws IllegalArgumentException if the draft combines options that contradict each other:
         *     {@code dedupKey} with {@code COALESCE}, {@code REPLACE}, or {@code REPLACE_WAITING} (each is its own
         *     answer to "what if such a task is already waiting?"), or {@code suspended} with {@code COALESCE}
         *     (later pushes could not merge into a suspended task), or a {@code batch} with {@code dedupKey} or
         *     any insertion other than {@code APPEND}
         */
        public TaskDraft<T> build() {
            if (dedupKey != null && insertion != Insertion.APPEND) {
                throw new IllegalArgumentException("dedupKey cannot be combined with " + insertion
                    + " (topic '" + topicName + "', identifier '" + identifier + "')");
            }
            if (suspended && insertion == Insertion.COALESCE) {
                throw new IllegalArgumentException("A suspended task cannot be pushed with COALESCE"
                    + " (topic '" + topicName + "', identifier '" + identifier + "')");
            }
            if (batchId != null && (dedupKey != null || insertion != Insertion.APPEND)) {
                throw new IllegalArgumentException("A batch member must be a plain append, without dedupKey, "
                    + "COALESCE, REPLACE or REPLACE_WAITING (topic '" + topicName + "', identifier '" + identifier + "')");
            }
            return new TaskDraft<>(this);
        }
    }
}

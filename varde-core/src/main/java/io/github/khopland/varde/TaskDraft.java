package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.BinaryOperator;

import org.jspecify.annotations.Nullable;

/**
 * A task to enqueue, built via {@link Builder}.
 *
 * <p>Some options contradict each other: {@code dedupKey} with {@code COALESCE}, {@code REPLACE}, or
 * {@code REPLACE_WAITING} (each is its own answer to "what if such a task is already waiting?"), {@code suspended} with
 * {@code COALESCE} (later pushes could not merge into a suspended task), {@code debounce} with {@code delay},
 * {@code runAt}, {@code dedupKey}, {@code suspended}, {@code batch}, or any insertion other than {@code COALESCE}, and a
 * {@code batch} with {@code dedupKey} or any insertion other than {@code APPEND}.
 *
 * @param <T> payload type
 */
public final class TaskDraft<T> {

    private final String topicName;
    private final TypeRef<T> payloadType;
    private final String identifier;
    private final @Nullable T payload;
    private final Insertion insertion;
    private final @Nullable BinaryOperator<@Nullable T> coalesceMerge;
    private final short priority;
    private final @Nullable String dedupKey;
    private final @Nullable Duration dedupWindow;
    private final @Nullable Duration delay;
    private final @Nullable Instant runAt;
    private final @Nullable Duration debounceQuietPeriod;
    private final @Nullable Duration debounceMaxWait;
    private final @Nullable Duration ttl;
    private final Map<String, String> headers;
    private final boolean suspended;
    private final @Nullable String suspendReason;
    private final @Nullable Long batchId;
    private final @Nullable String fairnessKey;

    TaskDraft(
        String topicName,
        TypeRef<T> payloadType,
        String identifier,
        @Nullable T payload,
        Insertion insertion,
        @Nullable BinaryOperator<@Nullable T> coalesceMerge,
        short priority,
        @Nullable String dedupKey,
        @Nullable Duration dedupWindow,
        @Nullable Duration delay,
        @Nullable Instant runAt,
        @Nullable Duration debounceQuietPeriod,
        @Nullable Duration debounceMaxWait,
        @Nullable Duration ttl,
        Map<String, String> headers,
        boolean suspended,
        @Nullable String suspendReason,
        @Nullable Long batchId,
        @Nullable String fairnessKey
    ) {
        this.topicName = Checks.notBlank(topicName, "topicName");
        this.payloadType = Objects.requireNonNull(payloadType, "payloadType");
        this.identifier = Checks.notBlank(identifier, "identifier");
        this.payload = payload;
        this.insertion = Objects.requireNonNull(insertion, "insertion");
        this.coalesceMerge = coalesceMerge;
        this.priority = priority;
        this.dedupKey = dedupKey;
        this.dedupWindow = dedupWindow;
        this.delay = delay;
        this.runAt = runAt;
        if ((debounceQuietPeriod == null) != (debounceMaxWait == null)) {
            throw new IllegalArgumentException("debounceQuietPeriod and debounceMaxWait must both be set or both be null");
        }
        if (debounceQuietPeriod != null && debounceMaxWait != null) {
            Checks.positive(debounceQuietPeriod, "quietPeriod");
            Checks.positive(debounceMaxWait, "maxWait");
            if (debounceMaxWait.compareTo(debounceQuietPeriod) < 0) {
                throw new IllegalArgumentException(
                    "maxWait must be >= quietPeriod, got maxWait=" + debounceMaxWait + ", quietPeriod=" + debounceQuietPeriod);
            }
        }
        this.debounceQuietPeriod = debounceQuietPeriod;
        this.debounceMaxWait = debounceMaxWait;
        this.ttl = ttl;
        this.suspended = suspended;
        this.suspendReason = suspendReason;
        this.batchId = batchId;
        this.fairnessKey = fairnessKey;
        String conflict = null;
        if (debounceQuietPeriod != null) {
            if (dedupKey != null) {
                conflict = "dedupKey cannot be combined with debounce";
            } else if (suspended) {
                conflict = "A suspended task cannot be pushed with debounce";
            } else if (batchId != null) {
                conflict = "A batch member cannot be pushed with debounce";
            } else if (insertion != Insertion.COALESCE) {
                conflict = "debounce cannot be combined with " + insertion;
            } else if (delay != null) {
                conflict = "delay cannot be combined with debounce";
            } else if (runAt != null) {
                conflict = "runAt cannot be combined with debounce";
            }
        } else if (dedupKey != null && insertion != Insertion.APPEND) {
            conflict = "dedupKey cannot be combined with " + insertion;
        } else if (suspended && insertion == Insertion.COALESCE) {
            conflict = "A suspended task cannot be pushed with COALESCE";
        } else if (batchId != null && (dedupKey != null || insertion != Insertion.APPEND)) {
            conflict = "A batch member must be a plain append, without dedupKey, COALESCE, REPLACE or REPLACE_WAITING";
        }
        if (conflict == null && coalesceMerge != null) {
            if (dedupKey != null) {
                conflict = "dedupKey cannot be combined with coalesce merge";
            } else if (suspended) {
                conflict = "A suspended task cannot be pushed with coalesce merge";
            } else if (batchId != null) {
                conflict = "A batch member cannot be pushed with coalesce merge";
            } else if (insertion != Insertion.COALESCE) {
                conflict = "coalesce merge cannot be combined with " + insertion;
            }
        }
        if (conflict != null) {
            throw new IllegalArgumentException(conflict + " (topic '" + topicName + "', identifier '" + identifier + "')");
        }
        this.headers = headers.isEmpty() ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    public String topicName() {
        return topicName;
    }

    public TypeRef<T> payloadType() {
        return payloadType;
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

    /**
     * Optional payload merger invoked with {@code (existing, incoming)} when coalescing into a waiting,
     * never-claimed task ({@link Builder#coalesce(BinaryOperator)}), or {@code null} for last-write-wins
     * coalescing.
     */
    public @Nullable BinaryOperator<@Nullable T> coalesceMerge() {
        return coalesceMerge;
    }

    public short priority() {
        return priority;
    }

    public @Nullable String dedupKey() {
        return dedupKey;
    }

    /**
     * How long {@code dedupKey} stays taken after this task's push, whether or not the task has finished by then;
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

    /** Quiet period of a debounced push ({@link Builder#debounce(Duration, Duration)}), or {@code null}. */
    public @Nullable Duration debounceQuietPeriod() {
        return debounceQuietPeriod;
    }

    /** Maximum wait of a debounced push ({@link Builder#debounce(Duration, Duration)}), or {@code null}. */
    public @Nullable Duration debounceMaxWait() {
        return debounceMaxWait;
    }

    public @Nullable Duration ttl() {
        return ttl;
    }

    public Map<String, String> headers() {
        return headers;
    }

    /** True when the task is inserted directly into {@link VardeAdmin.QueueState#SUSPENDED}. */
    public boolean suspended() {
        return suspended;
    }

    /** Optional reason recorded when {@link #suspended()} is true. */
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

    /** Internal/SPI factory for companion modules. */
    public static <T> TaskDraft<T> ofInternal(
        String topicName,
        TypeRef<T> payloadType,
        String identifier,
        @Nullable T payload
    ) {
        return builderInternal(topicName, payloadType, identifier).payload(payload).build();
    }

    /** Internal/SPI builder factory for companion modules. */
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
        b.coalesceMerge = coalesceMerge;
        b.priority = priority;
        b.dedupKey = dedupKey;
        b.dedupWindow = dedupWindow;
        b.delay = delay;
        b.runAt = runAt;
        b.debounceQuietPeriod = debounceQuietPeriod;
        b.debounceMaxWait = debounceMaxWait;
        b.ttl = ttl;
        b.headers.putAll(headers);
        b.suspended = suspended;
        b.suspendReason = suspendReason;
        b.batchId = batchId;
        b.fairnessKey = fairnessKey;
        return b;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof TaskDraft<?> other
            && priority == other.priority
            && suspended == other.suspended
            && topicName.equals(other.topicName)
            && payloadType.equals(other.payloadType)
            && identifier.equals(other.identifier)
            && Objects.equals(payload, other.payload)
            && insertion == other.insertion
            && Objects.equals(coalesceMerge, other.coalesceMerge)
            && Objects.equals(dedupKey, other.dedupKey)
            && Objects.equals(dedupWindow, other.dedupWindow)
            && Objects.equals(delay, other.delay)
            && Objects.equals(runAt, other.runAt)
            && Objects.equals(debounceQuietPeriod, other.debounceQuietPeriod)
            && Objects.equals(debounceMaxWait, other.debounceMaxWait)
            && Objects.equals(ttl, other.ttl)
            && headers.equals(other.headers)
            && Objects.equals(suspendReason, other.suspendReason)
            && Objects.equals(batchId, other.batchId)
            && Objects.equals(fairnessKey, other.fairnessKey);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            topicName, payloadType, identifier, payload, insertion, coalesceMerge, priority, dedupKey, dedupWindow,
            delay, runAt, debounceQuietPeriod, debounceMaxWait, ttl, headers, suspended, suspendReason, batchId, fairnessKey
        );
    }

    /** Leaves out the payload and the headers, which may hold secrets. */
    @Override
    public String toString() {
        if (debounceQuietPeriod != null) {
            return "TaskDraft[topic=" + topicName + ", identifier=" + identifier + ", insertion=" + insertion
                + ", debounce=" + debounceQuietPeriod + "/" + debounceMaxWait + "]";
        }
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
            this.coalesceMerge = null;
            return insertion(Insertion.COALESCE);
        }

        /**
         * Sets {@link Insertion#COALESCE} with a custom payload merger. When a waiting, never-claimed
         * coalescable task for the same identifier already exists, Postgres locks that row, decodes its
         * payload, invokes {@code merge.apply(existing, incoming)}, and stores the merged payload. When
         * no such task is waiting, {@code incoming} is inserted directly without invoking {@code merge}.
         */
        public Builder<T> coalesce(BinaryOperator<@Nullable T> merge) {
            this.coalesceMerge = Objects.requireNonNull(merge, "merge");
            return insertion(Insertion.COALESCE);
        }

        public Builder<T> replace() {
            return insertion(Insertion.REPLACE);
        }
    }
}

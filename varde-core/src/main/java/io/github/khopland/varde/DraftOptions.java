package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.BinaryOperator;

import org.jspecify.annotations.Nullable;

/**
 * The options of a task to push, set through {@link TaskDraft.Builder} or a topic's {@link Topic.DraftBuilder}.
 *
 * @param <T> payload type
 * @param <SELF> the builder, for chaining
 */
abstract sealed class DraftOptions<T, SELF extends DraftOptions<T, SELF>> permits TaskDraft.Builder, Topic.DraftBuilder {

    private final String topicName;
    private final TypeRef<T> payloadType;
    String identifier;
    @Nullable T payload;
    Insertion insertion = Insertion.APPEND;
    @Nullable BinaryOperator<@Nullable T> coalesceMerge;
    short priority;
    @Nullable String dedupKey;
    @Nullable Duration dedupWindow;
    @Nullable Duration delay;
    @Nullable Instant runAt;
    @Nullable Duration debounceQuietPeriod;
    @Nullable Duration debounceMaxWait;
    @Nullable Duration ttl;
    final Map<String, String> headers = new LinkedHashMap<>();
    boolean suspended;
    @Nullable String suspendReason;
    @Nullable Long batchId;
    @Nullable String fairnessKey;

    DraftOptions(String topicName, TypeRef<T> payloadType, String identifier) {
        this.topicName = topicName;
        this.payloadType = payloadType;
        this.identifier = identifier;
    }

    @SuppressWarnings("unchecked")
    private SELF self() {
        return (SELF) this;
    }

    public SELF payload(@Nullable T payload) {
        this.payload = payload;
        return self();
    }

    /** What to do about tasks of the same identifier that are already waiting (default {@link Insertion#APPEND}). */
    public SELF insertion(Insertion insertion) {
        this.insertion = Objects.requireNonNull(insertion, "insertion");
        return self();
    }

    public SELF priority(int priority) {
        if (priority < Short.MIN_VALUE || priority > Short.MAX_VALUE) {
            throw new IllegalArgumentException("priority out of smallint range: " + priority);
        }
        this.priority = (short) priority;
        return self();
    }

    /**
     * Drops this push while a task with the same key is queued or running on the topic: the push then returns
     * {@link PushResult.Status#DEDUPLICATED} with that task's id. Once the task has finished, the key is free
     * again. {@code null} clears the key (and any {@link #dedupKey(String, Duration) window}).
     */
    public SELF dedupKey(@Nullable String dedupKey) {
        this.dedupKey = dedupKey;
        this.dedupWindow = null;
        return self();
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
    public SELF dedupKey(String key, Duration window) {
        this.dedupKey = Checks.notBlank(key, "dedupKey");
        this.dedupWindow = Checks.positive(window, "dedupKey window");
        return self();
    }

    public SELF delay(Duration delay) {
        this.delay = Checks.notNegative(delay, "delay");
        this.runAt = null;
        return self();
    }

    public SELF runAt(Instant runAt) {
        this.runAt = Objects.requireNonNull(runAt, "runAt");
        this.delay = null;
        return self();
    }

    /** Takes back {@link #delay} and {@link #runAt}, for example in a {@code PushInterceptor}: the task may run at once. */
    public SELF noDelay() {
        this.delay = null;
        this.runAt = null;
        return self();
    }

    /**
     * Trailing-edge debounce: merges into an existing never-claimed coalescable task for the same identifier if present,
     * sliding its {@code runAt} forward by {@code quietPeriod} from each push, capped at {@code maxWait} from the first
     * push that created the task. When no such task is waiting, enqueues one scheduled {@code quietPeriod} from now.
     *
     * <p>Once a worker claims the task, it stops absorbing new pushes: a push arriving while it runs enqueues a new
     * debounced task behind it.
     *
     * <p>Sets {@link #insertion(Insertion)} to {@link Insertion#COALESCE}. Cannot be combined with {@code delay},
     * {@code runAt}, {@code dedupKey}, {@code suspended}, {@code batch}, or another insertion mode.
     *
     * @param quietPeriod how long the key must stay quiet before running (must be positive)
     * @param maxWait maximum wait from the first push before running even under continuous pushes (must be
     *     {@code >= quietPeriod})
     * @throws NullPointerException if {@code quietPeriod} or {@code maxWait} is null
     * @throws IllegalArgumentException if {@code quietPeriod <= 0} or {@code maxWait < quietPeriod}
     */
    public SELF debounce(Duration quietPeriod, Duration maxWait) {
        Duration quiet = Checks.positive(quietPeriod, "quietPeriod");
        Duration max = Checks.positive(maxWait, "maxWait");
        if (max.compareTo(quiet) < 0) {
            throw new IllegalArgumentException(
                "maxWait must be >= quietPeriod, got maxWait=" + max + ", quietPeriod=" + quiet);
        }
        this.insertion = Insertion.COALESCE;
        this.debounceQuietPeriod = quiet;
        this.debounceMaxWait = max;
        return self();
    }

    /**
     * Takes back {@link #debounce}, and the merge for it: the task is appended and may run at once. Without a debounce, this
     * changes nothing. An {@link #insertion} that was set after the debounce stays.
     */
    public SELF noDebounce() {
        if (debounceQuietPeriod != null) {
            this.debounceQuietPeriod = null;
            this.debounceMaxWait = null;
            if (insertion == Insertion.COALESCE) {
                this.insertion = Insertion.APPEND;
                this.coalesceMerge = null;
            }
        }
        return self();
    }

    public SELF ttl(Duration ttl) {
        this.ttl = Checks.positive(ttl, "ttl");
        return self();
    }

    /** Takes back {@link #ttl}: the task never expires. */
    public SELF noTtl() {
        this.ttl = null;
        return self();
    }

    public SELF header(String key, String value) {
        this.headers.put(Objects.requireNonNull(key, "header key"), Objects.requireNonNull(value, "header value"));
        return self();
    }

    /** Sets a header by its key. */
    public <V> SELF header(HeaderKey<V> key, V value) {
        return header(Objects.requireNonNull(key, "key").name(), key.encode(value));
    }

    public SELF headers(Map<String, String> headers) {
        headers.forEach(this::header);
        return self();
    }

    /** Inserts this task directly in {@link VardeAdmin.QueueState#SUSPENDED} state. */
    public SELF suspended() {
        return suspended(true, null);
    }

    /** Inserts this task directly in {@link VardeAdmin.QueueState#SUSPENDED} state with a reason. */
    public SELF suspended(@Nullable String reason) {
        return suspended(true, reason);
    }

    /** Controls whether this task is inserted in {@link VardeAdmin.QueueState#SUSPENDED} state. */
    public SELF suspended(boolean suspended, @Nullable String reason) {
        this.suspended = suspended;
        this.suspendReason = suspended ? reason : null;
        return self();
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
    public SELF batch(long batchId) {
        Checks.atLeast(1, batchId, "batchId");
        this.batchId = batchId;
        return self();
    }

    /**
     * The key an {@link Ordering#FAIR} topic shares its workers by, such as a tenant id (default: the
     * identifier). Keys with fewer running tasks get a turn first, and
     * {@link TopicOptions.Builder#maxConcurrencyPerKey(Integer)} limits each key. Topics with another ordering
     * ignore it. {@code null} goes back to the identifier.
     */
    public SELF fairnessKey(@Nullable String fairnessKey) {
        this.fairnessKey = fairnessKey == null ? null : Checks.notBlank(fairnessKey, "fairnessKey");
        return self();
    }

    /** Takes this task out of any batch set with {@link #batch(long)}. */
    public SELF noBatch() {
        this.batchId = null;
        return self();
    }

    /**
     * Builds the draft.
     *
     * @throws IllegalArgumentException if the draft combines options that contradict each other, see {@link TaskDraft}
     */
    public TaskDraft<T> build() {
        return new TaskDraft<>(topicName, payloadType, identifier, payload, insertion, coalesceMerge, priority, dedupKey, dedupWindow,
            delay, runAt, debounceQuietPeriod, debounceMaxWait, ttl, headers, suspended, suspendReason, batchId, fairnessKey);
    }
}

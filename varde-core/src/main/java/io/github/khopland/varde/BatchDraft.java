package io.github.khopland.varde;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import org.jspecify.annotations.Nullable;

/**
 * A group of child tasks plus the callback task to run once every child has finished (fan-in).
 *
 * <pre>{@code
 * BatchDraft batch = BatchDraft.builder()
 *     .add(TaskDraft.of(RESIZE, "img-1", new Resize(1)))
 *     .add(TaskDraft.of(RESIZE, "img-2", new Resize(2)))
 *     .onCompleted(TaskDraft.of(PUBLISH, "album-7", new Publish(7)))
 *     .onExhausted(TaskDraft.of(ALERT, "album-7", new Alert(7)))
 *     .build();
 * BatchResult result = varde.pushBatch(batch);
 * }</pre>
 *
 * <p>A child counts as finished when it reaches an outcome: it succeeded, was filtered, cancelled,
 * expired, or dead-lettered. When the last child finishes, the batch gets one {@link Result} and
 * exactly one callback is released (see {@link Result} for the precedence). Callbacks without a
 * matching slot fall back to {@link Builder#onFinished}; if there is none, nothing runs. Callbacks
 * are normal tasks on their own topics. They are pushed with the batch, in the same transaction, and
 * held until the batch finishes, so they get a task id up front and can never be lost. The callbacks
 * that were not picked are deleted.
 *
 * <p>Each callback carries the batch id in the {@value #BATCH_ID_HEADER} header (read it with
 * {@link #batchId(Task)}), so its handler can read the counts with {@link VardeAdmin#batch(long)}.
 *
 * <p>Rules:
 * <ul>
 *   <li>Children and callbacks must use {@link Insertion#APPEND} and no {@code dedupKey}: a draft
 *       that merges into another task would make the count wrong.</li>
 *   <li>Callbacks take no {@code delay}, {@code runAt} or {@code ttl}: they run when the batch
 *       finishes.</li>
 *   <li>A dead-lettered child counts as failed. Reviving it before the batch finishes puts it back
 *       to pending; discarding it re-counts it as discarded. Once a batch has finished it never
 *       reopens, so a child revived later runs as a normal task.</li>
 *   <li>A batch with no children finishes at once as {@link Result#COMPLETED}.</li>
 * </ul>
 */
public final class BatchDraft {

    /** Header set on every callback task: the decimal batch id. */
    public static final String BATCH_ID_HEADER = "varde-batch-id";

    /** How a finished batch ended, which picks the callback. */
    public enum Result {
        /** Every child succeeded or was filtered. */
        COMPLETED,
        /** At least one child was dead-lettered or expired (checked first). */
        EXHAUSTED,
        /** No child failed, but at least one dead letter was discarded while the batch was open. */
        DISCARDED,
        /** No child failed or was discarded, but at least one was cancelled. */
        CANCELLED;

        /** Code stored in {@code varde.batch.result}. */
        public short code() {
            return switch (this) {
                case COMPLETED -> 1;
                case EXHAUSTED -> 2;
                case DISCARDED -> 3;
                case CANCELLED -> 4;
            };
        }

        public static Result fromCode(short code) {
            return switch (code) {
                case 1 -> COMPLETED;
                case 2 -> EXHAUSTED;
                case 3 -> DISCARDED;
                case 4 -> CANCELLED;
                default -> throw new IllegalArgumentException("Unknown batch result code: " + code);
            };
        }
    }

    private final List<TaskDraft<?>> children;
    private final @Nullable TaskDraft<?> onCompleted;
    private final @Nullable TaskDraft<?> onExhausted;
    private final @Nullable TaskDraft<?> onDiscarded;
    private final @Nullable TaskDraft<?> onCancelled;
    private final @Nullable TaskDraft<?> onFinished;

    private BatchDraft(Builder b) {
        this.children = List.copyOf(b.children);
        this.onCompleted = b.onCompleted;
        this.onExhausted = b.onExhausted;
        this.onDiscarded = b.onDiscarded;
        this.onCancelled = b.onCancelled;
        this.onFinished = b.onFinished;
    }

    public static Builder builder() {
        return new Builder();
    }

    public List<TaskDraft<?>> children() {
        return children;
    }

    /**
     * The callback released for {@code result}: its own slot if set, else {@link Builder#onFinished},
     * else null.
     */
    public @Nullable TaskDraft<?> callback(Result result) {
        TaskDraft<?> specific = switch (result) {
            case COMPLETED -> onCompleted;
            case EXHAUSTED -> onExhausted;
            case DISCARDED -> onDiscarded;
            case CANCELLED -> onCancelled;
        };
        return specific != null ? specific : onFinished;
    }

    /** The batch id of a callback task, or empty if {@code task} is not a batch callback. */
    public static OptionalLong batchId(Task<?> task) {
        String raw = task.headers().get(BATCH_ID_HEADER);
        if (raw == null) {
            return OptionalLong.empty();
        }
        try {
            return OptionalLong.of(Long.parseLong(raw));
        } catch (NumberFormatException e) {
            return OptionalLong.empty();
        }
    }

    public static final class Builder {
        private final List<TaskDraft<?>> children = new ArrayList<>();
        private @Nullable TaskDraft<?> onCompleted;
        private @Nullable TaskDraft<?> onExhausted;
        private @Nullable TaskDraft<?> onDiscarded;
        private @Nullable TaskDraft<?> onCancelled;
        private @Nullable TaskDraft<?> onFinished;

        private Builder() {}

        /** Adds a child. Children may target different topics. */
        public Builder add(TaskDraft<?> child) {
            children.add(checkChild(child));
            return this;
        }

        public Builder addAll(List<? extends TaskDraft<?>> drafts) {
            for (TaskDraft<?> d : Objects.requireNonNull(drafts, "drafts")) {
                add(d);
            }
            return this;
        }

        /** Runs when every child succeeded or was filtered. */
        public Builder onCompleted(TaskDraft<?> callback) {
            this.onCompleted = checkCallback(callback);
            return this;
        }

        /** Runs when at least one child was dead-lettered or expired. */
        public Builder onExhausted(TaskDraft<?> callback) {
            this.onExhausted = checkCallback(callback);
            return this;
        }

        /** Runs when no child failed but a dead-lettered child was discarded while the batch was open. */
        public Builder onDiscarded(TaskDraft<?> callback) {
            this.onDiscarded = checkCallback(callback);
            return this;
        }

        /** Runs when no child failed or was discarded but at least one was cancelled. */
        public Builder onCancelled(TaskDraft<?> callback) {
            this.onCancelled = checkCallback(callback);
            return this;
        }

        /** Runs for every result that has no callback of its own. */
        public Builder onFinished(TaskDraft<?> callback) {
            this.onFinished = checkCallback(callback);
            return this;
        }

        public BatchDraft build() {
            return new BatchDraft(this);
        }

        private static TaskDraft<?> checkChild(TaskDraft<?> d) {
            Objects.requireNonNull(d, "child");
            if (d.insertion() != Insertion.APPEND || d.dedupKey() != null) {
                throw new IllegalArgumentException(
                    "Batch children must use Insertion.APPEND without a dedupKey: " + d.identifier());
            }
            return d;
        }

        private static TaskDraft<?> checkCallback(TaskDraft<?> d) {
            Objects.requireNonNull(d, "callback");
            if (d.insertion() != Insertion.APPEND || d.dedupKey() != null) {
                throw new IllegalArgumentException(
                    "Batch callbacks must use Insertion.APPEND without a dedupKey: " + d.identifier());
            }
            if (d.delay() != null || d.runAt() != null || d.ttl() != null) {
                throw new IllegalArgumentException(
                    "Batch callbacks run when the batch finishes and take no delay, runAt or ttl: " + d.identifier());
            }
            if (d.headers().containsKey(BATCH_ID_HEADER)) {
                throw new IllegalArgumentException("Header '" + BATCH_ID_HEADER + "' is reserved for batch callbacks");
            }
            return d;
        }
    }
}

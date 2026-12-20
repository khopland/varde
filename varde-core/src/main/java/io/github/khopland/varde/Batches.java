package io.github.khopland.varde;

import java.util.List;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

/**
 * Fan-in batches: a group of tasks that pushes one {@code onComplete} task once all of them have finished, however
 * each one ended.
 *
 * <pre>{@code
 * long batch = varde.batches().create("import-2026-12")
 *     .onComplete(ImportDone.class, "import-2026-12", summaryPayload)
 *     .open();
 * for (List<TaskDraft<Row>> chunk : chunks) {
 *     varde.pushAll(chunk.stream().map(d -> d.toBuilder().batch(batch).build()).toList());
 * }
 * varde.batches().seal(batch); // onComplete runs once every row has finished
 * }</pre>
 *
 * <p>A batch is open until it is sealed: tasks may be added in as many pushes and transactions as needed. Once it is
 * sealed, only follow-ups that its own members push from their handlers may join, and the batch completes as soon as
 * no member is pending. Completing pushes the {@code onComplete} task exactly once, in the same transaction as the
 * outcome of the last member (or the seal); that task sees how the members ended in {@link Task#batchSummary()}.
 *
 * <p>Every method joins the active {@link TransactionBinding} transaction when there is one, and runs in its own
 * transaction otherwise; {@link Varde#on(java.sql.Connection)} gives batches bound to a connection.
 */
public interface Batches {

    /** Starts describing a new batch called {@code name} (a label for operators; batches are found by id). */
    Builder create(String name);

    /**
     * Seals an open batch: it takes no new members except follow-ups of its own, and completes once none is
     * pending, right away if none is.
     *
     * @return true if this call sealed the batch; false if it was already sealed, completed or cancelled
     * @throws IllegalArgumentException if there is no such batch
     */
    boolean seal(long batchId);

    /** The batch as it stands now; empty if there is no such batch (or it was pruned after completing). */
    Optional<BatchInfo> get(long batchId);

    /**
     * Cancels a batch that has not completed: it never pushes its {@code onComplete} task, its waiting members are
     * cancelled, and its running members are asked to stop ({@link Task#isCancelRequested()}).
     *
     * @return true if this call cancelled the batch; false if it had already completed or been cancelled, or does
     *     not exist
     */
    boolean cancel(long batchId);

    /**
     * Opens a batch called {@code name}, adds {@code drafts} to it and seals it, in one transaction: the one-shot
     * form of {@link #create}, a push per chunk with {@link TaskDraft.Builder#batch(long)}, and {@link #seal}.
     * Drafts may target any topics. An empty {@code drafts} completes the batch at once.
     *
     * @param onComplete the task to push once every draft has finished
     */
    <T> Pushed pushAll(String name, List<TaskDraft<T>> drafts, TaskDraft<?> onComplete);

    /** The result of {@link #pushAll}: the new batch and one result per draft, in order. */
    record Pushed(long batchId, List<PushResult> results) {
        public Pushed {
            results = List.copyOf(results);
        }
    }

    /** Describes a batch before {@link #open()} creates it. */
    interface Builder {

        /**
         * The task to push once the batch completes. It takes the identifier, payload and headers of the draft; a
         * draft with other options (a delay, TTL, priority, dedupKey, batch, suspension or another insertion) is
         * rejected. Without one, the batch completes without pushing anything.
         */
        Builder onComplete(TaskDraft<?> draft);

        /** Same as {@link #onComplete(TaskDraft)} for {@code TaskDraft.of(topic, identifier, payload)}. */
        default <C> Builder onComplete(Class<? extends TopicSpec<C>> topic, String identifier, @Nullable C payload) {
            return onComplete(TaskDraft.of(topic, identifier, payload));
        }

        /** Same as {@link #onComplete(TaskDraft)} for {@code TaskDraft.of(topic, identifier)}. */
        default Builder onComplete(Class<? extends KeyTopicSpec> topic, String identifier) {
            return onComplete(TaskDraft.of(topic, identifier));
        }

        /** Creates the batch, open, and returns its id for {@link TaskDraft.Builder#batch(long)}. */
        long open();
    }
}

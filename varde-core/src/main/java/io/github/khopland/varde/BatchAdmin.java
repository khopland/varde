package io.github.khopland.varde;

import java.util.List;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

/** Batches as an operator sees them, from {@link VardeAdmin#batches()}. {@link Varde#batches()} makes them. */
public interface BatchAdmin {

    /**
     * One page of batches, newest first. Pass {@code null} as {@code beforeBatchId} for the first page, then the last
     * returned {@link BatchInfo#batchId()} for the next.
     *
     * @param runningOnly only batches that are open or sealed
     */
    List<BatchInfo> list(boolean runningOnly, @Nullable Long beforeBatchId, int limit);

    /** One batch as it stands now; empty if there is no such batch (or it was pruned after finishing). */
    Optional<BatchInfo> get(long batchId);

    /**
     * The active ({@link BatchInfo.State#OPEN} or {@link BatchInfo.State#SEALED}) batch currently holding {@code key},
     * or empty if no active batch has that key.
     */
    Optional<BatchInfo> findByKey(String key);

    /** Same as {@link Batches#cancel(long)}. */
    boolean cancel(long batchId);

    /** Same as {@link Batches#cancelByKey(String)}. */
    boolean cancelByKey(String key);
}

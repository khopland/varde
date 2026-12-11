package io.github.khopland.varde;

import java.util.List;

/**
 * Result of {@link Varde#pushBatch}: the new batch id and one {@link PushResult} per child, in the
 * order the children were added.
 */
public record BatchResult(long batchId, List<PushResult> children) {
    public BatchResult {
        children = List.copyOf(children);
    }
}

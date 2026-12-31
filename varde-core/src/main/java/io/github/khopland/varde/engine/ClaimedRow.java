package io.github.khopland.varde.engine;

import java.time.Instant;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/** A task this node claimed, under the id {@code node}. {@code claimToken} counts its claims, and fences every write about it. */
@SuppressWarnings("ArrayRecordComponent")
record ClaimedRow(
    long taskId,
    long node,
    Instant createdAt,
    String identifier,
    int claimToken,
    int failures,
    short priority,
    String contentType,
    byte @Nullable [] payload,
    Map<String, String> headers,
    Map<String, String> systemMeta,
    @Nullable Long parentId,
    @Nullable Long rootId,
    @Nullable Long batchId,
    boolean lean,
    boolean cancelRequested
) {
    /** System meta key holding a FAIR task's fairness key when it is not the identifier. */
    static final String FAIRNESS_KEY = "fairness_key";

    ClaimedRow(
        long taskId, long node, Instant createdAt, String identifier, int claimToken, int failures, short priority,
        String contentType, byte @Nullable [] payload, Map<String, String> headers, Map<String, String> systemMeta,
        @Nullable Long parentId, @Nullable Long rootId, @Nullable Long batchId, boolean lean
    ) {
        this(taskId, node, createdAt, identifier, claimToken, failures, priority, contentType, payload, headers,
            systemMeta, parentId, rootId, batchId, lean, false);
    }

    TaskStore.Held claim() {
        return new TaskStore.Held(taskId, node, claimToken, createdAt);
    }

    /** This row without its encoded payload, for holding on to after the payload has been decoded. */
    ClaimedRow withoutPayload() {
        return payload == null ? this : new ClaimedRow(taskId, node, createdAt, identifier, claimToken, failures, priority,
            contentType, null, headers, systemMeta, parentId, rootId, batchId, lean, cancelRequested);
    }
}

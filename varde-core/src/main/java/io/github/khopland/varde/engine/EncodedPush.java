package io.github.khopland.varde.engine;

import io.github.khopland.varde.Insertion;
import java.time.Instant;
import org.jspecify.annotations.Nullable;

/** A task to push, its payload and headers encoded. */
@SuppressWarnings("ArrayRecordComponent")
record EncodedPush(
    String identifier,
    String contentType,
    byte @Nullable [] payload,
    @Nullable String headersJson,
    @Nullable String systemMetaJson,
    Insertion insertion,
    short priority,
    @Nullable String dedupKey,
    @Nullable Long dedupWindowMicros,
    @Nullable Instant runAt,
    @Nullable Long delayMicros,
    @Nullable Long ttlMicros,
    @Nullable Long parentId,
    @Nullable Long rootId,
    boolean suspended,
    @Nullable String suspendReason,
    @Nullable Long batchId,
    boolean batchMember
) {
    /** A task that runs as soon as a worker is free. */
    static EncodedPush plain(
        String identifier, String contentType, byte @Nullable [] payload, @Nullable String headersJson,
        @Nullable String systemMetaJson
    ) {
        return new EncodedPush(identifier, contentType, payload, headersJson, systemMetaJson, Insertion.APPEND, (short) 0,
            null, null, null, null, null, null, null, false, null, null, false);
    }

    /** What pushing this task and then {@code next}, both coalescing, comes down to. */
    EncodedPush coalesce(EncodedPush next) {
        Instant earliest = runAt != null && (next.runAt == null || runAt.isBefore(next.runAt)) ? runAt : next.runAt;
        Long delay = delay();
        Long nextDelay = next.delay();
        return new EncodedPush(identifier, next.contentType, next.payload, next.headersJson, next.systemMetaJson, insertion,
            (short) Math.max(priority, next.priority), null, null, earliest,
            delay != null && (nextDelay == null || delay < nextDelay) ? delay : nextDelay, next.ttlMicros,
            next.parentId != null ? next.parentId : parentId, next.rootId != null ? next.rootId : rootId,
            false, null, null, false);
    }

    /** Zero for a task that is ready at once, null for one that has a time instead of a delay. */
    private @Nullable Long delay() {
        return delayMicros == null && runAt == null ? Long.valueOf(0L) : delayMicros;
    }
}
